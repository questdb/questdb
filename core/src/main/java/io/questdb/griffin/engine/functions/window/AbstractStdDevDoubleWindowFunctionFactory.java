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

public abstract class AbstractStdDevDoubleWindowFunctionFactory extends AbstractWindowFunctionFactory {

    static final ArrayColumnTypes STDDEV_COLUMN_TYPES;
    static final ArrayColumnTypes STDDEV_COLUMN_TYPES_LV;
    private static final ArrayColumnTypes STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES;
    // Live-view variant of STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES with the BYTE
    // tombstone slot appended.
    private static final ArrayColumnTypes STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV;
    private static final ArrayColumnTypes STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES;
    // Live-view variant of STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES with the BYTE
    // tombstone slot appended.
    private static final ArrayColumnTypes STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV;

    // Naive sum-of-squares formula, used by sliding-window (removable) frames.
    static double computeResult(double sum, double sumSq, long count, boolean isSample, boolean isSqrt) {
        long denom = isSample ? count - 1 : count;
        if (denom <= 0) {
            return Double.NaN;
        }
        double variance = (sumSq - (sum * sum) / count) / denom;
        if (variance < 0) {
            variance = 0.0;
        }
        return isSqrt ? Math.sqrt(variance) : variance;
    }

    // Welford's online algorithm result, used by non-removable (running/whole) frames.
    // m2 is the running sum of squared deviations from the running mean.
    static double computeResultWelford(double m2, long count, boolean isSample, boolean isSqrt) {
        long denom = isSample ? count - 1 : count;
        if (denom <= 0) {
            return Double.NaN;
        }
        double variance = m2 / denom;
        if (variance < 0) {
            variance = 0.0;
        }
        return isSqrt ? Math.sqrt(variance) : variance;
    }

    protected abstract boolean isSample();

    protected abstract boolean isSqrt();

    protected abstract String name();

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

        boolean isSample = isSample();
        boolean isSqrt = isSqrt();
        String name = name();

        long rowsLo = windowContext.getRowsLo();
        long rowsHi = windowContext.getRowsHi();
        if (rowsHi < rowsLo) {
            return new DoubleNullFunction(
                    args.get(0),
                    name,
                    rowsLo,
                    rowsHi,
                    framingMode == WindowExpression.FRAMING_RANGE,
                    partitionByRecord
            );
        }

        if (partitionByRecord != null) {
            if (framingMode == WindowExpression.FRAMING_RANGE) {
                // whole partition (no order by, default frame) or (order by, unbounded preceding to unbounded following)
                if (windowContext.isDefaultFrame() && (!windowContext.isOrdered() || windowContext.getRowsHi() == Long.MAX_VALUE)) {
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            STDDEV_COLUMN_TYPES
                    );

                    return new StdDevOverPartitionFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            isSample,
                            isSqrt,
                            name
                    );
                } // between unbounded preceding and current row
                else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            liveView ? STDDEV_COLUMN_TYPES_LV : STDDEV_COLUMN_TYPES
                    );

                    return new StdDevOverUnboundedPartitionRowsFrameFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            isSample,
                            isSqrt,
                            name,
                            partitionByKeyTypes,
                            liveView,
                            configuration
                    );
                } // range between [unbounded | x] preceding and [x preceding | current row]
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
                                liveView ? STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV
                                        : STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES
                        );
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );

                        return new StdDevOverPartitionRangeFrameFunction(
                                map,
                                partitionByRecord,
                                partitionBySink,
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                mem,
                                configuration.getSqlWindowInitialRangeBufferSize(),
                                timestampIndex,
                                isSample,
                                isSqrt,
                                name,
                                partitionByKeyTypes,
                                liveView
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
                            liveView ? STDDEV_COLUMN_TYPES_LV : STDDEV_COLUMN_TYPES
                    );

                    return new StdDevOverUnboundedPartitionRowsFrameFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            isSample,
                            isSqrt,
                            name,
                            partitionByKeyTypes,
                            liveView,
                            configuration
                    );
                } // between current row and current row
                else if (rowsLo == 0 && rowsHi == 0) {
                    return new StdDevOverCurrentRowFunction(args.get(0), isSample, name);
                } // whole partition
                else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    Map map = MapFactory.createUnorderedMap(
                            configuration,
                            partitionByKeyTypes,
                            STDDEV_COLUMN_TYPES
                    );

                    return new StdDevOverPartitionFunction(
                            map,
                            partitionByRecord,
                            partitionBySink,
                            args.get(0),
                            isSample,
                            isSqrt,
                            name
                    );
                }
                // between [unbounded | x] preceding and [x preceding | current row]
                else {
                    final boolean liveView = windowContext.isLiveView();
                    Map map = null;
                    MemoryARW mem = null;
                    try {
                        map = MapFactory.createUnorderedMap(
                                configuration,
                                partitionByKeyTypes,
                                liveView ? STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV
                                        : STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES
                        );
                        mem = Vm.getCARWInstance(
                                configuration.getSqlWindowStorePageSize(),
                                configuration.getSqlWindowStoreMaxPages(),
                                MemoryTag.NATIVE_CIRCULAR_BUFFER
                        );

                        return new StdDevOverPartitionRowsFrameFunction(
                                map,
                                partitionByRecord,
                                partitionBySink,
                                rowsLo,
                                rowsHi,
                                args.get(0),
                                mem,
                                isSample,
                                isSqrt,
                                name,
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
                    return new StdDevOverWholeResultSetFunction(args.get(0), isSample, isSqrt, name);
                } // between unbounded preceding and current row
                else if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new StdDevOverUnboundedRowsFrameFunction(args.get(0), isSample, isSqrt, name);
                } // range between [unbounded | x] preceding and [x preceding | current row]
                else {
                    if (windowContext.isOrdered() && !windowContext.isOrderedByDesignatedTimestamp()) {
                        throw SqlException.$(windowContext.getOrderByPos(), "RANGE is supported only for queries ordered by designated timestamp");
                    }

                    int timestampIndex = windowContext.getTimestampIndex();

                    return new StdDevOverRangeFrameFunction(
                            rowsLo,
                            rowsHi,
                            args.get(0),
                            configuration,
                            timestampIndex,
                            isSample,
                            isSqrt,
                            name
                    );
                }
            } else if (framingMode == WindowExpression.FRAMING_ROWS) {
                // between unbounded preceding and current row
                if (rowsLo == Long.MIN_VALUE && rowsHi == 0) {
                    return new StdDevOverUnboundedRowsFrameFunction(args.get(0), isSample, isSqrt, name);
                } // between current row and current row
                else if (rowsLo == 0 && rowsHi == 0) {
                    return new StdDevOverCurrentRowFunction(args.get(0), isSample, name);
                } // whole result set
                else if (rowsLo == Long.MIN_VALUE && rowsHi == Long.MAX_VALUE) {
                    return new StdDevOverWholeResultSetFunction(args.get(0), isSample, isSqrt, name);
                } // between [unbounded | x] preceding and [x preceding | current row]
                else {
                    MemoryARW mem = Vm.getCARWInstance(
                            configuration.getSqlWindowStorePageSize(),
                            configuration.getSqlWindowStoreMaxPages(),
                            MemoryTag.NATIVE_CIRCULAR_BUFFER
                    );

                    return new StdDevOverRowsFrameFunction(
                            args.get(0),
                            rowsLo,
                            rowsHi,
                            mem,
                            isSample,
                            isSqrt,
                            name
                    );
                }
            }
        }

        throw SqlException.$(position, "function not implemented for given window parameters");
    }

    // (rows between current row and current row) processes a 1-element set.
    // Population stddev of a single value is 0; sample stddev is undefined (NaN).
    static class StdDevOverCurrentRowFunction extends BaseWindowFunction implements WindowDoubleFunction {
        private final boolean isSample;
        private final String name;
        private double value;

        StdDevOverCurrentRowFunction(Function arg, boolean isSample, String name) {
            super(arg);
            this.isSample = isSample;
            this.name = name;
        }

        @Override
        public void computeNext(Record record) {
            final double d = arg.getDouble(record);
            value = Numbers.isFinite(d) ? (isSample ? Double.NaN : 0.0) : Double.NaN;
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

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name);
            sink.val('(').val(arg).val(')');
            sink.val(" over (rows between current row and current row)");
        }
    }

    // Handles stddev() over (partition by x), order by absent or whole-partition frame.
    static class StdDevOverPartitionFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {
        private final boolean isSample;
        private final boolean isSqrt;
        private final String name;

        StdDevOverPartitionFunction(Map map, VirtualRecord partitionByRecord, RecordSink partitionBySink, Function arg, boolean isSample, boolean isSqrt, String name) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.isSample = isSample;
            this.isSqrt = isSqrt;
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
            // Welford's online algorithm: map stores [0]=mean, [1]=m2, [2]=count
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                partitionByRecord.of(record);
                MapKey key = map.withKey();
                key.put(partitionByRecord, partitionBySink);
                MapValue value = key.createValue();

                if (value.isNew()) {
                    value.putDouble(0, d);
                    value.putDouble(1, 0.0);
                    value.putLong(2, 1);
                } else {
                    long count = value.getLong(2) + 1;
                    double oldMean = value.getDouble(0);
                    double newMean = oldMean + (d - oldMean) / count;
                    double m2 = value.getDouble(1) + (d - newMean) * (d - oldMean);
                    value.putDouble(0, newMean);
                    value.putDouble(1, m2);
                    value.putLong(2, count);
                }
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();

            final double stdDev = value != null ? value.getDouble(0) : Double.NaN;
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), stdDev);
        }

        @Override
        public void preparePass2() {
            RecordCursor cursor = map.getCursor();
            MapRecord record = map.getRecord();
            while (cursor.hasNext()) {
                MapValue value = record.getValue();
                double m2 = value.getDouble(1);
                long count = value.getLong(2);
                value.putDouble(0, computeResultWelford(m2, count, isSample, isSqrt));
            }
        }
    }

    // Handles stddev() over (partition by x order by ts range between [unbounded | y] preceding and [z preceding | current row]).
    // Removable cumulative aggregation with timestamp & value stored in resizable ring buffers.
    static class StdDevOverPartitionRangeFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {

        private static final int RECORD_SIZE = Long.BYTES + Double.BYTES;
        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        // list of [size, startOffset] pairs marking free space within mem
        private final LongList freeList = new LongList();
        private final int initialBufferSize;
        private final boolean isSample;
        private final boolean isSqrt;
        // Deep copy of the partition-by key column types for the snapshot codec. The
        // factory reuses its partitionByKeyTypes buffer across compiles. Null outside LV.
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        // Full value layout, tombstone slot included. Null outside LV.
        private final ArrayColumnTypes mapValueTypes;
        private final long maxDiff;
        private final MemoryARW memory;
        private final RingBufferDesc memoryDesc = new RingBufferDesc();
        private final long minDiff;
        private final String name;
        private final RingRestoreSink ringRestore = new RingRestoreSink();
        private final int timestampIndex;
        private double stddev;

        StdDevOverPartitionRangeFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rangeLo,
                long rangeHi,
                Function arg,
                MemoryARW memory,
                int initialBufferSize,
                int timestampIdx,
                boolean isSample,
                boolean isSqrt,
                String name,
                ColumnTypes partitionByKeyTypes,
                boolean liveView
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Long.MAX_VALUE;
            minDiff = Math.abs(rangeHi);
            this.memory = memory;
            this.initialBufferSize = initialBufferSize;
            this.timestampIndex = timestampIdx;
            frameIncludesCurrentValue = rangeHi == 0;
            this.isSample = isSample;
            this.isSqrt = isSqrt;
            this.name = name;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 7;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        /**
         * The ring carries {@code (sum, sumSq)} as its scalar continuation, so restore takes the
         * two running sums verbatim instead of re-accumulating them. {@code count} rides the
         * ring's {@code frameSize} slot.
         */
        @Override
        public int checkpointRingScalarWords() {
            return 2;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
            freeList.clear();
        }

        @Override
        public void computeNext(Record record) {
            // map stores:
            // 0 - sum, never NaN
            // 1 - sumSq, never NaN
            // 2 - current number of finite values in frame
            // 3 - native array start offset (relative to memory address)
            // 4 - ring buffer size (buffered elements, not all necessarily in frame)
            // 5 - ring buffer capacity
            // 6 - index of first (oldest) valid buffer element
            // 7 - tombstone (live view only)
            // ring data: [timestamp, value] pairs; only finite values are stored. With a bounded
            // frame start the first `count` buffered pairs are the frame and the rest are pairs
            // a trailing frame end has not reached yet.

            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue mapValue = key.createValue();

            double sum;
            double sumSq;
            long count;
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
                        sumSq = d * d;
                        count = 1;
                        stddev = computeResult(sum, sumSq, count, isSample, isSqrt);
                        size = frameLoBounded ? 1 : 0;
                    } else {
                        sum = 0.0;
                        sumSq = 0.0;
                        count = 0;
                        stddev = Double.NaN;
                        size = 1;
                    }
                } else {
                    size = 0;
                    sum = 0.0;
                    sumSq = 0.0;
                    count = 0;
                    stddev = Double.NaN;
                }
            } else {
                sum = mapValue.getDouble(0);
                sumSq = mapValue.getDouble(1);
                count = mapValue.getLong(2);
                startOffset = mapValue.getLong(3);
                size = mapValue.getLong(4);
                capacity = mapValue.getLong(5);
                firstIdx = mapValue.getLong(6);

                long newFirstIdx = firstIdx;

                if (frameLoBounded) {
                    // find new lower bound and evict outdated values
                    for (long i = 0, n = size; i < n; i++) {
                        long idx = (firstIdx + i) % capacity;
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                            if (count > 0) {
                                double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                                sum -= val;
                                sumSq -= val * val;
                                count--;
                            }
                            newFirstIdx = (idx + 1) % capacity;
                            size--;
                        } else {
                            break;
                        }
                    }
                }
                firstIdx = newFirstIdx;

                // append current finite value to buffer
                if (Numbers.isFinite(d)) {
                    if (size == capacity) {
                        memoryDesc.reset(capacity, startOffset, size, firstIdx, freeList);
                        expandRingBuffer(memory, memoryDesc, RECORD_SIZE);
                        capacity = memoryDesc.capacity;
                        startOffset = memoryDesc.startOffset;
                        firstIdx = memoryDesc.firstIdx;
                    }

                    memory.putLong(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE, timestamp);
                    memory.putDouble(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE + Long.BYTES, d);
                    size++;
                }

                // include newly entered upper-bound values
                if (frameLoBounded) {
                    for (long i = count; i < size; i++) {
                        long idx = (firstIdx + i) % capacity;
                        long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                        long diff = Numbers.saturatedAbsDiff(ts, timestamp);

                        if (diff <= maxDiff && diff >= minDiff) {
                            double value = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            sum += value;
                            sumSq += value * value;
                            count++;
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
                            sumSq += val * val;
                            count++;
                            newFirstIdx = (idx + 1) % capacity;
                            size--;
                        } else {
                            break;
                        }
                    }

                    firstIdx = newFirstIdx;
                }

                stddev = computeResult(sum, sumSq, count, isSample, isSqrt);
            }

            mapValue.putDouble(0, sum);
            mapValue.putDouble(1, sumSq);
            mapValue.putLong(2, count);
            mapValue.putLong(3, startOffset);
            mapValue.putLong(4, size);
            mapValue.putLong(5, capacity);
            mapValue.putLong(6, firstIdx);
        }

        /**
         * Streams the partition's buffered pairs oldest first, behind the exact running
         * {@code (sum, sumSq)} as a two-word scalar and the in-frame count as its frame size.
         * Restore takes all three verbatim, so a restored partition continues bit for bit where
         * the runtime left it rather than from a re-accumulated sum carrying different rounding.
         */
        @Override
        public void freezeCheckpointRingState(LiveViewCheckpointRingStateSink sink, MapValue value) {
            sink.putScalarState(
                    Double.doubleToRawLongBits(value.getDouble(0)),
                    Double.doubleToRawLongBits(value.getDouble(1)),
                    value.getLong(2)
            );
            final long startOffset = value.getLong(3);
            final long size = value.getLong(4);
            final long capacity = value.getLong(5);
            final long firstIdx = value.getLong(6);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putRow(memory.getLong(rec), Double.doubleToRawLongBits(memory.getDouble(rec + Long.BYTES)));
            }
        }

        /**
         * The in-RAM whole-state form, used by
         * {@link io.questdb.cairo.lv.LiveViewFunctionSnapshot} to clone a partition into an
         * out-of-order repair's scratch overlay: {@code (sum, sumSq, count, size)}, then the
         * {@code size} buffered {@code (timestamp, value)} pairs, oldest first. The durable
         * checkpoint uses the chunked ring form
         * {@link #freezeCheckpointRingState(LiveViewCheckpointRingStateSink, MapValue)} instead,
         * which shares pages across roots. Both carry the same words, so a state-layout change
         * must move both together. Only a converging localized repair copies state aside, and
         * {@link #hasFrameLocalCheckpointState()} declines that repair, so no production path
         * reaches this form today; it stays in step for the snapshot contract.
         */
        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putDouble(value.getDouble(0));
            sink.putDouble(value.getDouble(1));
            sink.putLong(value.getLong(2));
            final long startOffset = value.getLong(3);
            final long size = value.getLong(4);
            final long capacity = value.getLong(5);
            final long firstIdx = value.getLong(6);
            sink.putLong(size);
            for (long i = 0; i < size; i++) {
                final long rec = startOffset + ((firstIdx + i) % capacity) * RECORD_SIZE;
                sink.putLong(memory.getLong(rec));
                sink.putDouble(memory.getDouble(rec + Long.BYTES));
            }
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES.getColumnCount();
        }

        @Override
        public double getDouble(Record rec) {
            return stddev;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // Declined on numeric grounds, although the ring holds the whole frame. A replay from
            // the frame's lower edge rebuilds sum/sumSq from the frame alone, without the rounding
            // the expired pairs left in the running sums. computeResult() subtracts two nearly
            // equal terms, which scales that difference by mean^2 / variance: on tick-like prices
            // the replayed output drifts from the whole-history output well past
            // LiveViewCheckpointContracts.FLOATING_RELATIVE_TOLERANCE, and no fixed ceiling
            // bounds it. Without the claim a late row resumes from a sealed root, whose sums the
            // ring codec carries verbatim, or rebuilds from the view's boundary; both re-emit the
            // plain query's bits.
            return false;
        }

        @Override
        public void markPartitionAlive(Record record, boolean isFirstCadenceTouch) {
            // The flag goes unread: a ring-shaped function's seal walks its whole map, so this
            // keeps no checkpoint dirty set.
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
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), stddev);
        }

        @Override
        public void reopen() {
            super.reopen();
            stddev = Double.NaN;
        }

        @Override
        public void reset() {
            super.reset();
            memory.close();
            freeList.clear();
        }

        @Override
        public void resetPartition(Record record) {
            // ANCHOR-driven reset, kept for parity with max/min's RANGE frame
            // (MaxMinWindowFunctionFactoryHelper). No anchored window reaches this class: the one
            // anchored spelling that lands here, RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            // EXCLUDE CURRENT ROW, is the unbounded-start shape supportsCheckpointState() declines,
            // so CREATE LIVE VIEW refuses it. Drop the partition's frame to empty:
            // sum, sumSq, count, size and firstIdx go to zero; the ring slab stays allocated and
            // the next row writes from index 0.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putDouble(0, 0.0);
                value.putDouble(1, 0.0);
                value.putLong(2, 0L);
                // slot 3 (startOffset) stays - the ring slab is reused.
                value.putLong(4, 0L);
                // slot 5 (capacity) stays.
                value.putLong(6, 0L);
                if (!value.isNew() && tombstoneValueIndex >= 0 && value.getByte(tombstoneValueIndex) != 1) {
                    value.putByte(tombstoneValueIndex, (byte) 1);
                    tombstoneCount++;
                }
            }
        }

        @Override
        public void restoreCheckpointRingState(LiveViewCheckpointRingStateSource source, MapValue value) {
            final long size = source.getRowCount();
            final long count = source.getFrameSize();
            validateRestoredFrame(count, size);
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            ringRestore.of(newStartOffset, capacity);
            source.forEachRow(ringRestore);
            if (ringRestore.rows != size) {
                throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                        .put("live view checkpoint stddev RANGE ring row count mismatch [expected=").put(size)
                        .put(", actual=").put(ringRestore.rows).put(']');
            }
            value.putDouble(0, Double.longBitsToDouble(source.getScalarWord(0)));
            value.putDouble(1, Double.longBitsToDouble(source.getScalarWord(1)));
            value.putLong(2, count);
            value.putLong(3, newStartOffset);
            value.putLong(4, size);
            value.putLong(5, capacity);
            value.putLong(6, 0L);
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
        }

        /**
         * Reads the in-RAM image
         * {@link #freezeCheckpointState(LiveViewStatePageWriter, MapValue)} wrote, onto the same
         * convention as {@link #restoreCheckpointRingState(LiveViewCheckpointRingStateSource, MapValue)}:
         * the sums and the count verbatim, the pairs into a fresh slab rebased to index 0.
         */
        @Override
        public long restoreCheckpointState(LiveViewStatePageReader source, long offset, MapValue value) {
            final double partitionSum = source.getDouble(offset);
            offset += Double.BYTES;
            final double partitionSumSq = source.getDouble(offset);
            offset += Double.BYTES;
            final long count = source.getLong(offset);
            offset += Long.BYTES;
            final long size = source.getLong(offset);
            offset += Long.BYTES;
            validateRestoredFrame(count, size);
            final long capacity = WindowFunction.restoredRingCapacity(size, initialBufferSize);
            final long newStartOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            for (long i = 0; i < size; i++) {
                memory.putLong(newStartOffset + i * RECORD_SIZE, source.getLong(offset));
                offset += Long.BYTES;
                memory.putDouble(newStartOffset + i * RECORD_SIZE + Long.BYTES, source.getDouble(offset));
                offset += Double.BYTES;
            }
            value.putDouble(0, partitionSum);
            value.putDouble(1, partitionSumSq);
            value.putLong(2, count);
            value.putLong(3, newStartOffset);
            value.putLong(4, size);
            value.putLong(5, capacity);
            value.putLong(6, 0L);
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
        public boolean supportsCheckpointRingState() {
            return supportsCheckpointState();
        }

        @Override
        public boolean supportsCheckpointState() {
            // A bounded frame start only. There the frame is a prefix of the ring, which is what
            // restore validates the carried count against. An unbounded start folds expired
            // pairs into the sums and drops them from the ring. SqlParser's finite-influence
            // gate rejects that shape at CREATE unless an ANCHOR resets the window, and
            // RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW keeps its
            // ANCHOR and still lands in this class, so the class declines it itself.
            return liveView
                    && frameLoBounded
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
        }

        // The shared reader checks only the frame size's sign. The bounded frame start
        // supportsCheckpointState() admits keeps the frame a prefix of the ring, so a count past
        // the buffered pairs is a corrupt root, not a state to continue from.
        private void validateRestoredFrame(long count, long size) {
            if (count < 0 || count > size) {
                throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                        .put("live view checkpoint stddev RANGE frame size out of range [frameSize=").put(count)
                        .put(", rowCount=").put(size).put(']');
            }
        }

        /**
         * Writes restored ring pairs straight into the partition's freshly sized slab. Reused
         * across partitions so a restore that walks thousands of them allocates nothing per
         * partition.
         */
        private class RingRestoreSink implements LiveViewCheckpointRingStateSource.RowConsumer {
            private long capacity;
            private long rows;
            private long startOffset;

            @Override
            public void accept(long timestamp, long valueBits) {
                final double value = Double.longBitsToDouble(valueBits);
                // computeNext buffers finite values only, so a non-finite one here is a corrupt
                // value page. The shared reader admits non-finite values for first/last/nth, so
                // this re-asserts the invariant the running sums rely on.
                if (!Numbers.isFinite(value)) {
                    throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                            .put("live view checkpoint stddev RANGE ring value is not finite");
                }
                // The slab is sized from the reader's row count; a replay running past it would
                // write over whatever the arena appends next.
                if (rows >= capacity) {
                    throw CairoException.critical(CairoException.LV_CHECKPOINT_TIMELINE_INVALID)
                            .put("live view checkpoint stddev RANGE ring overflows its slab [capacity=")
                            .put(capacity).put(']');
                }
                final long rec = startOffset + rows * RECORD_SIZE;
                memory.putLong(rec, timestamp);
                memory.putDouble(rec + Long.BYTES, value);
                rows++;
            }

            private void of(long startOffset, long capacity) {
                this.startOffset = startOffset;
                this.capacity = capacity;
                this.rows = 0;
            }
        }
    }

    // Handles stddev() over (partition by x [order by o] rows between y and z).
    // Removable cumulative aggregation.
    static class StdDevOverPartitionRowsFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {

        private final int bufferSize;
        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        private final int frameSize;
        private final boolean isSample;
        private final boolean isSqrt;
        // Deep copy of the partition-by key column types for the snapshot codec. The
        // factory reuses its partitionByKeyTypes buffer across compiles. Null outside LV.
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        // Full value layout, tombstone slot included. Null outside LV.
        private final ArrayColumnTypes mapValueTypes;
        private final MemoryARW memory;
        private final String name;
        private double stddev;

        StdDevOverPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                long rowsLo,
                long rowsHi,
                Function arg,
                MemoryARW memory,
                boolean isSample,
                boolean isSqrt,
                String name,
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

            this.memory = memory;
            this.isSample = isSample;
            this.isSqrt = isSqrt;
            this.name = name;
            this.liveView = liveView;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.getColumnType(i));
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
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void close() {
            super.close();
            memory.close();
        }

        @Override
        public void computeNext(Record record) {
            // map stores:
            // 0 - sum
            // 1 - sumSq
            // 2 - finite count in frame
            // 3 - (0-based) index of oldest value
            // 4 - native array start offset
            // 5 - tombstone (live view only)
            // ring buffer stores raw values including NaN placeholders

            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            double sum;
            double sumSq;
            long count;
            long loIdx;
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
                    sumSq = d * d;
                    count = 1;
                    stddev = computeResult(sum, sumSq, count, isSample, isSqrt);
                } else {
                    sum = 0.0;
                    sumSq = 0.0;
                    count = 0;
                    stddev = Double.NaN;
                }

                for (int i = 0; i < bufferSize; i++) {
                    memory.putDouble(startOffset + (long) i * Double.BYTES, Double.NaN);
                }
            } else {
                sum = value.getDouble(0);
                sumSq = value.getDouble(1);
                count = value.getLong(2);
                loIdx = value.getLong(3);
                startOffset = value.getLong(4);

                double hiValue = frameIncludesCurrentValue ? d : memory.getDouble(startOffset + ((loIdx + frameSize - 1) % bufferSize) * Double.BYTES);
                if (Numbers.isFinite(hiValue)) {
                    count++;
                    sum += hiValue;
                    sumSq += hiValue * hiValue;
                }

                stddev = computeResult(sum, sumSq, count, isSample, isSqrt);

                if (frameLoBounded) {
                    double loValue = memory.getDouble(startOffset + loIdx * Double.BYTES);
                    if (Numbers.isFinite(loValue)) {
                        sum -= loValue;
                        sumSq -= loValue * loValue;
                        count--;
                    }
                }
            }

            value.putDouble(0, sum);
            value.putDouble(1, sumSq);
            value.putLong(2, count);
            value.putLong(3, (loIdx + 1) % bufferSize);
            value.putLong(4, startOffset);
            memory.putDouble(startOffset + loIdx * Double.BYTES, d);
        }

        /**
         * Writes {@code (sum, sumSq, count, loIdx)} followed by the partition's whole ring,
         * NaN placeholders included. The ring is always {@code bufferSize} cells long, so the
         * image width depends on the declared frame rather than on the partition.
         */
        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putDouble(value.getDouble(0));
            sink.putDouble(value.getDouble(1));
            sink.putLong(value.getLong(2));
            sink.putLong(value.getLong(3));
            final long startOffset = value.getLong(4);
            for (int i = 0; i < bufferSize; i++) {
                sink.putDouble(memory.getDouble(startOffset + (long) i * Double.BYTES));
            }
        }

        @Override
        public ColumnTypes getCheckpointKeyColumnTypes() {
            return keyColumnTypes;
        }

        @Override
        public int getCheckpointKeyStartIndex() {
            return mapValueTypes != null
                    ? mapValueTypes.getColumnCount()
                    : STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES.getColumnCount();
        }

        @Override
        public double getDouble(Record rec) {
            return stddev;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public Map getPartitionMap() {
            return map;
        }

        @Override
        public int getPassCount() {
            return WindowFunction.ZERO_PASS;
        }

        @Override
        public boolean hasFrameLocalCheckpointState() {
            // Declined on numeric grounds, although the ring holds the frame's own N values. A
            // warm-up of N predecessors rebuilds sum/sumSq from the frame alone, without the
            // rounding the dropped rows left in the running sums. computeResult() subtracts two
            // nearly equal terms, which scales that difference by mean^2 / variance: on
            // tick-like prices the replayed output drifts from the whole-history output well
            // past LiveViewCheckpointContracts.FLOATING_RELATIVE_TOLERANCE, and no fixed ceiling
            // bounds it. Without the claim a late row resumes from a sealed root, whose sums the
            // whole-state image carries verbatim, or rebuilds from the view's boundary; both
            // re-emit the plain query's bits.
            return false;
        }

        @Override
        public void markPartitionAlive(Record record, boolean isFirstCadenceTouch) {
            // The flag goes unread: this function keeps no checkpoint dirty set, so every
            // seal full-scans it.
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
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), stddev);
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
            // ANCHOR-driven reset, kept for parity with the other bounded ROWS frames. No anchored
            // window reaches this class: SqlParser refuses an ANCHOR on a ROWS frame, and
            // LiveViewWindow resets only the anchored window's calls. Drop the partition's
            // frame to empty: sum, sumSq, count and loIdx go to zero and the ring back to NaN,
            // so the next row re-anchors cleanly. The ring's startOffset (slot 4) stays
            // allocated and the next row's write reuses it from index 0.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                final long startOffset = value.getLong(4);
                value.putDouble(0, 0.0);
                value.putDouble(1, 0.0);
                value.putLong(2, 0L);
                value.putLong(3, 0L);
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
            final double partitionSumSq = source.getDouble(offset);
            offset += Double.BYTES;
            final long partitionCount = source.getLong(offset);
            offset += Long.BYTES;
            final long loIdx = source.getLong(offset);
            validateRestoredRingIndex(getName(), loIdx, bufferSize);
            offset += Long.BYTES;
            final long newStartOffset = memory.appendAddressFor(ringBytes) - memory.getPageAddress(0);
            for (int i = 0; i < bufferSize; i++) {
                memory.putDouble(newStartOffset + (long) i * Double.BYTES, source.getDouble(offset));
                offset += Double.BYTES;
            }
            value.putDouble(0, partitionSum);
            value.putDouble(1, partitionSumSq);
            value.putLong(2, partitionCount);
            value.putLong(3, loIdx);
            value.putLong(4, newStartOffset);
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
            tombstoneCount = 0;
        }
    }

    // Handles stddev() over ([order by ts] range between [unbounded | x] preceding and [x preceding | current row]); no partition key.
    static class StdDevOverRangeFrameFunction extends BaseWindowFunction implements Reopenable, WindowDoubleFunction {
        private static final int RECORD_SIZE = Long.BYTES + Double.BYTES;
        private final boolean frameLoBounded;
        private final long initialCapacity;
        private final boolean isSample;
        private final boolean isSqrt;
        private final long maxDiff;
        private final MemoryARW memory;
        private final long minDiff;
        private final String name;
        private final int timestampIndex;
        private long capacity;
        private long count;
        private long firstIdx;
        private long size;
        private long startOffset;
        private double stddev;
        private double sum;
        private double sumSq;

        StdDevOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                CairoConfiguration configuration,
                int timestampIdx,
                boolean isSample,
                boolean isSqrt,
                String name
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
                    timestampIdx,
                    isSample,
                    isSqrt,
                    name
            );
        }

        StdDevOverRangeFrameFunction(
                long rangeLo,
                long rangeHi,
                Function arg,
                long initialCapacity,
                MemoryARW memory,
                int timestampIdx,
                boolean isSample,
                boolean isSqrt,
                String name
        ) {
            super(arg);
            this.initialCapacity = initialCapacity;
            this.memory = memory;
            frameLoBounded = rangeLo != Long.MIN_VALUE;
            maxDiff = frameLoBounded ? Math.abs(rangeLo) : Long.MAX_VALUE;
            minDiff = Math.abs(rangeHi);
            timestampIndex = timestampIdx;
            this.isSample = isSample;
            this.isSqrt = isSqrt;
            this.name = name;

            capacity = initialCapacity;
            // memory allocates lazily on reopen(), under the tracker bound by the cursor
            firstIdx = 0;
            count = 0;
            size = 0;
            sum = 0.0;
            sumSq = 0.0;
            stddev = Double.NaN;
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
                // find new lower bound and evict outdated values
                for (long i = 0, n = size; i < n; i++) {
                    long idx = (firstIdx + i) % capacity;
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    if (Numbers.saturatedAbsDiff(timestamp, ts) > maxDiff) {
                        if (count > 0) {
                            double val = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                            sum -= val;
                            sumSq -= val * val;
                            count--;
                        }
                        newFirstIdx = (idx + 1) % capacity;
                        size--;
                    } else {
                        break;
                    }
                }
            }
            firstIdx = newFirstIdx;

            if (Numbers.isFinite(d)) {
                if (size == capacity) {
                    long newAddress = memory.appendAddressFor((capacity << 1) * RECORD_SIZE);
                    long oldAddress = memory.getPageAddress(0) + startOffset;

                    if (firstIdx == 0) {
                        Vect.memcpy(newAddress, oldAddress, size * RECORD_SIZE);
                    } else {
                        firstIdx %= size;
                        long firstPieceSize = (size - firstIdx) * RECORD_SIZE;
                        Vect.memcpy(newAddress, oldAddress + firstIdx * RECORD_SIZE, firstPieceSize);
                        Vect.memcpy(newAddress + firstPieceSize, oldAddress, firstIdx * RECORD_SIZE);
                        firstIdx = 0;
                    }

                    startOffset = newAddress - memory.getPageAddress(0);
                    capacity <<= 1;
                }

                memory.putLong(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE, timestamp);
                memory.putDouble(startOffset + ((firstIdx + size) % capacity) * RECORD_SIZE + Long.BYTES, d);
                size++;
            }

            // include newly entered upper-bound values
            if (frameLoBounded) {
                for (long i = count, n = size; i < n; i++) {
                    long idx = (firstIdx + i) % capacity;
                    long ts = memory.getLong(startOffset + idx * RECORD_SIZE);
                    long diff = Numbers.saturatedAbsDiff(ts, timestamp);

                    if (diff <= maxDiff && diff >= minDiff) {
                        double value = memory.getDouble(startOffset + idx * RECORD_SIZE + Long.BYTES);
                        sum += value;
                        sumSq += value * value;
                        count++;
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
                        sumSq += val * val;
                        count++;
                        newFirstIdx = (idx + 1) % capacity;
                        size--;
                    } else {
                        break;
                    }
                }
                firstIdx = newFirstIdx;
            }

            stddev = computeResult(sum, sumSq, count, isSample, isSqrt);
        }

        @Override
        public double getDouble(Record rec) {
            return stddev;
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
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), stddev);
        }

        @Override
        public void reopen() {
            stddev = Double.NaN;
            capacity = initialCapacity;
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            count = 0;
            size = 0;
            sum = 0.0;
            sumSq = 0.0;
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
            stddev = Double.NaN;
            capacity = initialCapacity;
            memory.truncate();
            startOffset = memory.appendAddressFor(capacity * RECORD_SIZE) - memory.getPageAddress(0);
            firstIdx = 0;
            count = 0;
            size = 0;
            sum = 0.0;
            sumSq = 0.0;
        }
    }

    // Handles stddev() over ([order by o] rows between y and z); no partition key.
    // Removable cumulative aggregation.
    static class StdDevOverRowsFrameFunction extends BaseWindowFunction implements Reopenable, WindowDoubleFunction {
        private final MemoryARW buffer;
        private final int bufferSize;
        private final boolean frameIncludesCurrentValue;
        private final boolean frameLoBounded;
        private final int frameSize;
        private final boolean isSample;
        private final boolean isSqrt;
        private final String name;
        private long count = 0;
        private int loIdx = 0;
        private double stddev = Double.NaN;
        private double sum = 0.0;
        private double sumSq = 0.0;

        StdDevOverRowsFrameFunction(Function arg, long rowsLo, long rowsHi, MemoryARW memory, boolean isSample, boolean isSqrt, String name) {
            super(arg);
            this.isSample = isSample;
            this.isSqrt = isSqrt;
            this.name = name;

            assert rowsLo != Long.MIN_VALUE || rowsHi != 0;
            if (rowsLo > Long.MIN_VALUE) {
                frameSize = (int) (rowsHi - rowsLo + (rowsHi < 0 ? 1 : 0));
                bufferSize = (int) Math.abs(rowsLo);
                frameLoBounded = true;
            } else {
                frameSize = (int) Math.abs(rowsHi);
                bufferSize = frameSize;
                frameLoBounded = false;
            }

            frameIncludesCurrentValue = rowsHi == 0;
            this.buffer = memory;
        }

        @Override
        public void close() {
            super.close();
            buffer.close();
        }

        @Override
        public void computeNext(Record record) {
            double d = arg.getDouble(record);

            double hiValue = d;
            if (frameLoBounded && !frameIncludesCurrentValue) {
                hiValue = buffer.getDouble((long) ((loIdx + frameSize - 1) % bufferSize) * Double.BYTES);
            } else if (!frameLoBounded && !frameIncludesCurrentValue) {
                hiValue = buffer.getDouble((long) (loIdx % bufferSize) * Double.BYTES);
            }

            if (Numbers.isFinite(hiValue)) {
                sum += hiValue;
                sumSq += hiValue * hiValue;
                count++;
            }

            stddev = computeResult(sum, sumSq, count, isSample, isSqrt);

            if (frameLoBounded) {
                double loValue = buffer.getDouble((long) loIdx * Double.BYTES);
                if (Numbers.isFinite(loValue)) {
                    sum -= loValue;
                    sumSq -= loValue * loValue;
                    count--;
                }
            }

            buffer.putDouble((long) loIdx * Double.BYTES, d);
            loIdx = (loIdx + 1) % bufferSize;
        }

        @Override
        public double getDouble(Record rec) {
            return stddev;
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
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), stddev);
        }

        @Override
        public void reopen() {
            stddev = Double.NaN;
            count = 0;
            loIdx = 0;
            sum = 0.0;
            sumSq = 0.0;
            initBuffer();
        }

        @Override
        public void reset() {
            super.reset();
            buffer.close();
            stddev = Double.NaN;
            count = 0;
            loIdx = 0;
            sum = 0.0;
            sumSq = 0.0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(getName());
            sink.val('(').val(arg).val(')');
            sink.val(" over (");
            sink.val("rows between ");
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
            stddev = Double.NaN;
            count = 0;
            loIdx = 0;
            sum = 0.0;
            sumSq = 0.0;
            initBuffer();
        }

        private void initBuffer() {
            for (int i = 0; i < bufferSize; i++) {
                buffer.putDouble((long) i * Double.BYTES, Double.NaN);
            }
        }
    }

    // Handles:
    // - stddev(a) over (partition by x rows between unbounded preceding and current row)
    // - stddev(a) over (partition by x order by ts range between unbounded preceding and current row)
    // Doesn't require value buffering.
    static class StdDevOverUnboundedPartitionRowsFrameFunction extends BasePartitionedWindowFunction implements WindowDoubleFunction {
        private final CairoConfiguration configuration;
        private final boolean isSample;
        private final boolean isSqrt;
        private final ArrayColumnTypes keyColumnTypes;
        private final boolean liveView;
        private final ArrayColumnTypes mapValueTypes;
        private final String name;
        private double stddev = Double.NaN;
        // Welford's other two slots in the fused map value WindowMapState owns. The base
        // class caches the counter, which every family has; these two are this family's own.
        private int windowStateM2Slot = -1;
        private int windowStateMeanSlot = -1;

        StdDevOverUnboundedPartitionRowsFrameFunction(
                Map map,
                VirtualRecord partitionByRecord,
                RecordSink partitionBySink,
                Function arg,
                boolean isSample,
                boolean isSqrt,
                String name,
                ColumnTypes partitionByKeyTypes,
                boolean liveView,
                CairoConfiguration configuration
        ) {
            super(map, partitionByRecord, partitionBySink, arg);
            this.isSample = isSample;
            this.isSqrt = isSqrt;
            this.name = name;
            this.liveView = liveView;
            this.configuration = configuration;
            if (liveView) {
                ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = partitionByKeyTypes.getColumnCount(); i < n; i++) {
                    keyTypesCopy.add(partitionByKeyTypes.getColumnType(i));
                }
                this.keyColumnTypes = keyTypesCopy;
                ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes();
                for (int i = 0, n = STDDEV_COLUMN_TYPES_LV.getColumnCount(); i < n; i++) {
                    valueTypesCopy.add(STDDEV_COLUMN_TYPES_LV.getColumnType(i));
                }
                this.mapValueTypes = valueTypesCopy;
                this.tombstoneValueIndex = 3;
            } else {
                this.keyColumnTypes = null;
                this.mapValueTypes = null;
                this.tombstoneValueIndex = -1;
            }
        }

        @Override
        protected Map newCompactionScratch() {
            return MapFactory.createUnorderedMap(configuration, keyColumnTypes, mapValueTypes);
        }

        /**
         * Runs one Welford step against the window's fused value. The same arithmetic
         * {@link #computeNext(Record)} runs, against slots the window has already loaded -
         * and run once for the whole group, so a view naming {@code stddev_samp} beside
         * {@code var_pop} over one column absorbs each row exactly once.
         */
        @Override
        public void accumulateWindowState(Record record, MapValue value) {
            final double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                final long count = value.getLong(windowStateNonNullCountSlot) + 1;
                final double oldMean = value.getDouble(windowStateMeanSlot);
                final double mean = oldMean + (d - oldMean) / count;
                value.putDouble(windowStateMeanSlot, mean);
                value.putDouble(
                        windowStateM2Slot,
                        value.getDouble(windowStateM2Slot) + (d - mean) * (d - oldMean)
                );
                value.putLong(windowStateNonNullCountSlot, count);
            }
        }

        /**
         * Takes the counter off the base class and Welford's own two fields beside it.
         */
        @Override
        public void bindWindowStateSlots(@Nullable WindowAccumulatorProjection projection) {
            super.bindWindowStateSlots(projection);
            windowStateMeanSlot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_MEAN);
            windowStateM2Slot = projection == null
                    ? -1
                    : projection.getFieldSlot(WindowAccumulatorDescriptor.FIELD_M2);
        }

        @Override
        public Function windowAccumulatorArgument() {
            return arg;
        }

        /**
         * Welford's running {@code (mean, m2, nonNullCount)}, which is one accumulator for
         * all four of {@code stddev_samp}, {@code stddev_pop}, {@code var_samp} and
         * {@code var_pop} - they are this class with two flags flipped, and the flags
         * decide only what is read off the state, never what goes into it.
         */
        @Override
        public int windowAccumulatorFamily() {
            return WindowAccumulatorDescriptor.FAMILY_DOUBLE_WELFORD;
        }

        @Override
        public int windowAccumulatorProjection() {
            if (isSqrt) {
                return isSample
                        ? WindowAccumulatorProjection.PROJECTION_STDDEV_SAMP
                        : WindowAccumulatorProjection.PROJECTION_STDDEV_POP;
            }
            return isSample
                    ? WindowAccumulatorProjection.PROJECTION_VAR_SAMP
                    : WindowAccumulatorProjection.PROJECTION_VAR_POP;
        }

        /**
         * The image is {@code (mean, m2, nonNullCount)}; an unbounded frame start retains no rows.
         */
        @Override
        public int checkpointStateFixedLength() {
            return 2 * Double.BYTES + Long.BYTES;
        }

        @Override
        public void computeNext(Record record) {
            if (isWindowStateOwned()) {
                // The window absorbed this row into the group's one accumulator and
                // materialized the projection before the cursor got here.
                return;
            }
            // Welford's online algorithm: map stores [0]=mean, [1]=m2, [2]=count
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.createValue();

            double mean;
            double m2;
            long count;

            if (value.isNew()) {
                if (tombstoneValueIndex >= 0) {
                    value.putByte(tombstoneValueIndex, (byte) 0);
                }
                mean = 0.0;
                m2 = 0.0;
                count = 0;
            } else {
                mean = value.getDouble(0);
                m2 = value.getDouble(1);
                count = value.getLong(2);
            }

            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                count++;
                double oldMean = mean;
                mean += (d - mean) / count;
                m2 += (d - mean) * (d - oldMean);
            }

            value.putDouble(0, mean);
            value.putDouble(1, m2);
            value.putLong(2, count);
            stddev = computeResultWelford(m2, count, isSample, isSqrt);
        }

        @Override
        public double getDouble(Record rec) {
            return stddev;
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
                    : STDDEV_COLUMN_TYPES.getColumnCount();
        }

        @Override
        public void pass1(Record record, long recordOffset, WindowSPI spi) {
            computeNext(record);
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), stddev);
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

        /**
         * Materializes this call's result off the shared accumulator. The two flags are
         * where {@code stddev_samp} and {@code var_pop} part company, and they part company
         * here rather than in the state.
         */
        @Override
        public void projectWindowState(Record record, MapValue value) {
            stddev = computeResultWelford(
                    value.getDouble(windowStateM2Slot),
                    value.getLong(windowStateNonNullCountSlot),
                    isSample,
                    isSqrt
            );
        }

        @Override
        public void resetPartition(Record record) {
            if (isWindowStateOwned()) {
                // The window zeroes the component in the fused value it has already
                // loaded, so the crossing costs no probe of this function's own.
                return;
            }
            // ANCHOR-driven reset. Welford's [mean, m2, count] all return to
            // zero. The next finite value re-runs Welford with mean=0, m2=0, count=0
            // and produces (mean=d, m2=0, count=1) — identical to the isNew init.
            partitionByRecord.of(record);
            MapKey key = map.withKey();
            key.put(partitionByRecord, partitionBySink);
            MapValue value = key.findValue();
            if (value != null) {
                value.putDouble(0, 0.0);
                value.putDouble(1, 0.0);
                value.putLong(2, 0L);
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
            value.putDouble(1, source.getDouble(offset));
            offset += Double.BYTES;
            value.putLong(2, source.getLong(offset));
            offset += Long.BYTES;
            if (tombstoneValueIndex >= 0) {
                value.putByte(tombstoneValueIndex, (byte) 0);
            }
            return offset;
        }

        @Override
        public int checkpointStateFormatVersion() {
            return 1;
        }

        @Override
        public void freezeCheckpointState(LiveViewStatePageWriter sink, MapValue value) {
            sink.putDouble(value.getDouble(0));
            sink.putDouble(value.getDouble(1));
            sink.putLong(value.getLong(2));
        }

        @Override
        public boolean supportsCheckpointState() {
            return liveView
                    && keyColumnTypes != null
                    && LiveViewSnapshotKeyCodec.isAllTypesSupported(keyColumnTypes);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name);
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

    // Handles stddev() over (rows between unbounded preceding and current row); no partition key.
    // Uses Welford's online algorithm for numerical stability.
    static class StdDevOverUnboundedRowsFrameFunction extends BaseWindowFunction implements WindowDoubleFunction {
        private final boolean isSample;
        private final boolean isSqrt;
        private final String name;
        private long count = 0;
        private double m2 = 0.0;
        private double mean = 0.0;
        private double stddev = Double.NaN;

        StdDevOverUnboundedRowsFrameFunction(Function arg, boolean isSample, boolean isSqrt, String name) {
            super(arg);
            this.isSample = isSample;
            this.isSqrt = isSqrt;
            this.name = name;
        }

        @Override
        public void computeNext(Record record) {
            double d = arg.getDouble(record);
            if (Numbers.isFinite(d)) {
                count++;
                double oldMean = mean;
                mean += (d - mean) / count;
                m2 += (d - mean) * (d - oldMean);
            }

            stddev = computeResultWelford(m2, count, isSample, isSqrt);
        }

        @Override
        public double getDouble(Record rec) {
            return stddev;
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
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), stddev);
        }

        @Override
        public void reset() {
            super.reset();
            stddev = Double.NaN;
            count = 0;
            mean = 0.0;
            m2 = 0.0;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(name);
            sink.val('(').val(arg).val(')');
            sink.val(" over (rows between unbounded preceding and current row)");
        }

        @Override
        public void toTop() {
            super.toTop();
            stddev = Double.NaN;
            count = 0;
            mean = 0.0;
            m2 = 0.0;
        }
    }

    // stddev() over () - empty clause, no partition by, no order by, default frame.
    // Uses Welford's online algorithm for numerical stability.
    static class StdDevOverWholeResultSetFunction extends BaseWindowFunction implements WindowDoubleFunction {
        private final boolean isSample;
        private final boolean isSqrt;
        private final String name;
        private long count;
        private double m2;
        private double mean;
        private double stddev;

        StdDevOverWholeResultSetFunction(Function arg, boolean isSample, boolean isSqrt, String name) {
            super(arg);
            this.isSample = isSample;
            this.isSqrt = isSqrt;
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
            if (Numbers.isFinite(d)) {
                count++;
                double oldMean = mean;
                mean += (d - mean) / count;
                m2 += (d - mean) * (d - oldMean);
            }
        }

        @Override
        public void pass2(Record record, long recordOffset, WindowSPI spi) {
            Unsafe.putDouble(spi.getAddress(recordOffset, columnIndex), stddev);
        }

        @Override
        public void preparePass2() {
            stddev = computeResultWelford(m2, count, isSample, isSqrt);
        }

        @Override
        public void reset() {
            super.reset();
            count = 0;
            stddev = Double.NaN;
            mean = 0.0;
            m2 = 0.0;
        }

        @Override
        public void toTop() {
            super.toTop();
            count = 0;
            stddev = Double.NaN;
            mean = 0.0;
            m2 = 0.0;
        }
    }

    static {
        // Used by Welford classes (OverPartition, OverUnboundedPartitionRows):
        //   [0] = mean (pass1) / stddev result (pass2), [1] = m2, [2] = count
        // Used by naive classes (sliding-frame variants):
        //   [0] = sum, [1] = sumSq, [2] = count
        STDDEV_COLUMN_TYPES = new ArrayColumnTypes();
        STDDEV_COLUMN_TYPES.add(ColumnType.DOUBLE);
        STDDEV_COLUMN_TYPES.add(ColumnType.DOUBLE);
        STDDEV_COLUMN_TYPES.add(ColumnType.LONG);

        STDDEV_COLUMN_TYPES_LV = new ArrayColumnTypes();
        STDDEV_COLUMN_TYPES_LV.add(ColumnType.DOUBLE); // mean (Welford) / sum (naive)
        STDDEV_COLUMN_TYPES_LV.add(ColumnType.DOUBLE); // m2 (Welford) / sumSq (naive)
        STDDEV_COLUMN_TYPES_LV.add(ColumnType.LONG);   // count
        STDDEV_COLUMN_TYPES_LV.add(ColumnType.BYTE);   // tombstone (anchor-driven compaction)

        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES = new ArrayColumnTypes();
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.DOUBLE); // sum
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.DOUBLE); // sumSq
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.LONG);   // finite count in frame
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.LONG);   // lo index
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES.add(ColumnType.LONG);   // start offset

        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV = new ArrayColumnTypes();
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.DOUBLE); // sum
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.DOUBLE); // sumSq
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.LONG);   // finite count in frame
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.LONG);   // lo index
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.LONG);   // start offset
        STDDEV_OVER_PARTITION_ROWS_COLUMN_TYPES_LV.add(ColumnType.BYTE);   // tombstone

        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES = new ArrayColumnTypes();
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.DOUBLE); // sum
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.DOUBLE); // sumSq
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);   // finite count in frame
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);   // start offset
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);   // ring size
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);   // ring capacity
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES.add(ColumnType.LONG);   // first index

        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV = new ArrayColumnTypes();
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.DOUBLE); // sum
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.DOUBLE); // sumSq
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);   // finite count in frame
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);   // start offset
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);   // ring size
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);   // ring capacity
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.LONG);   // first index
        STDDEV_OVER_PARTITION_RANGE_COLUMN_TYPES_LV.add(ColumnType.BYTE);   // tombstone
    }
}
