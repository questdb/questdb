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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.GroupByBatchKernels;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Mutable;
import io.questdb.std.Unsafe;

public interface GroupByFunction extends Function, Mutable {
    int SAMPLE_BY_FILL_LINEAR = 4;
    int SAMPLE_BY_FILL_NONE = 8;
    int SAMPLE_BY_FILL_NULL = 16;
    int SAMPLE_BY_FILL_PREVIOUS = 2;
    int SAMPLE_BY_FILL_VALUE = 1;
    int SAMPLE_BY_FILL_ALL = SAMPLE_BY_FILL_LINEAR | SAMPLE_BY_FILL_NONE | SAMPLE_BY_FILL_PREVIOUS | SAMPLE_BY_FILL_VALUE | SAMPLE_BY_FILL_NULL;

    @Override
    default void clear() {
    }

    /**
     * Aggregates the buffered argument values for the current group in one go.
     * <p>
     * The engine materialises the argument column into a
     * {@link io.questdb.griffin.engine.groupby.GroupByColumnSink}, exposing the values in native
     * memory starting at {@code ptr}. Each entry has the fixed size implied by the function's
     * argument type. Implementations can use vectorised routines to consume the {@code count}
     * consecutive values and must accumulate the result into {@code mapValue}.
     * <p>
     * This method may be called multiple times for the same group {@link MapValue} (e.g. once
     * per page frame). Implementations must accumulate into the existing state set by
     * {@link #setEmpty(MapValue)}, not overwrite it.
     * <p>
     * This method:
     * <ul>
     *     <li>runs without a preceding {@link #computeFirst(MapValue, Record, long)} invocation;</li>
     *     <li>may be followed by {@link #merge(MapValue, MapValue)} in parallel execution;</li>
     *     <li>is used only when {@link #supportsBatchComputation()} returns {@code true}.</li>
     * </ul>
     *
     * @param mapValue   group state that must be updated with the aggregated result
     * @param dataAddr   native memory address of the first buffered value for the group, or 0 for
     *                   no-arg functions (e.g. count(*))
     * @param rowCount   number of buffered values that can be read starting from {@code ptr}
     * @param startRowId row id of the first record in the batch; the row id of the i-th
     *                   record is {@code startRowId + i}
     */
    default void computeBatch(MapValue mapValue, long dataAddr, int rowCount, long startRowId) {
        throw new UnsupportedOperationException();
    }

    /**
     * Column-wise batch kernel for the non-keyed parallel GROUP BY: aggregates {@code rowCount}
     * rows whose arguments {@link GroupByBatchKernels} has already evaluated into {@code args}.
     * <p>
     * It must leave {@code mapValue} exactly as {@code rowCount} calls of
     * {@link #computeNext(MapValue, Record, long)} would, in row order: same arithmetic, same
     * NULL handling, same order of operations, so that the result is bit-identical. The value is
     * never new when this is called; the caller runs the group's first row through
     * {@link #computeFirst(MapValue, Record, long)}.
     * <p>
     * Implemented together with {@link #computeKeyedBatchKernel} and the {@code getBatchKernelArg*}
     * methods, in the class that declares {@code computeFirst()} and {@code computeNext()}; see
     * {@link GroupByBatchKernels#supportsKernel(GroupByFunction)}.
     *
     * @param mapValue the group's value, not new
     * @param rowCount number of rows in the batch
     * @param args     the evaluated arguments: value {@code i} of argument {@code k} is value
     *                 {@code i} of the native buffer at {@code args.address(k)}, typed by
     *                 {@link #getBatchKernelArgType(int)}, see {@link GroupByBatchKernels.Args}
     */
    default void computeBatchKernel(MapValue mapValue, int rowCount, GroupByBatchKernels.Args args) {
        throw new UnsupportedOperationException();
    }

    /**
     * Performs the first aggregation within a group.
     * <p>
     * Row id is provided for aggregation functions that consider row order, such as first/last.
     * A larger rowId always denotes a later row: all row ids of a later page frame are greater
     * than the row ids of every earlier frame. However, the rowId is NOT guaranteed to grow
     * between subsequent calls for the same group. In parallel GROUP BY a worker reduces page
     * frames into its slot map in an order that depends on dynamic slot acquisition and work
     * stealing, so a group can receive a higher-rowId frame's rows before a lower-rowId frame's
     * rows. Order-sensitive aggregates (first/last and their not-null variants) must therefore
     * pick the winning row by comparing the provided rowId against the stored one, never by
     * relying on the order in which computeFirst/computeNext are called. {@link Record#getRowId()}
     * shouldn't be used for this purpose since not all records implement it, and it's not
     * guaranteed to be growing.
     *
     * @param mapValue map value holding the group
     * @param record   record holding the aggregated row
     * @param rowId    row id; the value may be different from record.getRowId()
     */
    void computeFirst(MapValue mapValue, Record record, long rowId);

    /**
     * Aggregates {@code rowCount} input values into per-row output entries
     * in the keyed GROUP BY path. The default implementation loops over the
     * batch and delegates to {@link #computeFirst}/{@link #computeNext}
     * through a {@link FlyweightPackedMapValue} flyweight, keeping map-value
     * dispatch monomorphic regardless of the underlying map type.
     * Individual functions may override with tight loops for direct column
     * arguments. Overrides that need a per-function value-column offset should
     * hoist it out of the hot loop via {@link FlyweightPackedMapValue#getOffset(int)}.
     * <p>
     * Each packed long in {@code batchAddr} has the layout:
     * {@code [isNew:1][rowIndex:24][offset:39]}, where {@code offset} is the
     * value-region-start offset relative to {@code entryBase}.
     * <p>
     * New entries are pre-initialized to the function's identity state via
     * {@link #setEmpty(MapValue)} (see {@link io.questdb.cairo.map.Map#setBatchEmptyValue}),
     * so overrides may safely skip the {@code isNew} branch when
     * {@code computeNext} on the empty state yields the right result.
     * <p>
     * The batch arrives in ascending rowId order. A last-wins function should therefore walk it
     * backwards: scanning forwards rewrites a key's entry once per later qualifying row - O(N)
     * writes against O(K) for K keys - and reaches the same answer, since only a key's highest-rowId
     * qualifying row can win. The {@code isNew} row is a key's first, so a backwards walk visits it
     * last, where it loses to the entry already written.
     *
     * @param record        page frame record, positioned via setRowIndex
     * @param mapValue      pre-allocated packed flyweight, reused per row
     * @param baseValueAddr stable base address for map values, pre-resolved by the reducer
     * @param batchAddr     native pointer to {@code rowCount} packed longs (8 bytes each)
     * @param rowCount      number of entries to process
     * @param baseRowId     absolute row id of the first row in the sub-batch
     */
    default void computeKeyedBatch(
            PageFrameMemoryRecord record,
            FlyweightPackedMapValue mapValue,
            long baseValueAddr,
            long batchAddr,
            long rowCount,
            long baseRowId
    ) {
        for (long i = 0; i < rowCount; i++) {
            long encoded = Unsafe.getLong(batchAddr + (i << 3));
            long valueOffset = Map.decodeBatchOffset(encoded);
            int rowIndex = Map.decodeBatchRowIndex(encoded);
            boolean isNew = Map.isNewBatchEntry(encoded);
            record.setRowIndex(rowIndex);
            mapValue.of(baseValueAddr + valueOffset);
            if (isNew) {
                computeFirst(mapValue, record, baseRowId + rowIndex);
            } else {
                computeNext(mapValue, record, baseRowId + rowIndex);
            }
        }
    }

    /**
     * Column-wise batch kernel for the keyed parallel GROUP BY: the same contract as
     * {@link #computeKeyedBatch}, except that the arguments of the batch rows are already
     * evaluated into {@code args}, so the kernel reads no record. Entry {@code i} of the batch takes
     * argument values at index {@code i}. A new entry ({@link Map#isNewBatchEntry(long)}) must be
     * set as {@link #computeFirst(MapValue, Record, long)} would set it, and any other entry
     * updated as {@link #computeNext(MapValue, Record, long)} would, in batch order, so that the
     * result is bit-identical to the row path.
     *
     * @param mapValue      the packed flyweight, used for the value offsets only
     * @param baseValueAddr base address of the map values
     * @param batchAddr     the packed batch entries
     * @param rowCount      number of entries
     * @param args          the evaluated arguments
     */
    default void computeKeyedBatchKernel(
            FlyweightPackedMapValue mapValue,
            long baseValueAddr,
            long batchAddr,
            int rowCount,
            GroupByBatchKernels.Args args
    ) {
        throw new UnsupportedOperationException();
    }

    /**
     * Performs a subsequent aggregation within a group.
     * <p>
     * Row id is provided for aggregation functions that consider row order, such as first/last.
     * A larger rowId always denotes a later row: all row ids of a later page frame are greater
     * than the row ids of every earlier frame. However, the rowId is NOT guaranteed to grow
     * between subsequent calls for the same group. In parallel GROUP BY a worker reduces page
     * frames into its slot map in an order that depends on dynamic slot acquisition and work
     * stealing, so a group can receive a higher-rowId frame's rows before a lower-rowId frame's
     * rows. Order-sensitive aggregates (first/last and their not-null variants) must therefore
     * pick the winning row by comparing the provided rowId against the stored one, never by
     * relying on the order in which computeFirst/computeNext are called. {@link Record#getRowId()}
     * shouldn't be used for this purpose since not all records implement it, and it's not
     * guaranteed to be growing.
     *
     * @param mapValue map value holding the group
     * @param record   record holding the aggregated row
     * @param rowId    row id; the value may be different from record.getRowId()
     */
    void computeNext(MapValue mapValue, Record record, long rowId);

    /**
     * Returns true if the aggregate function's value is already calculation
     * and further row scan is not necessary. Only makes sense for non-keyed,
     * single-threaded group by.
     *
     * @param mapValue the map value to check
     * @return true if early exit is possible
     */
    default boolean earlyExit(MapValue mapValue) {
        return false;
    }

    /**
     * Returns argument {@code index} of the column-wise batch kernel.
     */
    default Function getBatchKernelArg(int index) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the number of arguments the column-wise batch kernel reads, or 0 when this function
     * has no kernel (for these arguments) and stays on the row path.
     */
    default int getBatchKernelArgCount() {
        return 0;
    }

    /**
     * Returns the type, as a {@link ColumnType} tag, of the getter that
     * {@link #computeFirst(MapValue, Record, long)} and {@link #computeNext(MapValue, Record, long)}
     * read argument {@code index} with: the kernel receives the argument's values as that getter
     * would return them.
     */
    default int getBatchKernelArgType(int index) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns recorded cardinality for hash set based functions such as count_distinct().
     * <p>
     * A prior {@link #resetStats()} call should be made to reset the counter before computing any values.
     *
     * @return the cardinality statistic
     */
    default long getCardinalityStat() {
        return 0;
    }

    /**
     * Returns the compute batch argument function for this group by function.
     *
     * @return the compute batch argument function, or null if not applicable
     */
    default Function getComputeBatchArg() {
        if (this instanceof UnaryFunction thisUnary) {
            // for unary functions, default to the function's argument.
            return thisUnary.getArg();
        }
        return null;
    }

    /**
     * Returns the compute batch argument type for this group by function.
     * <p>
     * Note: the returned type may not match the type of the function returned by
     * {@link #getComputeBatchArg()}. Example: in case of avg(long_col) the type of
     * the argument function is LONG, but the aggregate function's argument type is
     * DOUBLE. This means that the input values need to be materialized in
     * an intermediate buffer via getDouble calls before to calling
     * {@link #computeBatch(MapValue, long, int, long)}.
     *
     * @return the column type of the batch argument
     */
    default int getComputeBatchArgType() {
        if (this instanceof UnaryFunction) {
            // for unary functions, default to the function's output type.
            return getType();
        }
        return ColumnType.UNDEFINED;
    }

    /**
     * Returns the sample by fill modes supported by this function as a bitmask of
     * {@code SAMPLE_BY_FILL_*} constants.
     * <p>
     * {@link #SAMPLE_BY_FILL_NONE} MUST always be set. The SQL optimizer and the fill-mode
     * validation in GroupByUtils rely on this invariant. If you relax this requirement,
     * audit the optimizer and downstream validation for assumptions that depend on it.
     *
     * @return the sample by flags
     */
    default int getSampleByFlags() {
        return SAMPLE_BY_FILL_VALUE | SAMPLE_BY_FILL_NONE | SAMPLE_BY_FILL_NULL | SAMPLE_BY_FILL_PREVIOUS;
    }

    /**
     * Returns the value index for this function in the map.
     *
     * @return the value index
     */
    int getValueIndex();

    /**
     * Returns true only when all three of the following hold:
     * <ul>
     *     <li>the function is BOOLEAN-, DOUBLE- or LONG-typed;</li>
     *     <li>after {@link #setEmpty(MapValue)}, the getter for that type ({@code getBool(mapValue)},
     *     {@code getDouble(mapValue)} or {@code getLong(mapValue)}) reports a value other than NULL,
     *     which is false for BOOLEAN and NaN for DOUBLE;</li>
     *     <li>that getter reads only the map value: no {@code init()}, no allocator, no other state.</li>
     * </ul>
     * A WINDOW JOIN with a constant-false join filter reads that value once at compile time,
     * without aggregating any row, and reports it for every master row. A function whose empty
     * group reports a non-NULL value must override this method, e.g. count() reports 0 and
     * isOrdered() reports true. Functions that store a pointer but report NULL over an empty
     * group, such as percentile_disc, must not.
     *
     * @return true if the empty group reports a non-NULL BOOLEAN, DOUBLE or LONG readable from the
     * map value alone
     */
    default boolean hasNonNullEmptyValue() {
        return false;
    }

    /**
     * Called on a shared cursor's GroupByFunction to initialize it from the primary
     * (computation) instance. The default implementation copies the value index.
     * Functions that store auxiliary data internally (e.g., StringAggGroupByFunction
     * stores sinks) must override this to share the data reference with the primary.
     * <p>
     * The shared instance is read-only — it must never be used for computation
     * (computeFirst/computeNext/merge) and its clear() must not free shared data.
     *
     * @param primary the function instance that performed the computation
     */
    default void initSharedFrom(GroupByFunction primary) {
        initValueIndex(primary.getValueIndex());
    }

    /**
     * Called for group by function cloned to be used in different threads of parallel execution.
     * Guaranteed to be called before any other call accessing the map or map values.
     * {@link #initValueTypes(ArrayColumnTypes)} is not called on such functions.
     *
     * @param valueIndex index of the first value of the original function in the type array
     */
    void initValueIndex(int valueIndex);

    /**
     * Called for group by function to register its values to be used in the map.
     * Guaranteed to be called before any other call accessing the map or map values.
     * {@link #initValueIndex(int)} is not called on such functions.
     *
     * @param columnTypes value type array
     */
    void initValueTypes(ArrayColumnTypes columnTypes);

    default void interpolateBoundary(
            MapValue mapValue1,
            MapValue mapValue2,
            long boundaryTimestamp,
            boolean isEndOfBoundary
    ) {
        throw new UnsupportedOperationException();
    }

    default void interpolateGap(
            MapValue mapValue,
            MapValue mapValue1,
            MapValue mapValue2,
            long x
    ) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns true if {@link #earlyExit(MapValue)} method can be used.
     * Only makes sense for non-keyed, single-threaded group by.
     *
     * @return true if early exit is supported
     */
    default boolean isEarlyExitSupported() {
        return false;
    }

    /**
     * Whether the function's whole state is its value slots, of fixed size: nothing allocated per
     * group (no {@link GroupByAllocator}), nothing kept between rows outside the slots. A GROUP BY
     * that streams its groups one after another, as a step of an Async Window chain does, may
     * then aggregate a group in a plain value of the slots by {@code computeFirst} and
     * {@code computeNext} alone, and copy it between threads. Each function that is declares it;
     * false by default.
     */
    default boolean isFixedSizeState() {
        return false;
    }

    /**
     * Whether {@link #finalizeValue} computes this function's result ahead of its getter; false by
     * default.
     */
    default boolean isFinalizable() {
        return false;
    }

    /**
     * Computes the group's result from its merged state, in place, for the getter to read rather than
     * compute. A parallel GROUP BY calls it on its workers, for each group of a merged shard, when
     * {@link #isFinalizable} and the result costs more than reading it (a selection over the group's
     * values). Called once per group, after its last merge: the value takes no further computes or merges.
     *
     * @param mapValue the group's merged value
     */
    default void finalizeValue(MapValue mapValue) {
    }

    default boolean isInterpolationSupported() {
        return false;
    }

    /**
     * True when this aggregate's RESULT depends on the order rows arrive in --
     * {@code first()}, {@code last()} and friends -- as opposed to aggregates like
     * {@code max()} or {@code count()} that are order-invariant.
     * <p>
     * Such an aggregate is only correct over a base cursor that delivers rows in
     * designated-timestamp order. A base that advertises
     * {@link io.questdb.cairo.sql.RecordCursorFactory#SCAN_DIRECTION_OTHER} -- e.g.
     * a multi-key covering scan emitting one frame per key -- silently produces the
     * wrong value otherwise, because "first" becomes "whichever key was scanned
     * first" rather than the earliest row.
     * <p>
     * Every implementation must declare this explicitly rather than inherit a default.
     * The safe-looking answer, false, is the dangerous one: it tells the planner it may
     * reorder this aggregate's input freely, so an aggregate that says nothing by
     * accident makes the strongest claim of all. A wrong answer here corrupts results
     * silently, with no error and no plan difference, so an implementation that says
     * nothing must not compile.
     *
     * @return true if row order affects the result (e.g. {@code first()}, {@code last()}),
     * false if the aggregate is order-invariant (e.g. {@code sum()}, {@code count()})
     */
    boolean isOrderSensitive();

    default boolean isScalar() {
        return true;
    }

    /**
     * All per-group state is stored in the MapValue. After copying or merging it,
     * the source state can be reused or released immediately.
     */
    default boolean isStateSelfContained() {
        return false;
    }

    /**
     * Used in parallel GROUP BY to merge partial results. Both values are guaranteed to be not new
     * when this method is called, i.e. {@code !destValue.isNew() && !srcValue.isNew()} is true.
     *
     * @param destValue the destination map value to merge into
     * @param srcValue  the source map value to merge from
     */
    default void merge(MapValue destValue, MapValue srcValue) {
        throw new UnsupportedOperationException();
    }

    /**
     * Reset statistics for functions that support cardinality counter. After calling this method and prior
     * to any compute calls, {@link #getCardinalityStat()} will return 0.
     */
    default void resetStats() {
    }

    /**
     * Sets the allocator for this group by function.
     *
     * @param allocator the group by allocator
     */
    default void setAllocator(GroupByAllocator allocator) {
        // no-op
    }

    /**
     * Sets a byte value in the map value, used for interpolation.
     *
     * @param mapValue the map value to set
     * @param value    the byte value
     */
    default void setByte(MapValue mapValue, byte value) {
        throw new UnsupportedOperationException();
    }

    // TODO(RaphDal): to be used when doing interpolation
    default void setDecimal128(MapValue mapValue, Decimal128 value) {
        throw new UnsupportedOperationException();
    }

    // TODO(RaphDal): to be used when doing interpolation
    default void setDecimal256(MapValue mapValue, Decimal256 value) {
        throw new UnsupportedOperationException();
    }

    /**
     * Sets a double value in the map value, used for interpolation.
     *
     * @param mapValue the map value to set
     * @param value    the double value
     */
    default void setDouble(MapValue mapValue, double value) {
        throw new UnsupportedOperationException();
    }

    /**
     * Sets the map value to empty state, used by generated code.
     *
     * @param value the map value to set
     */
    default void setEmpty(MapValue value) {
        setNull(value);
    }

    /**
     * Sets a float value in the map value, used for interpolation.
     *
     * @param mapValue the map value to set
     * @param value    the float value
     */
    default void setFloat(MapValue mapValue, float value) {
        throw new UnsupportedOperationException();
    }

    // used when doing interpolation
    default void setInt(MapValue mapValue, int value) {
        throw new UnsupportedOperationException();
    }

    /**
     * Sets a long value in the map value, used for interpolation.
     *
     * @param mapValue the map value to set
     * @param value    the long value
     */
    default void setLong(MapValue mapValue, long value) {
        throw new UnsupportedOperationException();
    }

    /**
     * Sets the map value to null.
     *
     * @param mapValue the map value to set
     */
    void setNull(MapValue mapValue);

    // used when doing interpolation
    default void setShort(MapValue mapValue, short value) {
        throw new UnsupportedOperationException();
    }

    /**
     * Indicates whether {@link #computeBatch(MapValue, long, int, long)}, {@link #getComputeBatchArg()},
     * and {@link #getComputeBatchArgType()} are implemented for this function. When {@code true},
     * the engine may materialise the argument column into native memory buffers and invoke
     * {@code computeBatch} instead of per-row aggregation for compatible execution paths.
     *
     * @return {@code true} if the function can consume batches via {@code computeBatch}, {@code false} otherwise
     */
    default boolean supportsBatchComputation() {
        return false;
    }

    @Override
    default boolean supportsParallelism() {
        return false;
    }

    /**
     * Whether {@link #computeBatchKernel} reads its arguments by {@link GroupByBatchKernels.Args#type(int)},
     * so that a column argument may be handed over as the column's own values, see
     * {@link GroupByBatchKernels#prepareRaw(int)}. A kernel that says so must convert such values
     * exactly as the column's getter for its argument type would.
     */
    default boolean supportsRawKernelArgs() {
        return false;
    }
}
