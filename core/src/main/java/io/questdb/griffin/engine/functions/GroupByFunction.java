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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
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

    /**
     * Forgets the state of every group: the function drops each address of {@link GroupByAllocator} memory that it
     * keeps outside its map values, so that the allocator can free that memory. An owner calls it whenever it clears
     * or closes the allocator, see {@link io.questdb.griffin.engine.groupby.GroupByUtils#clear}.
     */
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
                try {
                    computeFirst(mapValue, record, baseRowId + rowIndex);
                } catch (Throwable th) {
                    setEmpty(mapValue);
                    throw th;
                }
            } else {
                computeNext(mapValue, record, baseRowId + rowIndex);
            }
        }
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
     * Releases cursor-scoped state that {@link #initShared} acquired for a shared consumer clone.
     * The default implementation is a no-op because shared clones never evaluate or initialize
     * their input argument expressions.
     */
    default void cursorClosedShared() {
    }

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
     * isOrdered() reports true, and its factory must declare the value through
     * {@link io.questdb.griffin.FunctionFactory#getEmptyGroupValue()}, which the planner reads
     * before any function exists. Functions that store a pointer but report NULL over an empty
     * group, such as percentile_disc, must not.
     *
     * @return true if the empty group reports a non-NULL BOOLEAN, DOUBLE or LONG readable from the
     * map value alone
     */
    default boolean hasNonNullEmptyValue() {
        return false;
    }

    /**
     * Initializes a shared consumer clone (previously wired via {@link #initSharedFrom}) for the
     * current execution after {@code primary} has initialized for that execution.
     * <p>
     * Most aggregates read only the owner's materialized map value or shared container and never
     * evaluate their input argument expressions on a shared clone, so the default implementation
     * is a no-op. Overrides bind only the post-init state their getters read, such as symbol table
     * views or runtime-constant percentile parameters.
     *
     * @param primary           the owner function instance already initialized for this execution
     * @param symbolTableSource the owner's symbol table source for this execution
     * @param executionContext  the current SQL execution context
     */
    default void initShared(
            GroupByFunction primary,
            SymbolTableSource symbolTableSource,
            SqlExecutionContext executionContext
    ) throws SqlException {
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
     * The input order required to preserve results and evaluation errors when distributing groups.
     * Aggregates with order-sensitive state outside the map value override this method.
     */
    default AccumulationOrder getAccumulationOrder() {
        if (!supportsParallelism() || !isFloatingOrDecimal(getType())) {
            return AccumulationOrder.ANY;
        }
        final ArrayColumnTypes layout = new ArrayColumnTypes();
        final int index = getValueIndex();
        try {
            initValueTypes(layout);
            for (int i = 0; i < layout.getColumnCount(); i++) {
                if (isFloatingOrDecimal(layout.getColumnType(i))) {
                    return AccumulationOrder.PER_GROUP;
                }
            }
            return AccumulationOrder.ANY;
        } finally {
            initValueIndex(index);
        }
    }

    /**
     * Returns true when the function requires its input in ascending designated timestamp order.
     */
    default boolean isAscendingTimestampRequired() {
        return false;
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

    default boolean isInterpolationSupported() {
        return false;
    }

    /**
     * Whether {@link #computeFirst}, {@link #computeNext} and {@link #recomputeFirst} read the arguments they need for
     * the row before they change the group's state. A call that an argument interrupts, as a pending wait does, then
     * leaves the state as it was, and an engine that keeps the values its arguments computed can make the call again.
     */
    default boolean isRestartable() {
        return false;
    }

    /**
     * Whether the value of the function is the number of rows it aggregated, a LONG, as count(*)'s is: a consumer
     * that knows how many rows a group has can set the value with {@link #setLong} without reading them, and adds
     * the values of partial groups to merge them.
     */
    default boolean isRowCount() {
        return false;
    }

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
     * Returns true when the function requires the designated timestamp of its input as its second argument.
     */
    default boolean isTimestampArgumentRequired() {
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
     * Performs the first aggregation of a new group in a map value that holds an earlier group's state, set by
     * {@link #setNull(MapValue)} or computed since the last {@link #toTop()}. A keyed SAMPLE BY that fills keys from
     * their previous buckets keeps one value per key across its buckets, without {@link #toTop()} between them, and
     * recomputes the value for each bucket with rows of the key. A function that keeps a group's state in storage the
     * map value refers to reuses the storage the value holds, so that no other group takes it.
     *
     * @param mapValue map value holding the earlier group
     * @param record   record holding the aggregated row
     * @param rowId    row id; the value may be different from record.getRowId()
     */
    default void recomputeFirst(MapValue mapValue, Record record, long rowId) {
        computeFirst(mapValue, record, rowId);
    }

    /**
     * Reset statistics for functions that support cardinality counter. After calling this method and prior
     * to any compute calls, {@link #getCardinalityStat()} will return 0.
     */
    default void resetStats() {
    }

    /**
     * Lets a function that keeps the states of its groups in a pool, which its map values index, reuse that pool: the
     * groups it computes next take the pooled states from {@code slot} on, in order. A group computed earlier stays
     * readable until a later group takes its state. {@link #toTop()} reuses the pool from slot 0. A consumer that reads
     * each group only until it computes the next one, such as a WINDOW JOIN row or a SAMPLE BY bucket, calls it before
     * every group, so that the pool does not grow with the number of groups. A function that keeps its states in its
     * map values ignores the call.
     */
    default void reusePoolFrom(int slot) {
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


    private static boolean isFloatingOrDecimal(int type) {
        return type == ColumnType.DOUBLE || type == ColumnType.FLOAT || ColumnType.isDecimal(type);
    }

    enum AccumulationOrder {
        ANY,
        PER_GROUP,
        INPUT
    }

    /**
     * A bulk reduction that produces the same result as feeding the rows in order through
     * {@link #computeFirst} and {@link #computeNext}, including when scalar and bulk batches alternate.
     */
    interface OrderedBatch extends GroupByFunction {
        @Override
        void computeBatch(MapValue mapValue, long dataAddr, int rowCount, long startRowId);

        @Override
        default boolean supportsBatchComputation() {
            return true;
        }
    }

    /**
     * Rewinds cursor-scoped state that {@link #initShared} initialized for a shared consumer clone.
     * The default implementation is a no-op because shared clones never evaluate or initialize
     * their input argument expressions.
     */
    default void toTopShared() {
    }
}
