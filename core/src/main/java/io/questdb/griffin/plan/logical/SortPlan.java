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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;

public final class SortPlan extends ForwardingPlan {
    public static final ObjectFactory<SortPlan> FACTORY = SortPlan::new;
    private final IntList columnIds = new IntList();
    private final ObjList<SortDirection> directions = new ObjList<>();
    private final IntList keyPositions = new IntList();
    private final ObjList<NullPlacement> nullPlacements = new ObjList<>();
    private Algorithm algorithm;
    private boolean isEncoded;
    private boolean isLimited = true;
    private boolean isMarkoutHorizon;
    private boolean isReversal;
    private boolean isRowIdRead;
    private boolean isSampleByBucketOrder;
    private boolean isScanAgainstOrder;
    private LogicalPlan rowIdFrameReader;

    @Override
    public void clear() {
        super.clear();
        columnIds.clear();
        directions.clear();
        keyPositions.clear();
        nullPlacements.clear();
        algorithm = null;
        isEncoded = false;
        isLimited = true;
        isMarkoutHorizon = false;
        isReversal = false;
        isRowIdRead = false;
        isSampleByBucketOrder = false;
        isScanAgainstOrder = false;
        rowIdFrameReader = null;
    }

    /**
     * The sorted rows are ordered by the first key, so it is the designated timestamp when it is a timestamp whose NULLs
     * stay where the type sorts them, see {@link #getNullPlacement}; otherwise the output has none, as it has while the
     * keys are not yet set against this input (the verifier rejects a key the input does not list).
     */
    @Override
    public int derivedTimestampIndex() {
        final OutputSchema input = getChild().getOutput();
        final int firstIndex = columnIds.size() > 0 && getNullPlacement(0) == null ? input.getColumnIndexById(columnIds.getQuick(0)) : -1;
        return firstIndex >= 0 && ColumnType.isTimestamp(input.getColumnType(firstIndex)) ? firstIndex : -1;
    }

    /**
     * How the sort is implemented, or null before operator planning decided it.
     */
    public Algorithm getAlgorithm() {
        checkPhysicalRead("SortPlan.algorithm");
        return algorithm;
    }

    public IntList getColumnIds() {
        return columnIds;
    }

    public ObjList<SortDirection> getDirections() {
        return directions;
    }

    /**
     * The position of the ORDER BY term that wrote key {@code index}, or the position of the sort for a key that no
     * term wrote, see {@link #getKeyPositions}.
     */
    public int getKeyPosition(int index) {
        return index < keyPositions.size() ? keyPositions.getQuick(index) : getPosition();
    }

    /**
     * The positions of the ORDER BY terms that wrote the first keys, as the binder records them; a key past the end
     * has none.
     */
    public IntList getKeyPositions() {
        return keyPositions;
    }

    /**
     * Where key {@code index} puts its NULLs when the query moves them from where the type of the key sorts them, or
     * null where the type's order places them, as for a key past the end of {@link #getNullPlacements}. Only the
     * encoded sort places NULLs, see {@link io.questdb.griffin.engine.orderby.SortKeyEncoder}, so every key of a sort
     * that places them encodes.
     */
    public NullPlacement getNullPlacement(int index) {
        return index < nullPlacements.size() ? nullPlacements.getQuick(index) : null;
    }

    /**
     * The NULL placements of the first keys, see {@link #getNullPlacement}.
     */
    public ObjList<NullPlacement> getNullPlacements() {
        return nullPlacements;
    }

    /**
     * Whether every key of the sort has a type that {@link SortKeyEncoder} encodes and
     * {@link io.questdb.griffin.engine.orderby.RecordComparatorCompiler} accepts.
     */
    public boolean hasEncodableKeys() {
        final OutputSchema input = getChild().getOutput();
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            final int index = input.getColumnIndexById(columnIds.getQuick(i));
            if (index >= 0 && !SortKeyEncoder.isEncodable(ColumnType.tagOf(input.getColumnType(index)))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a key moves its NULLs from where the type of the key sorts them, see {@link #getNullPlacement}.
     */
    public boolean hasNullPlacement() {
        for (int i = 0, n = nullPlacements.size(); i < n; i++) {
            if (nullPlacements.getQuick(i) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the sort compares its rows by keys it encodes into bytes, see
     * {@link io.questdb.griffin.engine.orderby.SortKeyEncoder}: sorting by encoded keys is enabled and every key has a
     * type that encodes, as operator planning records with the algorithm. Operator planning picks a sort that keeps
     * copies of the rows the LIMIT selects, see {@link Algorithm#COPIED_LIMITED}, only where it does.
     */
    public boolean isEncoded() {
        checkPhysicalRead("SortPlan.isEncoded");
        return isEncoded;
    }

    /**
     * False when the query level that orders by this sort has no LIMIT.
     */
    public boolean isLimited() {
        return isLimited;
    }

    /**
     * True when a markout horizon join below delivers this order whenever it runs.
     */
    public boolean isMarkoutHorizon() {
        return isMarkoutHorizon;
    }

    /**
     * True when this sort reverses a negative LIMIT; it scans backward even over a filter.
     */
    public boolean isReversal() {
        return isReversal;
    }

    /**
     * The plan above the sort that may read the page frames of its rows in parallel instead of reading them back by
     * row id, see {@link #isRowIdRead}: a filter, or the HORIZON JOIN, or the aggregate over it, whose master the rows
     * are; null when none does.
     */
    public LogicalPlan getRowIdFrameReader() {
        return rowIdFrameReader;
    }

    /**
     * True when a consumer reads the sorted rows back by row id unless a frame reader takes their page frames instead,
     * see {@link #getRowIdFrameReader}: a SPLICE join, an ASOF or LT join over a slave it cannot copy, or a HORIZON
     * JOIN, through projections, filters, limits, sorts and the first branch of an EXCEPT or INTERSECT.
     */
    public boolean isRowIdRead() {
        return isRowIdRead;
    }

    /**
     * True when the sort orders the rows of a SAMPLE BY by its bucket where the query states no order: a GROUP BY over
     * the bucket emits its groups in no order, while the SAMPLE BY cursor emits them in this one, so the optimiser drops
     * the sort over the cursor.
     */
    public boolean isSampleByBucketOrder() {
        return isSampleByBucketOrder;
    }

    /**
     * True when the input of a sort that stops early by its first key, see {@link Algorithm#PRESORTED_COPIED_LIMITED},
     * emits that key, its designated timestamp, in the direction opposite to the sort's: operator planning records it
     * with the algorithm from the order the plan proves, and the generator hands it to the sort, which then keeps the
     * newest groups of equal key that cover the LIMIT instead of stopping early.
     */
    public boolean isScanAgainstOrder() {
        checkPhysicalRead("SortPlan.isScanAgainstOrder");
        return isScanAgainstOrder;
    }

    public void markMarkoutHorizon() {
        isMarkoutHorizon = true;
    }

    public void markReversal() {
        isReversal = true;
    }

    public void markRowIdRead(LogicalPlan frameReader) {
        isRowIdRead = true;
        rowIdFrameReader = frameReader;
    }

    public void markSampleByBucketOrder() {
        isSampleByBucketOrder = true;
    }

    public void markUnlimited() {
        isLimited = false;
    }

    public SortPlan of(LogicalPlan input, int position) {
        configure(input, position);
        return this;
    }

    public boolean requiresSort() {
        final Algorithm algorithm = getAlgorithm();
        return algorithm != Algorithm.INPUT_ORDER && algorithm != Algorithm.TIMESTAMP_DECLARATION;
    }

    public void setAlgorithm(Algorithm algorithm) {
        setAlgorithm(algorithm, false);
    }

    /**
     * Records the algorithm and, for a sort that stops early by its first key, whether its input emits that key
     * against the sort's order, see {@link #isScanAgainstOrder}.
     */
    public void setAlgorithm(Algorithm algorithm, boolean isScanAgainstOrder) {
        assert !isScanAgainstOrder || algorithm == Algorithm.PRESORTED_COPIED_LIMITED;
        this.algorithm = algorithm;
        this.isScanAgainstOrder = isScanAgainstOrder;
    }

    /**
     * Records whether the sort compares encoded keys, see {@link #isEncoded}.
     */
    public void setEncoded(boolean isEncoded) {
        this.isEncoded = isEncoded;
    }

    /**
     * Records where key {@code index} puts its NULLs, see {@link #getNullPlacement}.
     */
    public void setNullPlacement(int index, NullPlacement placement) {
        nullPlacements.extendAndSet(index, placement);
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.facts("directions", directions);
        visitor.facts("keyPositions", keyPositions);
        visitor.facts("nullPlacements", nullPlacements);
        visitor.fact("algorithm", algorithm);
        visitor.fact("isEncoded", isEncoded);
        visitor.fact("isLimited", isLimited);
        visitor.fact("isMarkoutHorizon", isMarkoutHorizon);
        visitor.fact("isReversal", isReversal);
        visitor.fact("isRowIdRead", isRowIdRead);
        visitor.fact("isSampleByBucketOrder", isSampleByBucketOrder);
        visitor.fact("isScanAgainstOrder", isScanAgainstOrder);
        visitor.fact("rowIdFrameReader", rowIdFrameReader);
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        PlanReads.columnIds(columnIds, null, visitor);
    }

    /**
     * How the generator implements a sort.
     */
    public enum Algorithm {
        /**
         * No sort: the input delivers the order.
         */
        INPUT_ORDER,
        /**
         * No sort: the input delivers the order, and the generator declares the sort's designated timestamp, which the
         * input does not designate, over it.
         */
        TIMESTAMP_DECLARATION,
        /**
         * Sorts the row ids of a random-access input.
         */
        LIGHT,
        /**
         * Sorts copies of the rows of an input without random access.
         */
        MATERIALIZED,
        /**
         * Keeps the rows the LIMIT over the sort selects, by row id of a random-access input.
         */
        LIMITED,
        /**
         * Keeps the rows the LIMIT over the sort selects, by row id of a random-access input that delivers them in
         * the order of the first key, its designated timestamp.
         */
        PRESORTED_LIMITED,
        /**
         * Keeps copies of the rows the LIMIT over the sort selects, from an input without random access, by encoded
         * keys.
         */
        COPIED_LIMITED,
        /**
         * Keeps copies of the rows the LIMIT over the sort selects, from an input without random access that emits
         * them in either order of the first key, its designated timestamp, by encoded keys, and stops early.
         */
        PRESORTED_COPIED_LIMITED,
        /**
         * Keeps the top rows of the LIMIT by a single LONG or TIMESTAMP key.
         */
        LONG_TOP_K,
        /**
         * Keeps the top rows of the LIMIT across workers that read the page frames under the filter of the input and
         * apply its predicate themselves.
         */
        PARALLEL_FILTERED_TOP_K,
        /**
         * Keeps the top rows of the LIMIT across workers that read the page frames of the input.
         */
        PARALLEL_TOP_K;

        /**
         * Whether the algorithm sorts only under the LIMIT over the sort, keeping the rows it selects: the limited
         * sorts, which keep row ids or copies of the rows, see {@link #isRowCopied}, and the top-K, see {@link #isTopK}.
         */
        public boolean isBounded() {
            return this == LIMITED || this == PRESORTED_LIMITED || this == COPIED_LIMITED || this == PRESORTED_COPIED_LIMITED || isTopK();
        }

        public boolean isFilterStolen() {
            return this == PARALLEL_FILTERED_TOP_K;
        }

        /**
         * Whether the algorithm builds no sort, as the input delivers the order.
         */
        public boolean isInputOrder() {
            return this == INPUT_ORDER || this == TIMESTAMP_DECLARATION;
        }

        /**
         * Whether the algorithm reads the rows of its input back by row id, which requires an input with random
         * access: the light sort, the limited sorts that keep row ids and the long top-K.
         */
        public boolean isInputReadByRowId() {
            return this == LIGHT || this == LIMITED || this == PRESORTED_LIMITED || this == LONG_TOP_K;
        }

        /**
         * Whether the algorithm keeps the top rows of the LIMIT across parallel workers.
         */
        public boolean isParallel() {
            return this == PARALLEL_TOP_K || this == PARALLEL_FILTERED_TOP_K;
        }

        /**
         * Whether the algorithm keeps copies of the rows of its input, which hold only the columns a copy can hold, see
         * {@link PlanToFactoryRules#copyRejectedColumn}: the materialized sort and the copied limited sorts.
         */
        public boolean isRowCopied() {
            return this == MATERIALIZED || this == COPIED_LIMITED || this == PRESORTED_COPIED_LIMITED;
        }

        /**
         * Whether the algorithm keeps the top rows of the LIMIT over the sort, which a count bounds, see
         * {@link #isBounded}: the long top-K and the parallel ones.
         */
        public boolean isTopK() {
            return this == LONG_TOP_K || this == PARALLEL_TOP_K || this == PARALLEL_FILTERED_TOP_K;
        }
    }
}
