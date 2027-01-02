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

import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;

/**
 * A GROUP BY grouping, or a decorrelation domain: the distinct values of the outer columns of a LATERAL join, which
 * it reads from the master input that defines them, see {@link SourceReadPlan}, or from a copy of the master prefix.
 */
public final class AggregatePlan extends GroupingPlan {
    public static final ObjectFactory<AggregatePlan> FACTORY = AggregatePlan::new;
    private final ObjList<IntList> groupingSets = new ObjList<>();
    // output column indexes actually read by upstream operators in batch mode, when fewer than all outputs are read
    private final IntList readOutputColumns = new IntList();
    // per output column the most digits of its value, empty until derived, see addValueDigits()
    private final IntList valueDigits = new IntList();
    private Algorithm algorithm;
    private PlanToFactoryRules.AggregateFactory factory;
    private HashJoinAggregation hashJoin;
    private boolean hasReadOutputColumns;
    private boolean isInputOrderKept;
    private boolean isStreamBackward;
    private boolean isStreamInputReversed;
    private int readerCount;
    private SortDirection requestedDirection;
    private int requestedOrderColumnId = -1;
    private LimitPlan requestedTopK;
    private int requestedTopKColumnId = -1;
    private int sharedConsumerCount;
    private int sourceReadCount;
    private int streamKeyIndex = -1;

    @Override
    public void clear() {
        super.clear();
        groupingSets.clear();
        readOutputColumns.clear();
        valueDigits.clear();
        algorithm = null;
        factory = null;
        hashJoin = null;
        hasReadOutputColumns = false;
        isInputOrderKept = false;
        isStreamBackward = false;
        isStreamInputReversed = false;
        readerCount = 0;
        requestedDirection = null;
        requestedOrderColumnId = -1;
        requestedTopK = null;
        requestedTopKColumnId = -1;
        sharedConsumerCount = 0;
        sourceReadCount = 0;
        streamKeyIndex = -1;
    }

    /**
     * Records one output column index that an upstream operator reads in batch mode.
     */
    public void addReadOutputColumn(int index) {
        readOutputColumns.add(index);
    }

    /**
     * Resets the tracked read output columns before recording a fresh set.
     */
    public void clearReadOutputColumns() {
        readOutputColumns.clear();
        hasReadOutputColumns = false;
    }

    /**
     * Copies the tracked read output columns from {@code other}.
     */
    public void copyReadOutputColumnsFrom(AggregatePlan other) {
        readOutputColumns.clear();
        hasReadOutputColumns = other.hasReadOutputColumns;
        if (hasReadOutputColumns) {
            readOutputColumns.addAll(other.readOutputColumns);
        }
    }

    /**
     * Records one more domain read of the decorrelation domain, see {@link #getReaderCount()}.
     */
    public void addReader() {
        readerCount++;
    }

    /**
     * Records what the batch planner derives of the values of the next output column, once the optimiser has fixed them:
     * the most {@code digits} of a decimal or an integer value, -1 when nothing tells any.
     */
    public void addValueDigits(int digits) {
        assert !hasValueDigits();
        valueDigits.add(digits);
    }

    /**
     * The GROUP BY execution operator planning records for the aggregate; null for a count, a timestamp endpoint, a
     * posting-index distinct and a horizon join, which build no GROUP BY. A count fused into the hash join under it,
     * {@link Algorithm#HASH_JOIN}, builds one.
     */
    public Algorithm getAlgorithm() {
        checkPhysicalRead("AggregatePlan.algorithm");
        return algorithm;
    }

    /**
     * The factory the generator builds for the aggregate, which operator planning records with the algorithm; null
     * before it does, when {@link PlanToFactoryRules#derivedAggregateFactory} derives it from the shape of the
     * aggregate.
     */
    public PlanToFactoryRules.AggregateFactory getFactory() {
        checkPhysicalRead("AggregatePlan.factory");
        return factory;
    }

    /**
     * The grouping sets of a ROLLUP, CUBE or GROUPING SETS: each lists the indexes of the grouping keys the set groups
     * by, and the rows of the set read every other key as NULL. Empty for any other aggregate. A key outside some set
     * is a plain input column that no other key reads, so rolling it up nulls that key alone.
     */
    public ObjList<IntList> getGroupingSets() {
        return groupingSets;
    }

    /**
     * How the GROUP BY fuses into the hash join under it, recorded with {@link Algorithm#HASH_JOIN}; null otherwise.
     */
    public HashJoinAggregation getHashJoin() {
        checkPhysicalRead("AggregatePlan.hashJoin");
        return hashJoin;
    }

    /**
     * The number of domain reads of the decorrelation domain, see {@link DomainReadPlan}, which decorrelation and the
     * plan copier count. Filter placement pushes no filter into a domain other consumers read.
     */
    public int getReaderCount() {
        return readerCount;
    }

    /**
     * The number of shared cursors the generator hands out from the factory it builds once for the aggregate, which
     * {@code OperatorPlanning} counts as it plans their consumers: the source reads that read the aggregate's rows
     * through a shared cursor, as their source or as the head of their source's set operations, see
     * {@link SourceReadPlan#getSharedHead()}, and the domain reads of a decorrelation domain that read it through a
     * shared cursor, see {@link ReadPlan.Algorithm#SHARED}. A read that builds the plan again, or that reads a copy
     * of its rows, reads none.
     */
    public int getSharedConsumerCount() {
        checkPhysicalRead("AggregatePlan.sharedConsumerCount");
        return sharedConsumerCount;
    }

    /**
     * The number of source reads of the query level that will read the aggregate's rows through a shared cursor,
     * which {@code OperatorPlanning} counts before it plans the level, as far as the shape of the plan decides it.
     */
    public int getSourceReadCount() {
        checkPhysicalRead("AggregatePlan.sourceReadCount");
        return sourceReadCount;
    }

    /**
     * The direction the consumer requests the rows in by {@link #getRequestedOrderColumnId()}, null for none.
     */
    public SortDirection getRequestedDirection() {
        return requestedDirection;
    }

    /**
     * The output column the consumer requests the rows ordered by, -1 for none.
     */
    public int getRequestedOrderColumnId() {
        return requestedOrderColumnId;
    }

    /**
     * The LIMIT of the consumer's sort that orders the rows by {@link #getRequestedTopKColumnId()} alone and keeps its
     * first rows, null for none.
     */
    public LimitPlan getRequestedTopK() {
        return requestedTopK;
    }

    /**
     * The output column the sort of {@link #getRequestedTopK()} orders the rows by, -1 for none.
     */
    public int getRequestedTopKColumnId() {
        return requestedTopKColumnId;
    }

    /**
     * The index of the grouping expression a stream GROUP BY finishes its groups by, -1 for a hash GROUP BY. The key
     * never decreases along the input rows, so the GROUP BY emits the groups of each key value once the input moves
     * past it, in the order of the key, and in reverse order when it scans its input backward, see
     * {@link #isStreamBackward()}.
     */
    public int getStreamKeyIndex() {
        checkPhysicalRead("AggregatePlan.streamKeyIndex");
        return streamKeyIndex;
    }

    /**
     * The most digits of a value of the output column at {@code index}, or -1, see {@link #addValueDigits}.
     */
    public int getValueDigits(int index) {
        assert hasValueDigits();
        return valueDigits.getQuick(index);
    }

    /**
     * Output column indexes read by upstream operators when {@link #hasReadOutputColumns()} is true.
     */
    public IntList getReadOutputColumns() {
        return readOutputColumns;
    }

    /**
     * Whether {@code ColumnPruning} recorded a strict subset of output columns read by upstream operators.
     */
    public boolean hasReadOutputColumns() {
        return hasReadOutputColumns;
    }

    public void setHasReadOutputColumns(boolean hasReadOutputColumns) {
        this.hasReadOutputColumns = hasReadOutputColumns;
    }

    @Override
    public boolean hasGroupingSets() {
        return groupingSets.size() > 0;
    }

    /**
     * Whether the batch planner derived the digits of every output column, see {@link #addValueDigits}.
     */
    public boolean hasValueDigits() {
        return valueDigits.size() == getOutput().getColumnCount();
    }

    /**
     * Whether the aggregate keeps the ordering operators beneath it although its result does not depend on its input
     * order: filter placement marks a later branch of a set operation whose first branch emits its rows in input
     * order, see {@code AggregateInputOrder}, and the plan copier copies the mark.
     */
    public boolean isInputOrderKept() {
        return isInputOrderKept;
    }

    /**
     * True when the aggregate groups its whole input into the one row it returns. Grouping sets return a row per set,
     * even when no set has a key.
     */
    public boolean isSingleGroup() {
        return getGroupingExpressions().size() == 0 && !hasGroupingSets();
    }

    /**
     * Whether the stream GROUP BY emits its groups in descending key order: either because its input already arrives
     * descending or because operator planning reversed a forward scan of its input, see
     * {@link #isStreamInputReversed()}.
     */
    public boolean isStreamBackward() {
        checkPhysicalRead("AggregatePlan.isStreamBackward");
        return isStreamBackward;
    }

    /**
     * Whether operator planning reversed a forward scan under this stream GROUP BY, so input rows arrive in reverse of
     * the input order and row order within each group must be inverted back.
     */
    public boolean isStreamInputReversed() {
        checkPhysicalRead("AggregatePlan.isStreamInputReversed");
        return isStreamInputReversed;
    }

    /**
     * Whether other consumers will read the aggregate's rows: source reads of it, see {@link #getSourceReadCount()},
     * or domain reads of the decorrelation domain, see {@link #getReaderCount()}, which read it through shared cursors
     * whenever its GROUP BY serves them.
     */
    public boolean hasSharedConsumers() {
        checkPhysicalRead("AggregatePlan.sourceReadCount");
        return sourceReadCount > 0 || readerCount > 0;
    }

    @Override
    public AggregatePlan of(LogicalPlan input, int position) {
        configure(input, position);
        return this;
    }

    /**
     * Records a GROUP BY that reads the aggregate's input; {@link #setHashJoin} records the fused one.
     */
    public void setAlgorithm(Algorithm algorithm) {
        assert algorithm != Algorithm.HASH_JOIN;
        this.algorithm = algorithm;
        hashJoin = null;
    }

    /**
     * Records the factory the generator builds for the aggregate, see {@link #getFactory}.
     */
    public void setFactory(PlanToFactoryRules.AggregateFactory factory) {
        this.factory = factory;
    }

    /**
     * Records the GROUP BY fused into the hash join under it, which builds a GROUP BY, see
     * {@link PlanToFactoryRules.AggregateFactory#GROUP_BY}, even for a count.
     */
    public void setHashJoin(HashJoinAggregation hashJoin) {
        algorithm = Algorithm.HASH_JOIN;
        factory = PlanToFactoryRules.AggregateFactory.GROUP_BY;
        this.hashJoin = hashJoin;
    }

    public void setInputOrderKept(boolean isInputOrderKept) {
        this.isInputOrderKept = isInputOrderKept;
    }

    /**
     * Records the order the consumer requests the rows in, see {@link #getRequestedOrderColumnId()}.
     */
    public void setRequestedOrder(int requestedOrderColumnId, SortDirection requestedDirection) {
        this.requestedOrderColumnId = requestedOrderColumnId;
        this.requestedDirection = requestedDirection;
    }

    public void setRequestedTopK(int requestedTopKColumnId, LimitPlan requestedTopK) {
        this.requestedTopKColumnId = requestedTopKColumnId;
        this.requestedTopK = requestedTopK;
    }

    public void setSharedConsumerCount(int sharedConsumerCount) {
        this.sharedConsumerCount = sharedConsumerCount;
    }

    public void setSourceReadCount(int sourceReadCount) {
        this.sourceReadCount = sourceReadCount;
    }

    /**
     * Records how the GROUP BY groups its rows: by hash for a negative {@code streamKeyIndex}, else as a stream by the
     * grouping expression at that index, emitting groups descending when {@code isStreamBackward}, see
     * {@link #getStreamKeyIndex()}.
     */
    public void setStreaming(int streamKeyIndex, boolean isStreamBackward) {
        setStreaming(streamKeyIndex, isStreamBackward, false);
    }

    /**
     * Records how the GROUP BY groups its rows: by hash for a negative {@code streamKeyIndex}, else as a stream by the
     * grouping expression at that index, emitting groups descending when {@code isStreamBackward}, and inverting
     * intra-group row order when {@code isStreamInputReversed} because a forward scan was flipped backward.
     */
    public void setStreaming(int streamKeyIndex, boolean isStreamBackward, boolean isStreamInputReversed) {
        assert streamKeyIndex >= 0 || !isStreamBackward;
        assert isStreamBackward || !isStreamInputReversed;
        this.streamKeyIndex = streamKeyIndex;
        this.isStreamBackward = isStreamBackward;
        this.isStreamInputReversed = isStreamInputReversed;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.facts("groupingSets", groupingSets);
        visitor.fact("algorithm", algorithm);
        visitor.fact("factory", factory);
        visitor.reference("hashJoin", hashJoin);
        visitor.fact("hasReadOutputColumns", hasReadOutputColumns);
        visitor.facts("readOutputColumns", readOutputColumns);
        visitor.fact("isInputOrderKept", isInputOrderKept);
        visitor.fact("isStreamBackward", isStreamBackward);
        visitor.fact("isStreamInputReversed", isStreamInputReversed);
        visitor.fact("readerCount", readerCount);
        visitor.fact("requestedDirection", requestedDirection);
        visitor.fact("requestedOrderColumnId", requestedOrderColumnId);
        visitor.reference("requestedTopK", requestedTopK);
        visitor.fact("requestedTopKColumnId", requestedTopKColumnId);
        visitor.fact("sharedConsumerCount", sharedConsumerCount);
        visitor.fact("sourceReadCount", sourceReadCount);
        visitor.fact("streamKeyIndex", streamKeyIndex);
        visitor.facts("valueDigits", valueDigits);
    }

    /**
     * How the generator executes the GROUP BY: on one thread, in parallel over the page frames of its input or over
     * the frames under a filter it steals from its input, in the vectorised GROUP BY of a single key, which order
     * planning never picks over a table whose parquet partitions store a column under a converted type, or fused into
     * the two-input hash join under it as {@link #getHashJoin()} records.
     */
    public enum Algorithm {
        HASH_JOIN, PARALLEL, PARALLEL_STOLEN_FILTER, SERIAL, VECTORISED;

        /**
         * Whether the GROUP BY steals the filter of its input and runs it in parallel on the frames under it.
         */
        public boolean isFilterStolen() {
            return this == PARALLEL_STOLEN_FILTER;
        }

        /**
         * Whether the GROUP BY aggregates on several workers, each over its share of the page frames of its input or
         * of the frames under the filter it steals.
         */
        public boolean isParallel() {
            return this == PARALLEL || this == PARALLEL_STOLEN_FILTER;
        }
    }
}
