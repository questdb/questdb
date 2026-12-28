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

import io.questdb.std.Chars;
import io.questdb.std.ObjList;

/**
 * Group keys followed by aggregate outputs, independent of executables; the shape of GROUP BY and SAMPLE BY.
 * <p>
 * A grouping of a SAMPLE BY records the SAMPLE BY grid: its period, the time zone and offset that align its buckets,
 * the input column the buckets floor and the grouping key that outputs the bucket. It also records the facts of the
 * clause and its input from which the optimiser picks the operator that computes it, see
 * {@link #isSampleByCursorRequired()}.
 */
public abstract sealed class GroupingPlan extends UnaryPlan permits AggregatePlan, SampleByPlan {
    private final ObjList<FunctionExpression> aggregates = new ObjList<>();
    private final ObjList<BoundExpression> groupingExpressions = new ObjList<>();
    private int bucketKeyIndex = -1;
    private boolean hasConstantLeadingGroupBy;
    private boolean hasDirectTableInput;
    private boolean hasExplicitGrouping;
    private boolean hasKeySpellingKept;
    private boolean hasSampleByDesignatedInput;
    private boolean hasSampleByFill;
    private boolean hasSampleByRange;
    private boolean hasSampleBySteppableStride;
    private boolean hasSampleByTableInput;
    private boolean hasSampleByTimestampDeclaration;
    private boolean isSampleByBucketRead;
    private boolean isSampleByCursorRequired;
    private boolean isSampleByOrderDeclared;
    private BoundExpression offset;
    private int periodPosition;
    private CharSequence periodToken;
    private char periodUnit;
    private int periodUnitPosition;
    private long stride;
    private int timestampColumnId = -1;
    private BoundExpression timezone;

    @Override
    void ownNames() {
        super.ownNames();
        periodToken = Chars.toString(periodToken);
    }

    @Override
    public void clear() {
        super.clear();
        aggregates.clear();
        groupingExpressions.clear();
        bucketKeyIndex = -1;
        hasConstantLeadingGroupBy = false;
        hasDirectTableInput = false;
        hasExplicitGrouping = false;
        hasKeySpellingKept = false;
        hasSampleByDesignatedInput = false;
        hasSampleByFill = false;
        hasSampleByRange = false;
        hasSampleBySteppableStride = false;
        hasSampleByTableInput = false;
        hasSampleByTimestampDeclaration = false;
        isSampleByBucketRead = false;
        isSampleByCursorRequired = false;
        isSampleByOrderDeclared = false;
        offset = null;
        periodPosition = 0;
        periodToken = null;
        periodUnit = 0;
        periodUnitPosition = 0;
        stride = 0;
        timestampColumnId = -1;
        timezone = null;
    }

    /**
     * Copies the grouping of {@code grouping}, its keys, aggregates, SAMPLE BY grid and facts, but not its input or
     * output.
     */
    public void copyGroupingFrom(GroupingPlan grouping) {
        aggregates.addAll(grouping.aggregates);
        groupingExpressions.addAll(grouping.groupingExpressions);
        bucketKeyIndex = grouping.bucketKeyIndex;
        hasConstantLeadingGroupBy = grouping.hasConstantLeadingGroupBy;
        hasDirectTableInput = grouping.hasDirectTableInput;
        hasExplicitGrouping = grouping.hasExplicitGrouping;
        hasKeySpellingKept = grouping.hasKeySpellingKept;
        hasSampleByDesignatedInput = grouping.hasSampleByDesignatedInput;
        hasSampleByFill = grouping.hasSampleByFill;
        hasSampleByRange = grouping.hasSampleByRange;
        hasSampleBySteppableStride = grouping.hasSampleBySteppableStride;
        hasSampleByTableInput = grouping.hasSampleByTableInput;
        hasSampleByTimestampDeclaration = grouping.hasSampleByTimestampDeclaration;
        isSampleByBucketRead = grouping.isSampleByBucketRead;
        isSampleByCursorRequired = grouping.isSampleByCursorRequired;
        isSampleByOrderDeclared = grouping.isSampleByOrderDeclared;
        offset = grouping.offset;
        periodPosition = grouping.periodPosition;
        periodToken = grouping.periodToken;
        periodUnit = grouping.periodUnit;
        periodUnitPosition = grouping.periodUnitPosition;
        stride = grouping.stride;
        timestampColumnId = grouping.timestampColumnId;
        timezone = grouping.timezone;
    }

    public ObjList<FunctionExpression> getAggregates() {
        return aggregates;
    }

    /**
     * The index of the grouping key that outputs the SAMPLE BY bucket, the floor of
     * {@link #getTimestampColumnId() the timestamp} on the grid; -1 when no key does, which every grouping that no
     * SAMPLE BY lowered to reports.
     */
    public int getBucketKeyIndex() {
        return bucketKeyIndex;
    }

    public ObjList<BoundExpression> getGroupingExpressions() {
        return groupingExpressions;
    }

    /**
     * The WITH OFFSET of the SAMPLE BY, as the binder bound and validated it, which reads a NULL offset as the default;
     * null for an alignment to the first observation.
     */
    public BoundExpression getOffset() {
        return offset;
    }

    public int getOffsetPosition() {
        return offset == null ? 0 : offset.getPosition();
    }

    public int getPeriodPosition() {
        return periodPosition;
    }

    /**
     * The SAMPLE BY period as written, such as {@code 15m}; null when a constant expression states the period's
     * {@link #getStride() stride}, and for a grouping that no SAMPLE BY lowered to.
     */
    public CharSequence getPeriodToken() {
        return periodToken;
    }

    public char getPeriodUnit() {
        return periodUnit;
    }

    public int getPeriodUnitPosition() {
        return periodUnitPosition;
    }

    /**
     * The number of {@link #getPeriodUnit() units} in a SAMPLE BY period, which the binder validated with the grammar
     * of the shape, whether the {@link #getPeriodToken() period token} or a constant expression states it.
     */
    public long getStride() {
        return stride;
    }

    /**
     * The input column the SAMPLE BY buckets floor; -1 for a grouping that no SAMPLE BY lowered to.
     */
    public int getTimestampColumnId() {
        return timestampColumnId;
    }

    /**
     * The TIME ZONE of the SAMPLE BY, as the binder bound and validated it; null without one. The bucket key of an
     * {@link AggregatePlan} floors in UTC instead where the binder converts the range to UTC: for a UTC zone, and for
     * a sub-day stride with FROM.
     */
    public BoundExpression getTimezone() {
        return timezone;
    }

    public int getTimezonePosition() {
        return timezone == null ? 0 : timezone.getPosition();
    }

    /**
     * True when the first GROUP BY expression is a constant, which forms no grouping key.
     */
    public boolean hasConstantLeadingGroupBy() {
        return hasConstantLeadingGroupBy;
    }

    /**
     * True when every FROM item of the aggregate's query level is a table or a table function, none a sub-query.
     */
    public boolean hasDirectTableInput() {
        return hasDirectTableInput;
    }

    public boolean hasExplicitGrouping() {
        return hasExplicitGrouping;
    }

    /**
     * True when each input row groups once per grouping set, see {@link AggregatePlan#getGroupingSets()}.
     */
    public boolean hasGroupingSets() {
        return false;
    }

    /**
     * True when an otherwise pass-through projection above keeps a grouping key's GROUP BY spelling
     * where the SELECT list names it in a different case.
     */
    public boolean hasKeySpellingKept() {
        return hasKeySpellingKept;
    }

    /**
     * True when the input of the SAMPLE BY designates the timestamp its buckets floor, in either direction; a join that
     * NULL-extends the input that designates it designates none. The fact does not prove ascending order: the SAMPLE BY
     * cursor, which reads the rows in the order of their buckets, rejects a descending input.
     */
    public boolean hasSampleByDesignatedInput() {
        return hasSampleByDesignatedInput;
    }

    /**
     * True when the SAMPLE BY fills its gaps: its FILL states a value other than NONE.
     */
    public boolean hasSampleByFill() {
        return hasSampleByFill;
    }

    /**
     * True when the SAMPLE BY states a FROM or TO bound.
     */
    public boolean hasSampleByRange() {
        return hasSampleByRange;
    }

    /**
     * True when the SAMPLE BY cursor and a fill can step from bucket to bucket of the stride on the timestamp the
     * SAMPLE BY samples, see {@link io.questdb.griffin.engine.groupby.TimestampSamplerFactory#isSteppableStride}; a
     * GROUP BY over the bucket floors the timestamp by any stride.
     */
    public boolean hasSampleBySteppableStride() {
        return hasSampleBySteppableStride;
    }

    /**
     * True when the first FROM item of the SAMPLE BY's query level reads a table, other than through the view of an
     * EXPIRE ROWS policy, rather than a sub-query.
     */
    public boolean hasSampleByTableInput() {
        return hasSampleByTableInput;
    }

    /**
     * True when the SAMPLE BY's query level declares the timestamp it samples: the designated timestamp of the table it
     * reads, or a TIMESTAMP clause.
     */
    public boolean hasSampleByTimestampDeclaration() {
        return hasSampleByTimestampDeclaration;
    }

    /**
     * True when a SAMPLE BY states the grouping, whichever operator computes it; false for a GROUP BY.
     */
    public boolean isSampleBy() {
        return timestampColumnId >= 0;
    }

    /**
     * True when the query level of the SAMPLE BY reads its bucket: a SELECT or ORDER BY expression reads the timestamp,
     * or a FILL steps through the buckets. The SAMPLE BY cursor buckets its rows whether or not a key outputs the
     * bucket, so it groups by no bucket key the level leaves unread.
     */
    public boolean isSampleByBucketRead() {
        return isSampleByBucketRead;
    }

    /**
     * True when only the SAMPLE BY cursor computes the clause: it aligns to the first observation, states its stride as
     * an expression apart from the unit, bounds FROM by anything other than a constant literal, such as a bind variable,
     * a call or a sub-query, converts the FROM of a stride shorter than a day with a time zone that only execution
     * knows, or fills linearly. The binder rejects each of these with grouping sets, which only a GROUP BY computes. A
     * GROUP BY over the bucket, which floors the timestamp, computes every other SAMPLE BY. The optimiser picks the
     * operator from these facts and those beside them, and the plan verifier checks that the operator agrees with them.
     */
    public boolean isSampleByCursorRequired() {
        return isSampleByCursorRequired;
    }

    /**
     * True when nothing but a TIMESTAMP clause says that the rows of the SAMPLE BY have the order of the timestamp it
     * samples, and the engine that runs it, the batch engine, does not rely on that.
     */
    public boolean isSampleByOrderDeclared() {
        return isSampleByOrderDeclared;
    }

    /**
     * Makes the node a grouping of the rows of {@code input}.
     */
    public abstract GroupingPlan of(LogicalPlan input, int position);

    public void setBucketKeyIndex(int bucketKeyIndex) {
        this.bucketKeyIndex = bucketKeyIndex;
    }

    public void setConstantLeadingGroupBy(boolean hasConstantLeadingGroupBy) {
        this.hasConstantLeadingGroupBy = hasConstantLeadingGroupBy;
    }

    public void setDirectTableInput(boolean hasDirectTableInput) {
        this.hasDirectTableInput = hasDirectTableInput;
    }

    public void setExplicitGrouping(boolean hasExplicitGrouping) {
        this.hasExplicitGrouping = hasExplicitGrouping;
    }

    public void setKeySpellingKept(boolean hasKeySpellingKept) {
        this.hasKeySpellingKept = hasKeySpellingKept;
    }

    public void setOffset(BoundExpression offset) {
        this.offset = offset;
    }

    public void setPeriod(CharSequence token, long stride, int position, char unit, int unitPosition) {
        this.periodToken = token;
        this.stride = stride;
        this.periodPosition = position;
        this.periodUnit = unit;
        this.periodUnitPosition = unitPosition;
    }

    /**
     * Records whether the query level reads the SAMPLE BY bucket, see {@link #isSampleByBucketRead()}.
     */
    public void setSampleByBucketRead(boolean isBucketRead) {
        this.isSampleByBucketRead = isBucketRead;
    }

    public void setSampleByCursorRequired(boolean isCursorRequired) {
        this.isSampleByCursorRequired = isCursorRequired;
    }

    public void setSampleByDesignatedInput(boolean hasDesignatedInput) {
        this.hasSampleByDesignatedInput = hasDesignatedInput;
    }

    public void setSampleByFill(boolean hasFill) {
        this.hasSampleByFill = hasFill;
    }

    public void setSampleByOrderDeclared(boolean isOrderDeclared) {
        this.isSampleByOrderDeclared = isOrderDeclared;
    }

    public void setSampleByRange(boolean hasRange) {
        this.hasSampleByRange = hasRange;
    }

    public void setSampleBySteppableStride(boolean hasSteppableStride) {
        this.hasSampleBySteppableStride = hasSteppableStride;
    }

    public void setSampleByTableInput(boolean hasTableInput) {
        this.hasSampleByTableInput = hasTableInput;
    }

    public void setSampleByTimestampDeclaration(boolean hasTimestampDeclaration) {
        this.hasSampleByTimestampDeclaration = hasTimestampDeclaration;
    }

    public void setTimestampColumnId(int timestampColumnId) {
        this.timestampColumnId = timestampColumnId;
    }

    public void setTimezone(BoundExpression timezone) {
        this.timezone = timezone;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.fact("bucketKeyIndex", bucketKeyIndex);
        visitor.fact("hasConstantLeadingGroupBy", hasConstantLeadingGroupBy);
        visitor.fact("hasDirectTableInput", hasDirectTableInput);
        visitor.fact("hasExplicitGrouping", hasExplicitGrouping);
        visitor.fact("hasKeySpellingKept", hasKeySpellingKept);
        visitor.fact("hasSampleByDesignatedInput", hasSampleByDesignatedInput);
        visitor.fact("hasSampleByFill", hasSampleByFill);
        visitor.fact("hasSampleByRange", hasSampleByRange);
        visitor.fact("hasSampleBySteppableStride", hasSampleBySteppableStride);
        visitor.fact("hasSampleByTableInput", hasSampleByTableInput);
        visitor.fact("hasSampleByTimestampDeclaration", hasSampleByTimestampDeclaration);
        visitor.fact("isSampleByBucketRead", isSampleByBucketRead);
        visitor.fact("isSampleByCursorRequired", isSampleByCursorRequired);
        visitor.fact("isSampleByOrderDeclared", isSampleByOrderDeclared);
        visitor.fact("periodPosition", periodPosition);
        visitor.fact("periodToken", periodToken);
        visitor.fact("periodUnit", periodUnit);
        visitor.fact("periodUnitPosition", periodUnitPosition);
        visitor.fact("stride", stride);
    }

    /**
     * A grouping key reads the expression it groups by, and an aggregate output its aggregate.
     */
    @Override
    public void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor) {
        final int keyCount = groupingExpressions.size();
        visitor.visitExpression(outputIndex < keyCount ? groupingExpressions.getQuick(outputIndex) : aggregates.getQuick(outputIndex - keyCount));
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        PlanReads.expressions(groupingExpressions, visitor);
        PlanReads.functions(aggregates, visitor);
        timestampColumnId = PlanReads.columnId(timestampColumnId, -1, visitor);
        offset = PlanReads.expression(offset, visitor);
        timezone = PlanReads.expression(timezone, visitor);
    }
}
