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
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;

public final class FillPlan extends ForwardingPlan {
    public static final ObjectFactory<FillPlan> FACTORY = FillPlan::new;
    private final ObjList<FillMode> modes = new ObjList<>();
    private final IntList sourceColumnIds = new IntList();
    private final IntList targetColumnIds = new IntList();
    private final ObjList<CharSequence> tokens = new ObjList<>();
    private final ObjList<BoundExpression> values = new ObjList<>();
    private Algorithm algorithm;
    private BoundExpression from;
    private boolean isSortEncoded;
    private BoundExpression offset;
    private char periodUnit;
    private int periodUnitPosition;
    private SortPlan.Algorithm sortAlgorithm;
    private long stride;
    private int timestampColumnId = -1;
    private BoundExpression timezone;
    private BoundExpression to;

    static boolean isNonNullFillConstant(BoundExpression value) {
        return value != null && !(value instanceof ConstantExpression constant && constant.isNull());
    }

    @Override
    public void adjustDerivedOutput(OutputSchema output) {
        for (int i = 0, n = targetColumnIds.size(); i < n; i++) {
            if (modes.getQuick(i) == FillMode.VALUE && isNonNullFillConstant(values.getQuick(i))) {
                final int outIndex = output.getColumnIndexById(targetColumnIds.getQuick(i));
                if (outIndex >= 0 && ColumnType.isSymbol(output.getColumnType(outIndex))) {
                    output.setSymbolTableStatic(outIndex, false);
                }
            }
        }
    }

    @Override
    void ownNames() {
        super.ownNames();
        OutputSchema.ownNames(tokens);
    }

    @Override
    public void clear() {
        super.clear();
        modes.clear();
        sourceColumnIds.clear();
        targetColumnIds.clear();
        tokens.clear();
        values.clear();
        algorithm = null;
        from = null;
        isSortEncoded = false;
        offset = null;
        periodUnit = 0;
        periodUnitPosition = 0;
        sortAlgorithm = null;
        stride = 0;
        timestampColumnId = -1;
        timezone = null;
        to = null;
    }

    /**
     * The bucket timestamp: the input, a hash aggregate, designates none.
     */
    @Override
    public int derivedTimestampIndex() {
        return getChild().getOutput().getColumnIndexById(timestampColumnId);
    }

    /**
     * The order the fill reads its input buckets in, which operator planning records; null before planning.
     */
    public Algorithm getAlgorithm() {
        checkPhysicalRead("FillPlan.algorithm");
        return algorithm;
    }

    public BoundExpression getFrom() {
        return from;
    }

    /**
     * The fill of each target column: {@link FillMode#KEY}, {@link FillMode#NULL}, {@link FillMode#PREV},
     * {@link FillMode#PREV_COLUMN} or {@link FillMode#VALUE}.
     */
    public ObjList<FillMode> getModes() {
        return modes;
    }

    public BoundExpression getOffset() {
        return offset;
    }

    public int getOffsetPosition() {
        return offset == null ? 0 : offset.getPosition();
    }

    public char getPeriodUnit() {
        return periodUnit;
    }

    public int getPeriodUnitPosition() {
        return periodUnitPosition;
    }

    /**
     * How a fill that sorts its buckets, see {@link Algorithm#SORTED}, sorts them, which operator planning records: by
     * row id of its input, {@link SortPlan.Algorithm#LIGHT}, or by copies of its rows,
     * {@link SortPlan.Algorithm#MATERIALIZED}; null for a fill of another algorithm and before planning.
     */
    public SortPlan.Algorithm getSortAlgorithm() {
        checkPhysicalRead("FillPlan.sortAlgorithm");
        return sortAlgorithm;
    }

    /**
     * Whether the sort of a fill that sorts its buckets compares encoded keys, as the configured strategy asks and
     * operator planning records with the sort; false for a fill of another algorithm.
     */
    public boolean isSortEncoded() {
        checkPhysicalRead("FillPlan.isSortEncoded");
        return isSortEncoded;
    }

    public IntList getSourceColumnIds() {
        return sourceColumnIds;
    }

    /**
     * The number of {@link #getPeriodUnit() units} in a bucket, which the binder validated.
     */
    public long getStride() {
        return stride;
    }

    public IntList getTargetColumnIds() {
        return targetColumnIds;
    }

    public int getTimestampColumnId() {
        return timestampColumnId;
    }

    public BoundExpression getTimezone() {
        return timezone;
    }

    public int getTimezonePosition() {
        return timezone == null ? 0 : timezone.getPosition();
    }

    public BoundExpression getTo() {
        return to;
    }

    public int getToPosition() {
        return to == null ? 0 : to.getPosition();
    }

    public ObjList<CharSequence> getTokens() {
        return tokens;
    }

    public ObjList<BoundExpression> getValues() {
        return values;
    }

    public boolean hasNonNullSymbolConstantFill(int targetColumnId) {
        final int index = targetColumnIds.indexOf(targetColumnId, 0, targetColumnIds.size());
        if (index < 0 || modes.getQuick(index) != FillMode.VALUE) {
            return false;
        }
        final int outIndex = getOutput().getColumnIndexById(targetColumnId);
        return outIndex >= 0
                && ColumnType.isSymbol(getOutput().getColumnType(outIndex))
                && isNonNullFillConstant(values.getQuick(index));
    }

    public FillPlan of(LogicalPlan input, int position) {
        configure(input, position);
        return this;
    }

    public void setAlgorithm(Algorithm algorithm) {
        setAlgorithm(algorithm, null);
    }

    /**
     * Records the algorithm and, for a fill that sorts its buckets, the sort, see {@link #getSortAlgorithm}.
     */
    public void setAlgorithm(Algorithm algorithm, SortPlan.Algorithm sortAlgorithm) {
        setAlgorithm(algorithm, sortAlgorithm, false);
    }

    /**
     * Records the algorithm and, for a fill that sorts its buckets, the sort, see {@link #getSortAlgorithm}, and whether
     * it compares encoded keys, see {@link #isSortEncoded}.
     */
    public void setAlgorithm(Algorithm algorithm, SortPlan.Algorithm sortAlgorithm, boolean isSortEncoded) {
        assert sortAlgorithm != null || !isSortEncoded;
        this.algorithm = algorithm;
        this.sortAlgorithm = sortAlgorithm;
        this.isSortEncoded = isSortEncoded;
    }

    public void setFrom(BoundExpression from) {
        this.from = from;
    }

    public void setOffset(BoundExpression offset) {
        this.offset = offset;
    }

    public void setPeriod(long stride, char unit, int unitPosition) {
        this.stride = stride;
        this.periodUnit = unit;
        this.periodUnitPosition = unitPosition;
    }

    public void setTimestampColumnId(int timestampColumnId) {
        this.timestampColumnId = timestampColumnId;
    }

    public void setTimezone(BoundExpression timezone) {
        this.timezone = timezone;
    }

    public void setTo(BoundExpression to) {
        this.to = to;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.facts("modes", modes);
        visitor.facts("tokens", tokens);
        visitor.fact("algorithm", algorithm);
        visitor.fact("isSortEncoded", isSortEncoded);
        visitor.fact("periodUnit", periodUnit);
        visitor.fact("periodUnitPosition", periodUnitPosition);
        visitor.fact("sortAlgorithm", sortAlgorithm);
        visitor.fact("stride", stride);
    }

    /**
     * A column the fill fills from the previous value of another column, see {@link FillMode#PREV_COLUMN}, reads that
     * column too.
     */
    @Override
    public void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor) {
        super.visitOutputReads(outputIndex, visitor);
        final int target = targetColumnIds.indexOf(getOutput().getColumnId(outputIndex), 0, targetColumnIds.size());
        if (target >= 0 && modes.getQuick(target) == FillMode.PREV_COLUMN) {
            visitor.visitColumnId(sourceColumnIds.getQuick(target), -1);
        }
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        PlanReads.expressions(values, visitor);
        from = PlanReads.expression(from, visitor);
        to = PlanReads.expression(to, visitor);
        offset = PlanReads.expression(offset, visitor);
        timezone = PlanReads.expression(timezone, visitor);
        PlanReads.columnIds(sourceColumnIds, null, visitor);
        PlanReads.columnIds(targetColumnIds, null, visitor);
        timestampColumnId = PlanReads.columnId(timestampColumnId, -1, visitor);
    }

    /**
     * How the fill reads the buckets of its input: from the rows of a SAMPLE BY cursor without a fill, which keeps its
     * latest rows readable, in the order of an input that delivers its buckets in ascending order, or after sorting
     * them by timestamp.
     */
    public enum Algorithm {
        INPUT_ORDER, SAMPLE_BY_ROWS, SORTED
    }
}
