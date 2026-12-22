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

import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.window.WindowContextImpl;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;

import java.util.Objects;

public final class WindowJoinStep implements PlanFactSource {
    public static final ObjectFactory<WindowJoinStep> FACTORY = WindowJoinStep::new;
    private final IntList aggregateColumnIds = new IntList();
    private final ObjList<FunctionExpression> aggregates = new ObjList<>();
    private final OutputSchema masterScope = new OutputSchema();
    private final OutputSchema scope = new OutputSchema();
    private Algorithm algorithm;
    private BoundExpression filter;
    private long hi;
    private BoundExpression hiExpression;
    private int hiPosition;
    private int hiSign;
    private char hiTimeUnit;
    private boolean isIncludePrevailing;
    private boolean isSymbolKeyPlanned;
    private boolean isTableSource;
    private boolean isVectorized;
    private long lo;
    private BoundExpression loExpression;
    private int loPosition;
    private int loSign;
    private char loTimeUnit;
    private CharSequence masterAlias;
    private int masterSymbolKeyColumnId = -1;
    private int position;
    private BoundExpression residualFilter;
    private LogicalPlan slave;
    private CharSequence slaveAlias;
    private int slaveSymbolKeyColumnId = -1;

    void ownNames() {
        masterScope.ownNames();
        scope.ownNames();
        masterAlias = Chars.toString(masterAlias);
        slaveAlias = Chars.toString(slaveAlias);
    }

    @Override
    public void clear() {
        aggregateColumnIds.clear();
        aggregates.clear();
        masterScope.clearAndTrim();
        scope.clearAndTrim();
        algorithm = null;
        filter = null;
        hi = 0;
        hiExpression = null;
        hiPosition = 0;
        hiSign = 0;
        hiTimeUnit = 0;
        isIncludePrevailing = false;
        isSymbolKeyPlanned = false;
        isTableSource = false;
        isVectorized = false;
        lo = 0;
        loExpression = null;
        loPosition = 0;
        loSign = 0;
        loTimeUnit = 0;
        masterAlias = null;
        masterSymbolKeyColumnId = -1;
        position = 0;
        residualFilter = null;
        slave = null;
        slaveAlias = null;
        slaveSymbolKeyColumnId = -1;
    }

    public IntList getAggregateColumnIds() {
        return aggregateColumnIds;
    }

    public ObjList<FunctionExpression> getAggregates() {
        return aggregates;
    }

    /**
     * The window join execution operator planning records for the step; null for a step that null-extends its master
     * instead of joining, see {@link #getNullExtension}.
     */
    public Algorithm getAlgorithm() {
        return algorithm;
    }

    public BoundExpression getFilter() {
        return filter;
    }

    public long getHi() {
        return hi;
    }

    public BoundExpression getHiExpression() {
        return hiExpression;
    }

    public int getHiPosition() {
        return hiPosition;
    }

    public int getHiSign() {
        return hiSign;
    }

    public char getHiTimeUnit() {
        return hiTimeUnit;
    }

    /**
     * The upper offset of the window in units of {@code timestampType}, which widens each master interval a slave
     * scan reads.
     */
    public long getIntervalHi(int timestampType) throws SqlException {
        return hiTimeUnit == 0 ? hi : WindowContextImpl.toTimestampUnits(timestampType, hi, hiTimeUnit, hiPosition, "end");
    }

    /**
     * The lower offset of the window in units of {@code timestampType}, {@link Numbers#LONG_NULL} when the window
     * reaches back to the prevailing row.
     */
    public long getIntervalLo(int timestampType) throws SqlException {
        if (isIncludePrevailing) {
            return Numbers.LONG_NULL;
        }
        return loTimeUnit == 0 ? lo : WindowContextImpl.toTimestampUnits(timestampType, lo, loTimeUnit, loPosition, "start");
    }

    public long getLo() {
        return lo;
    }

    public BoundExpression getLoExpression() {
        return loExpression;
    }

    public int getLoPosition() {
        return loPosition;
    }

    public int getLoSign() {
        return loSign;
    }

    public char getLoTimeUnit() {
        return loTimeUnit;
    }

    public CharSequence getMasterAlias() {
        return masterAlias;
    }

    public OutputSchema getMasterScope() {
        return masterScope;
    }

    /**
     * The master column of the symbol key the step matches slave rows by, which operator planning records: a SYMBOL
     * column with a static symbol table that a conjunct of the filter equates with a slave SYMBOL column with one,
     * {@link #getSlaveSymbolKeyColumnId}; -1 when the step matches slave rows by its filter alone, as one with dynamic
     * window bounds does outside the batch engine. Read only once operator planning recorded it.
     */
    public int getMasterSymbolKeyColumnId() {
        PlanFacts.checkDecided(isSymbolKeyPlanned, "WindowJoinStep.masterSymbolKeyColumnId");
        return masterSymbolKeyColumnId;
    }

    /**
     * How the step null-extends its master instead of joining, see {@link NullExtension#of}.
     */
    public NullExtension getNullExtension() {
        return NullExtension.of(filter, aggregates);
    }

    public int getPosition() {
        return position;
    }

    /**
     * The filter the step evaluates on each pair of a master row and a slave row in its window, which operator planning
     * records: the filter without the conjunct of the symbol key, see {@link #getMasterSymbolKeyColumnId}, which the
     * step matches by symbol key instead, null when no other conjunct remains; the whole filter when the step has no
     * symbol key. Read only once operator planning recorded it.
     */
    public BoundExpression getResidualFilter() {
        PlanFacts.checkDecided(isSymbolKeyPlanned, "WindowJoinStep.residualFilter");
        return residualFilter;
    }

    public OutputSchema getScope() {
        return scope;
    }

    public LogicalPlan getSlave() {
        return slave;
    }

    public CharSequence getSlaveAlias() {
        return slaveAlias;
    }

    /**
     * The slave column of the symbol key the step matches slave rows by, see {@link #getMasterSymbolKeyColumnId}; -1
     * when it has none.
     */
    public int getSlaveSymbolKeyColumnId() {
        PlanFacts.checkDecided(isSymbolKeyPlanned, "WindowJoinStep.slaveSymbolKeyColumnId");
        return slaveSymbolKeyColumnId;
    }

    public boolean isDynamic() {
        return loExpression != null || hiExpression != null;
    }

    public boolean isIncludePrevailing() {
        return isIncludePrevailing;
    }

    /**
     * True once operator planning recorded the symbol key of the step, see {@link #getMasterSymbolKeyColumnId}.
     */
    public boolean isSymbolKeyPlanned() {
        return isSymbolKeyPlanned;
    }

    public boolean isTableSource() {
        return isTableSource;
    }

    /**
     * Whether the step computes its aggregates in batches over contiguous slave column buffers, which operator
     * planning records with the algorithm: no residual filter remains, the step computes at least one aggregate, and
     * every aggregate supports batch computation and reads only slave columns.
     */
    public boolean isVectorized() {
        PlanFacts.checkDecided(algorithm != null, "WindowJoinStep.isVectorized");
        return isVectorized;
    }

    public WindowJoinStep of(LogicalPlan slave, CharSequence masterAlias, CharSequence slaveAlias, boolean isIncludePrevailing, int position) {
        this.slave = Objects.requireNonNull(slave);
        this.masterAlias = masterAlias;
        this.slaveAlias = slaveAlias;
        this.isIncludePrevailing = isIncludePrevailing;
        this.position = position;
        return this;
    }

    public void setAlgorithm(Algorithm algorithm) {
        setAlgorithm(algorithm, false);
    }

    public void setAlgorithm(Algorithm algorithm, boolean isVectorized) {
        assert algorithm != null || !isVectorized;
        this.algorithm = algorithm;
        this.isVectorized = isVectorized;
    }

    public void setFilter(BoundExpression filter) {
        this.filter = filter;
    }

    public void setHi(long hi, BoundExpression expression, int sign, char timeUnit, int position) {
        this.hi = hi;
        this.hiExpression = expression;
        this.hiSign = sign;
        this.hiTimeUnit = timeUnit;
        this.hiPosition = position;
    }

    public void setLo(long lo, BoundExpression expression, int sign, char timeUnit, int position) {
        this.lo = lo;
        this.loExpression = expression;
        this.loSign = sign;
        this.loTimeUnit = timeUnit;
        this.loPosition = position;
    }

    /**
     * Records the symbol key the step matches slave rows by, -1 for both columns when it has none, and the filter it
     * evaluates besides, see {@link #getResidualFilter}.
     */
    public void setSymbolKey(int masterColumnId, int slaveColumnId, BoundExpression residualFilter) {
        this.masterSymbolKeyColumnId = masterColumnId;
        this.slaveSymbolKeyColumnId = slaveColumnId;
        this.residualFilter = residualFilter;
        isSymbolKeyPlanned = true;
    }

    public void setTableSource(boolean isTableSource) {
        this.isTableSource = isTableSource;
    }

    void setSlave(LogicalPlan slave) {
        this.slave = Objects.requireNonNull(slave);
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        visitor.columnIds("aggregateColumnIds", aggregateColumnIds);
        visitor.output("masterScope", masterScope);
        visitor.output("scope", scope);
        visitor.fact("algorithm", algorithm);
        visitor.fact("hi", hi);
        visitor.fact("hiPosition", hiPosition);
        visitor.fact("hiSign", hiSign);
        visitor.fact("hiTimeUnit", hiTimeUnit);
        visitor.fact("isIncludePrevailing", isIncludePrevailing);
        visitor.fact("isSymbolKeyPlanned", isSymbolKeyPlanned);
        visitor.fact("isTableSource", isTableSource);
        visitor.fact("isVectorized", isVectorized);
        visitor.fact("lo", lo);
        visitor.fact("loPosition", loPosition);
        visitor.fact("loSign", loSign);
        visitor.fact("loTimeUnit", loTimeUnit);
        visitor.fact("masterAlias", masterAlias);
        visitor.columnId("masterSymbolKeyColumnId", masterSymbolKeyColumnId);
        visitor.fact("position", position);
        visitor.fact("slaveAlias", slaveAlias);
        visitor.columnId("slaveSymbolKeyColumnId", slaveSymbolKeyColumnId);
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        PlanReads.functions(aggregates, visitor);
        filter = PlanReads.expression(filter, visitor);
        loExpression = PlanReads.expression(loExpression, visitor);
        hiExpression = PlanReads.expression(hiExpression, visitor);
        residualFilter = PlanReads.expression(residualFilter, visitor);
        masterSymbolKeyColumnId = PlanReads.columnId(masterSymbolKeyColumnId, position, visitor);
        slaveSymbolKeyColumnId = PlanReads.columnId(slaveSymbolKeyColumnId, position, visitor);
    }

    /**
     * How the generator joins the step: on one thread, or in parallel over the page frames of its master or over the
     * frames under a filter it steals from the master.
     */
    public enum Algorithm {
        PARALLEL, PARALLEL_STOLEN_FILTER, SERIAL;

        public boolean isFilterStolen() {
            return this == PARALLEL_STOLEN_FILTER;
        }

        public boolean isParallel() {
            return this == PARALLEL || this == PARALLEL_STOLEN_FILTER;
        }
    }

    /**
     * How a step null-extends its master instead of joining.
     */
    public enum NullExtension {
        /**
         * The step joins: its filter is not constant false.
         */
        NONE,
        /**
         * The filter is constant false and every aggregate reads NULL over no rows: the step pads its aggregate columns
         * with NULL and passes the master's page and time frames through.
         */
        NULL_PADDING,
        /**
         * The filter is constant false and an aggregate reads another value over no rows, see
         * {@link FunctionExpression#getEmptyGroupValue()}: the step pads each column with the value its aggregate
         * reads over an empty window and passes the master's time frames through, but no page frames, which carry no
         * such value.
         */
        EMPTY_VALUES;

        /**
         * How a step with the bound {@code filter} and {@code aggregates} null-extends its master.
         */
        public static NullExtension of(BoundExpression filter, ObjList<FunctionExpression> aggregates) {
            if (LogicalPlans.constantTruth(filter) != 0) {
                return NONE;
            }
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                if (aggregates.getQuick(i).getEmptyGroupValue() != FunctionFactory.EmptyGroupValue.NULL) {
                    return EMPTY_VALUES;
                }
            }
            return NULL_PADDING;
        }
    }
}
