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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.griffin.batch.agg.AggregateFilters;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What a WINDOW JOIN step reads. Its bounds are columns of the master, which a projection of the master adds. The
 * arguments of its aggregates are columns of the slave, which a projection of the slave adds, so that a slave row has them
 * once however many windows hold it. A step with a filter, or with an argument that reads the master, evaluates these for
 * each pair of a master row and a slave row of its window instead, see {@link PairLayout}.
 */
public final class WindowJoinLayout {
    // by call, the slave columns or, with pairs, the values of the pairs that its kernel reads
    private final ObjList<IntList> arguments;
    private final Reach after;
    private final Reach before;
    // by call, as its kernel computes it: a FILTER is part of the argument, or a condition of the pairs
    private final ObjList<FunctionExpression> calls;
    private final IntList denseColumns = new IntList();
    // whether the plan proves that no slave row passes the filter
    private final boolean isEmptied;
    private final boolean isIncludePrevailing;
    private final RecordMetadata joined;
    private final RecordMetadata master;
    private final int masterColumnCount;
    private final @Nullable PairLayout pairs;
    // the columns of the master side with the values of the row that prevails, one for each of the dense columns, or for each
    // slave column of the pairs, and the one with its time, or -1 when that row is among those of the slave
    private final IntList prevailingColumns = new IntList();
    private final int prevailingTime;
    private final OutputSchema scope;
    // by call with a SYMBOL result, the joined column that has its dictionary, or -2 - n for the n-th value of the pairs
    private final IntList symbolSources;

    /**
     * The layout of {@code step} over rows of {@code master} and {@code slave}, to which it adds what the step computes of
     * the rows of one side. {@code joined}: the columns of both without those. {@code prevailing}: the columns of the slave
     * that the rows of the master have behind their own, those of the row that prevails in the window, or null when that is
     * among the rows of the slave.
     */
    public WindowJoinLayout(WindowJoinStep step, InputProjection master, InputProjection slave, RecordMetadata joined, @Nullable IntList prevailing) throws SqlException {
        this.scope = step.getScope();
        this.joined = joined;
        this.isIncludePrevailing = step.isIncludePrevailing();
        this.masterColumnCount = step.getMasterScope().getColumnCount();
        this.isEmptied = step.getNullExtension() != WindowJoinStep.NullExtension.NONE;
        if (!isEmptied) {
            this.before = before(step, master);
            this.after = Reach.of(master, step.getHiExpression(), step.getHi(), step.getHiSign(), step.getHiTimeUnit(), step.getHiPosition(), "end");
        } else {
            this.before = this.after = Reach.NONE;
        }
        this.master = master.getMetadata();
        this.prevailingTime = prevailing != null ? prevailingColumn(prevailing, slave.getMetadata().getTimestampIndex()) : -1;
        final BoundExpression filter = isEmptied ? null : step.getResidualFilter();
        final ObjList<FunctionExpression> aggregates = step.getAggregates();
        final int callCount = aggregates.size();
        final boolean isDense = filter == null && isDense(aggregates, step.getSlave().getOutput(), prevailing != null);
        this.calls = new ObjList<>(callCount);
        for (int i = 0; i < callCount; i++) {
            final FunctionExpression call = aggregates.getQuick(i);
            final FunctionExpression base = BatchAggregateCompiler.withKernel(call);
            calls.add(isDense && base != call ? AggregateFilters.masked(call, base) : base);
        }
        this.pairs = isDense ? null : new PairLayout(scope, masterColumnCount, filter, aggregates, this.master, slave.getMetadata(), null);
        this.arguments = new ObjList<>(callCount);
        this.symbolSources = new IntList(callCount);
        for (int i = 0; i < callCount; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final IntList own = isDense ? denseColumns(call, slave, prevailing != null ? master : null) : pairs.getArguments(i);
            arguments.add(own);
            symbolSources.add(ColumnType.isSymbol(call.getDataType()) ? symbolSource(call, own) : -1);
        }
        for (int i = 0, n = prevailing != null && pairs != null ? pairs.getColumns().getSlaveColumns().size() : 0; i < n; i++) {
            prevailingColumns.add(prevailingColumn(prevailing, pairs.getColumns().getSlaveColumns().getQuick(i)));
        }
    }

    /**
     * How far the windows of {@code step} reach back from the rows of {@code master}, to which it adds a bound that they
     * have.
     */
    public static Reach before(WindowJoinStep step, InputProjection master) throws SqlException {
        return Reach.of(master, step.getLoExpression(), step.getLo(), step.getLoSign(), step.getLoTimeUnit(), step.getLoPosition(), "start");
    }

    /**
     * Whether the rows of the slave that prevail in the windows of {@code step} can be looked for ahead of the join, which
     * evaluates the filter for other pairs than the join.
     */
    public static boolean canPrevailAhead(WindowJoinStep step) {
        final BoundExpression filter = step.getResidualFilter();
        return filter == null || !filter.isVolatile() && SqlExecutionRequirements.isComputedAhead(filter);
    }

    /**
     * Whether {@code call} reads a SYMBOL that is no column.
     */
    private static boolean computesSymbol(FunctionExpression call) {
        final IntList types = BatchAggregateCompiler.argumentTypes(call, null);
        for (int i = 0, n = types.size(); i < n; i++) {
            if (ColumnType.isSymbol(types.getQuick(i)) && !(call.argumentAt(i) instanceof ColumnExpression column && !column.isCast())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether what the kernels of {@code calls} read is computed once for each row of the slave, whose columns are those of
     * {@code output}.
     */
    private static boolean isDense(ObjList<FunctionExpression> calls, OutputSchema output, boolean hasPrevailing) throws SqlException {
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final FunctionExpression base = BatchAggregateCompiler.withKernel(call);
            if (!LogicalPlans.readsOnly(call, output) || call.isVolatile() || !SqlExecutionRequirements.isComputedAhead(call)
                    || base != call && !AggregateFilters.canMask(call)
                    // the value of the row that prevails would have another dictionary, as the projections of both sides compute it
                    || hasPrevailing && computesSymbol(base)) {
                return false;
            }
        }
        return true;
    }

    public Reach getAfter() {
        return after;
    }

    IntList getArguments(int call) {
        return arguments.getQuick(call);
    }

    Reach getBefore() {
        return before;
    }

    /**
     * The place of the condition of call {@code call} among the values of the pairs, or -1 without one.
     */
    int getCondition(int call) {
        return pairs != null ? pairs.getCondition(call) : -1;
    }

    /**
     * The calls as their kernels compute them.
     */
    public ObjList<FunctionExpression> getCalls() {
        return calls;
    }

    /**
     * The slave columns that the kernels read, when the step evaluates nothing for pairs.
     */
    public IntList getDenseColumns() {
        return denseColumns;
    }

    /**
     * The columns of the master and of the slave, those of {@link #getScope()}.
     */
    RecordMetadata getJoined() {
        return joined;
    }

    /**
     * The rows of the master, with the bounds.
     */
    RecordMetadata getMaster() {
        return master;
    }

    /**
     * The columns of the master, which the step puts out.
     */
    public int getMasterColumnCount() {
        return masterColumnCount;
    }

    /**
     * The pairs that the step evaluates, or null.
     */
    public @Nullable PairLayout getPairs() {
        return pairs;
    }

    /**
     * The columns of {@link #getMaster()} with the values of the row that prevails, one for each of
     * {@link #getDenseColumns()} or for each column of the slave that the pairs have, or none when that row is among those of the slave.
     */
    IntList getPrevailingColumns() {
        return prevailingColumns;
    }

    /**
     * The column of {@link #getMaster()} with the time of the row that prevails, or -1 when that is among the rows of the
     * slave.
     */
    int getPrevailingTime() {
        return prevailingTime;
    }

    OutputSchema getScope() {
        return scope;
    }

    /**
     * The column, of the master and then of the slave, whose dictionary the SYMBOL result of {@code call} has, or
     * {@code -2 - n} for the n-th value of the pairs.
     */
    int getSymbolSource(int call) {
        return symbolSources.getQuick(call);
    }

    /**
     * Whether the plan proves that no slave row passes the filter, so that every window is empty.
     */
    public boolean isEmptied() {
        return isEmptied;
    }

    /**
     * Whether a window takes the latest row before it, too.
     */
    boolean isIncludePrevailing() {
        return isIncludePrevailing;
    }

    /**
     * By argument of {@code call}, the place of its values among {@link #getDenseColumns()}. {@code prevailing}: the rows
     * that prevail, or null when they are among those of the slave.
     */
    private IntList denseColumns(FunctionExpression call, InputProjection slave, @Nullable InputProjection prevailing) {
        final IntList types = BatchAggregateCompiler.argumentTypes(call, null);
        final IntList places = new IntList(types.size());
        for (int i = 0, n = types.size(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            final int type = AggregateArguments.valueType(types.getQuick(i), argument);
            final int column = slave.columnOf(argument, type, "value");
            int place = denseColumns.indexOf(column, 0, denseColumns.size());
            if (place < 0) {
                place = denseColumns.size();
                denseColumns.add(column);
                if (prevailing != null) {
                    prevailingColumns.add(prevailing.columnOf(argument, type, "value"));
                }
            }
            places.add(place);
        }
        return places;
    }

    /**
     * The column of {@link #getMaster()} with column {@code slaveColumn} of the row that prevails.
     */
    private int prevailingColumn(IntList prevailing, int slaveColumn) {
        final int place = prevailing.indexOf(slaveColumn, 0, prevailing.size());
        assert place >= 0;
        return masterColumnCount + place;
    }

    private int symbolSource(FunctionExpression call, IntList own) {
        if (call.getArgumentCount() > 0 && call.argumentAt(0) instanceof ColumnExpression column && !column.isCast()) {
            return scope.getColumnIndexById(column.getColumnId());
        }
        return pairs != null ? -2 - pairs.getFirstArgument() - own.getQuick(0) : masterColumnCount + denseColumns.getQuick(own.getQuick(0));
    }
}
