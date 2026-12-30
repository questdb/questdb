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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.expr.PhysicalColumnSelection;
import io.questdb.griffin.batch.plan.BatchOperatorLowering;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.griffin.batch.scan.LateColumns;
import io.questdb.griffin.batch.scan.PhysicalLateRead;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BoolList;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * How the Rust engine computes a window: a projection ahead computes the keys and the arguments that are no columns of the
 * input, see {@link InputProjection}, then each step computes the calls that have a PARTITION BY in common and adds their
 * results to the rows, see {@link WindowStep}.
 * <p>
 * The projection computes each value once per row, whichever rows a call reads, so one that changes from evaluation to
 * evaluation has one value per row, in the order of the rows and in each of them in that of the query text. One that fails travels on as the error of its cell: the results of the calls that
 * take a single value fail where they take it, and the input of the others ends at its row.
 */
public final class WindowSteps {
    // the columns that a stage behind the steps may read, or null
    private final @Nullable LateColumns late;
    // by column of the window: its place among the late ones, or -1
    private final IntList latePlaces;
    private final RecordMetadata metadata;
    private final InputProjection projection;
    // when every call in the window has an empty frame, selects the output columns from the projection directly
    private final @Nullable IntList selection;
    private final ObjList<WindowStep> steps;

    private WindowSteps(InputProjection projection, ObjList<WindowStep> steps, RecordMetadata metadata, @Nullable LateColumns late,
                        IntList latePlaces, @Nullable IntList selection) {
        this.projection = projection;
        this.steps = steps;
        this.metadata = metadata;
        this.late = late;
        this.latePlaces = latePlaces;
        this.selection = selection;
    }

    /**
     * Whether drivers can take the rows of {@code plan} together: any thread may compute its keys and its arguments.
     */
    public static boolean isParallel(WindowPlan plan) {
        final OutputSchema input = plan.getChild().getOutput();
        final int timestampType = input.getTimestampIndex() < 0 ? ColumnType.UNDEFINED : input.getColumnType(input.getTimestampIndex());
        for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            if (WindowFrame.of(call, spec, timestampType).isEmpty()) {
                continue;
            }
            if (PlanRules.isSerial(call.getArguments()) || PlanRules.isSerial(spec.getPartitionBy())) {
                return false;
            }
        }
        return true;
    }

    /**
     * The window's metadata, whose columns {@code sources} lists, each an input column or {@code -1 - i} for the result of
     * call {@code i}: an input column's, or for the result of a call the call's type, a SYMBOL whose table is static where the plan records the call's
     * function returns the keys of a static table, see {@link FunctionExpression#isSymbolTableStatic}.
     */
    private static RecordMetadata layOut(WindowPlan plan, RecordMetadata base, IntList sources) {
        final OutputSchema input = plan.getChild().getOutput();
        final OutputSchema output = plan.getOutput();
        final ObjList<FunctionExpression> calls = plan.getFunctions();
        final GenericRecordMetadata laidOut = new GenericRecordMetadata();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int index = input.getColumnIndexById(output.getColumnId(i));
            if (index >= 0) {
                sources.add(index);
                final String name = PlanRules.uniqueName(laidOut, base.getColumnName(index));
                laidOut.add(Chars.equals(base.getColumnName(index), name) ? base.getColumnMetadata(index) : TableColumnMetadata.copyOf(base, index, name));
                continue;
            }
            final int functionIndex = plan.getFunctionColumnIds().indexOf(output.getColumnId(i), 0, calls.size());
            final FunctionExpression call = calls.getQuick(functionIndex);
            final int type = output.getColumnType(i);
            assert type == call.getDataType();
            sources.add(-functionIndex - 1);
            laidOut.add(new TableColumnMetadata(PlanRules.uniqueName(laidOut, output.getColumnName(i)), type, IndexType.NONE, 0,
                    ColumnType.isSymbol(type) && call.isSymbolTableStatic(), null));
        }
        final int timestampIndex = base.getTimestampIndex();
        laidOut.setTimestampIndex(timestampIndex < 0 ? -1 : output.getColumnIndexById(input.getColumnId(timestampIndex)));
        return laidOut;
    }

    /**
     * The steps of {@code plan} over rows of {@code base}. {@code isStreamed}: the rows come in the order of every window, so
     * that each step passes them on as they come. {@code canReadLate}: the rows are those of a
     * scan, see {@link DriverSegment#retainScanRows}. Steps that keep their rows leave out the columns that none of them
     * reads then, see {@link LateColumns}.
     */
    public static WindowSteps of(WindowPlan plan, RecordMetadata base, boolean isStreamed, boolean canReadLate,
                                 @Nullable IntHashSet usedOutputs) throws SqlException {
        for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            // the function of an extension names no family of the engine, see WindowLowering
            if (call.getOverload().getWindowLowering() == null && !call.isAggregate()) {
                throw SqlException.$(call.getPosition(), "the batch engine has no kernel for the window function ").put(call.getSignature());
            }
        }
        return new Layout(plan, base, isStreamed).build(canReadLate && !isStreamed, usedOutputs);
    }

    /**
     * Adds the stage that reads what the steps leave out, or selects the output columns directly when every call
     * had an empty frame, to {@code operators}, behind them.
     */
    public void addLateRead(ObjList<PhysicalOperator<?>> operators) {
        if (selection != null) {
            operators.add(new PhysicalColumnSelection(metadata, selection));
        } else if (late != null) {
            operators.add(new PhysicalLateRead(late, latePlaces));
        }
    }

    /**
     * What the steps read besides the columns of the rows.
     */
    public InputProjection getProjection() {
        return projection;
    }

    public WindowStep getStep(int index) {
        return steps.getQuick(index);
    }

    public int getStepCount() {
        return steps.size();
    }

    /**
     * The rows of the window.
     */
    public RecordMetadata getMetadata() {
        return metadata;
    }

    // whether a default other than NULL, the only one of a SYMBOL, takes the place of a value that no row has
    private static boolean hasDefault(FunctionExpression call) {
        return BatchWindowCompiler.hasDefault(call) && call.getArgumentCount() > 2 && !ColumnType.isNull(call.argumentAt(2).getDataType())
                && !ColumnType.isSymbol(call.getDataType());
    }

    /**
     * Assigns the values to columns and the calls to steps. A <i>slot</i> numbers a value that a step can read or put out,
     * whichever columns hold it: the columns of the rows of the projection, then the results of the calls, then the
     * locators of the rows, see {@link LateColumns}.
     */
    private static final class Layout {
        private final RecordMetadata base;
        private final ObjList<FunctionExpression> calls;
        private final OutputSchema input;
        private final boolean isStreamed;
        private final WindowPlan plan;
        private final InputProjection projection;
        // the slots of each step
        private final ObjList<WindowStep.Slots> steps = new ObjList<>();

        private Layout(WindowPlan plan, RecordMetadata base, boolean isStreamed) {
            this.plan = plan;
            this.base = base;
            this.isStreamed = isStreamed;
            this.calls = plan.getFunctions();
            this.input = plan.getChild().getOutput();
            this.projection = new InputProjection(input, base);
        }

        private static IntList identity(int count) {
            final IntList slots = new IntList(count);
            for (int i = 0; i < count; i++) {
                slots.add(i);
            }
            return slots;
        }

        private WindowSteps build(boolean canReadLate, @Nullable IntHashSet usedOutputs) {
            // in the order in which the query names the values
            final int timestampType = base.getTimestampIndex() < 0 ? ColumnType.UNDEFINED : base.getTimestampType();
            final ObjList<IntList> arguments = new ObjList<>(calls.size());
            final ObjList<IntList> keys = new ObjList<>(calls.size());
            final IntList emptySlots = new IntList(calls.size());
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                final WindowSpec spec = plan.getSpecs().getQuick(i);
                if (WindowFrame.of(call, spec, timestampType).isEmpty()) {
                    final ConstantExpression constant = call.getOverload().getWindowLowering() == WindowLowering.Family.COUNT
                            ? new ConstantExpression().ofLong(0, call.getPosition())
                            : new ConstantExpression().ofNullOfType(call.getDataType(), call.getPosition());
                    emptySlots.add(projection.add(constant, call.getDataType(), "empty"));
                    arguments.add(null);
                    keys.add(null);
                } else {
                    emptySlots.add(-1);
                    arguments.add(argumentsOf(call));
                    keys.add(isAnywhere(i) ? null : keysOf(BatchWindowCompiler.partitionInputs(call, spec)));
                }
            }
            // a call that no PARTITION BY changes goes with any other
            for (int i = 0, n = calls.size(); i < n; i++) {
                if (emptySlots.getQuick(i) < 0 && keys.getQuick(i) != null) {
                    addToStep(i, keys.getQuick(i), arguments.getQuick(i));
                }
            }
            for (int i = 0, n = calls.size(); i < n; i++) {
                if (emptySlots.getQuick(i) < 0 && keys.getQuick(i) == null) {
                    addToStep(i, null, arguments.getQuick(i));
                }
            }
            final RecordMetadata rows = projection.getMetadata();
            final int rowColumns = rows.getColumnCount();
            final IntList sources = new IntList(plan.getOutput().getColumnCount());
            final RecordMetadata output = layOut(plan, base, sources);
            final BoolList deadOutputs = new BoolList(sources.size() + 1);
            for (int i = 0, n = sources.size(); i < n; i++) {
                final int source = sources.getQuick(i);
                final boolean isDead = usedOutputs != null && source >= 0 && !usedOutputs.contains(i);
                deadOutputs.add(isDead);
                if (source >= 0) {
                    sources.setQuick(i, source);
                } else {
                    final int emptySlot = emptySlots.getQuick(-source - 1);
                    sources.setQuick(i, emptySlot >= 0 ? emptySlot : rowColumns - source - 1);
                }
            }
            final LateColumns late = canReadLate && steps.size() > 0 ? lateColumns(sources, deadOutputs) : null;
            final IntList latePlaces = new IntList(sources.size());
            RecordMetadata lastOutput = output;
            IntList stepSlots = identity(rowColumns);
            if (late != null) {
                for (int i = 0, n = sources.size(); i < n; i++) {
                    latePlaces.add(deadOutputs.get(i) ? -1 : late.placeOf(sources.getQuick(i)));
                }
                final int locator = rowColumns + calls.size();
                sources.add(locator);
                deadOutputs.add(false);
                stepSlots.add(locator);
                lastOutput = metadataOf(sources, rows);
            }
            final ObjList<WindowStep> built = new ObjList<>(steps.size());
            RecordMetadata stepInput = rows;
            for (int s = 0, n = steps.size(); s < n; s++) {
                final boolean isLast = s == n - 1;
                final IntList stepOutput = isLast ? sources : slotsAfter(s, stepSlots, sources, rowColumns, deadOutputs);
                final RecordMetadata stepMetadata = isLast ? lastOutput : metadataOf(stepOutput, rows);
                built.add(new WindowStep(plan, base, steps.getQuick(s), stepInput, stepSlots, stepMetadata, stepOutput,
                        rowColumns, isStreamed, BatchOperatorLowering.isStreamed(plan), s == 0, late, isLast ? deadOutputs : null));
                stepInput = stepMetadata;
                stepSlots = stepOutput;
            }
            return new WindowSteps(projection, built, output, late, latePlaces, built.size() == 0 ? sources : null);
        }

        // adds call index to a step with the keys, or to any when they are null; a stream knows the peers of one order alone
        private void addToStep(int index, @Nullable IntList keys, IntList arguments) {
            final WindowSpec spec = plan.getSpecs().getQuick(index);
            final IntList order = BatchWindowCompiler.orderColumns(spec, input);
            final int timestampType = base.getTimestampIndex() < 0 ? ColumnType.UNDEFINED : base.getTimestampType();
            final WindowFrame frame = WindowFrame.of(calls.getQuick(index), spec, timestampType);
            final IntList peers = isStreamed && BatchWindowCompiler.readsPeers(calls.getQuick(index), frame) ? order : null;
            WindowStep.Slots step = null;
            for (int s = 0, n = steps.size(); s < n && step == null; s++) {
                final WindowStep.Slots other = steps.getQuick(s);
                if ((keys == null || keys.equals(other.keys)) && (peers == null || other.peers == null || peers.equals(other.peers))) {
                    step = other;
                }
            }
            if (step == null) {
                step = new WindowStep.Slots(keys != null ? keys : new IntList());
                steps.add(step);
            }
            if (peers != null) {
                step.peers = peers;
            }
            step.add(index, arguments, order);
        }

        private IntList argumentsOf(FunctionExpression call) {
            final IntList slots = new IntList();
            for (int a = 0; a < BatchWindowCompiler.ARGUMENTS; a++) {
                final int type = BatchWindowCompiler.argumentType(call, a);
                if (type != ColumnType.UNDEFINED) {
                    final BoundExpression argument = call.argumentAt(BatchWindowCompiler.argumentPosition(call, a));
                    // a call reads every precision of a type
                    final boolean isSameTag = ColumnType.tagOf(argument.getDataType()) == ColumnType.tagOf(type);
                    slots.add(slotOf(argument, isSameTag ? argument.getDataType() : type, "argument"));
                }
            }
            if (hasDefault(call)) {
                slots.add(slotOf(call.argumentAt(2), call.getDataType(), "default"));
            }
            return slots;
        }

        // the slots of the keys, in one order for all PARTITION BYs of the same keys
        private IntList keysOf(ObjList<BoundExpression> partitionBy) {
            final IntList slots = new IntList(partitionBy.size());
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                final BoundExpression key = partitionBy.getQuick(i);
                if (ColumnType.isNull(key.getDataType()) || (key.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
                    continue;
                }
                final int slot = slotOf(key, key.getDataType(), "key");
                int at = 0;
                while (at < slots.size() && slots.getQuick(at) < slot) {
                    at++;
                }
                if (at == slots.size() || slots.getQuick(at) != slot) {
                    slots.insert(at, slot);
                }
            }
            return slots;
        }

        // whether the results of the call do not depend on the partitions
        private boolean isAnywhere(int index) {
            final WindowSpec spec = plan.getSpecs().getQuick(index);
            return BatchWindowCompiler.partitionInputs(calls.getQuick(index), spec).size() < spec.getPartitionBy().size();
        }

        // the columns of the base that only the window puts out, or null for none
        private @Nullable LateColumns lateColumns(IntList windowSlots, BoolList deadOutputs) {
            final IntHashSet read = new IntHashSet();
            for (int s = 0, n = steps.size(); s < n; s++) {
                steps.getQuick(s).addTo(read);
            }
            projection.addReadColumns(read);
            // the designated timestamp orders the rows of the scan
            read.add(base.getTimestampIndex());
            final IntHashSet liveWindowSlots = new IntHashSet();
            for (int i = 0, n = windowSlots.size(); i < n; i++) {
                if (!deadOutputs.get(i)) {
                    liveWindowSlots.add(windowSlots.getQuick(i));
                }
            }
            final IntHashSet early = new IntHashSet();
            final IntList columns = new IntList();
            for (int i = 0, n = base.getColumnCount(); i < n; i++) {
                if (read.contains(i)) {
                    early.add(i);
                } else if (liveWindowSlots.contains(i)) {
                    columns.add(i);
                }
            }
            return columns.size() > 0 ? new LateColumns(base, columns, early) : null;
        }

        private RecordMetadata metadataOf(IntList slots, RecordMetadata rows) {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            for (int i = 0, n = slots.size(); i < n; i++) {
                final int slot = slots.getQuick(i);
                if (slot < rows.getColumnCount()) {
                    metadata.add(rows.getColumnMetadata(slot));
                } else if (slot == rows.getColumnCount() + calls.size()) {
                    metadata.add(new TableColumnMetadata(PlanRules.uniqueName(metadata, "locator"), ColumnType.LONG, IndexType.NONE, 0, false, null));
                } else {
                    final FunctionExpression call = calls.getQuick(slot - rows.getColumnCount());
                    metadata.add(new TableColumnMetadata(PlanRules.uniqueName(metadata, "result"), call.getDataType(), IndexType.NONE, 0,
                            ColumnType.isSymbol(call.getDataType()) && call.isSymbolTableStatic(), null));
                }
            }
            return metadata;
        }

        // the column of the rows that has the values of expression as those of type
        private int slotOf(BoundExpression expression, int type, CharSequence name) {
            if (expression instanceof ColumnExpression column && !column.isCast() && column.getDataType() == type) {
                return input.getColumnIndexById(column.getColumnId());
            }
            return projection.addDistinct(expression, type, name);
        }

        // what the step puts out for the steps after it and for the window
        private IntList slotsAfter(int step, IntList stepSlots, IntList windowSlots, int rowColumns, BoolList deadOutputs) {
            final IntHashSet read = new IntHashSet();
            for (int i = 0, n = windowSlots.size(); i < n; i++) {
                if (!deadOutputs.get(i)) {
                    read.add(windowSlots.getQuick(i));
                }
            }
            for (int s = step + 1, n = steps.size(); s < n; s++) {
                steps.getQuick(s).addTo(read);
            }
            if (base.getTimestampIndex() >= 0) {
                read.add(base.getTimestampIndex());
            }
            final IntList slots = new IntList();
            for (int i = 0, n = stepSlots.size(); i < n; i++) {
                if (read.contains(stepSlots.getQuick(i))) {
                    slots.add(stepSlots.getQuick(i));
                }
            }
            final IntList stepCalls = steps.getQuick(step).calls;
            for (int i = 0, n = stepCalls.size(); i < n; i++) {
                slots.add(rowColumns + stepCalls.getQuick(i));
            }
            return slots;
        }
    }
}
