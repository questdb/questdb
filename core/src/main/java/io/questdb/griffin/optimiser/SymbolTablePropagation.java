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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * Keeps {@link OutputSchema#isSymbolTableStatic(int)} and {@link BoundExpression#STATIC_SYMBOL_TABLE}
 * aligned with each node's inputs after passes that can change whether a SYMBOL column carries a static
 * symbol table, such as decorrelation (CASE carriers, UNION branches) and full-fat temporal joins.
 */
final class SymbolTablePropagation {
    private SymbolTablePropagation() {
    }

    /**
     * Reconciles a full-fat temporal join step's output schema with the metadata the full-fat join
     * factory exposes: each slave SYMBOL join key takes its master partner's static symbol table when
     * the master partner is SYMBOL, and becomes dynamic when widened to STRING or VARCHAR.
     */
    static void applyFullFatTemporalKeys(OutputSchema masterOutput, JoinInput step) {
        final OutputSchema stepOutput = step.getOutput();
        final ObjList<JoinKey> keys = step.getKeys();
        for (int k = 0, m = keys.size(); k < m; k++) {
            final JoinKey key = keys.getQuick(k);
            final int slaveId = key.getSlaveColumnId();
            if (isEarlierSlaveKey(keys, k, slaveId)) {
                continue;
            }
            final int slaveOutIndex = stepOutput.getColumnIndexById(slaveId);
            if (slaveOutIndex >= 0 && ColumnType.isSymbol(stepOutput.getColumnType(slaveOutIndex))) {
                final int masterIndex = masterOutput.getColumnIndexById(key.getMasterColumnId());
                final boolean isStatic = masterIndex >= 0
                        && ColumnType.isSymbol(masterOutput.getColumnType(masterIndex))
                        && masterOutput.isSymbolTableStatic(masterIndex);
                stepOutput.setSymbolTableStatic(slaveOutIndex, isStatic);
            }
        }
    }

    /**
     * Synchronizes {@code step.getOutput()}'s static symbol table flags from the previous step's output
     * and {@code step.getSourceOutput()}.
     */
    static void syncJoinStepOutput(OutputSchema previousOutput, JoinInput step) {
        final OutputSchema stepOutput = step.getOutput();
        if (stepOutput.getColumnCount() == 0) {
            return;
        }
        final UnnestSpec unnest = step.getUnnest();
        final OutputSchema sourceOutput = step.getSourceOutput();
        final int prefixCount = (previousOutput == null || unnest != null && unnest.isStandalone())
                ? 0 : previousOutput.getColumnCount();
        for (int i = 0; i < prefixCount; i++) {
            stepOutput.setSymbolTableStatic(i, previousOutput.isSymbolTableStatic(i));
        }
        for (int i = 0, n = sourceOutput.getColumnCount(); i < n; i++) {
            stepOutput.setSymbolTableStatic(prefixCount + i, sourceOutput.isSymbolTableStatic(i));
        }
    }

    /**
     * Synchronizes {@code plan}'s output schema and function {@link BoundExpression#STATIC_SYMBOL_TABLE}
     * flags from its already-synchronized inputs.
     */
    static void syncNode(LogicalPlan plan, PlanNodePools planNodes) {
        switch (plan) {
            case ForwardingPlan forwarding -> {
                final OutputSchema input = forwarding.getChild().getOutput();
                final OutputSchema output = forwarding.getOutput();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    output.setSymbolTableStatic(i, input.isSymbolTableStatic(i));
                }
                forwarding.adjustDerivedOutput(output);
            }
            case ProjectPlan project -> {
                if (project.hasUpdateConversions()) {
                    return;
                }
                final OutputSchema input = project.getChild().getOutput();
                final OutputSchema output = project.getOutput();
                final ObjList<BoundExpression> expressions = project.getExpressions();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    if (ColumnType.isSymbol(output.getColumnType(i))) {
                        final BoundExpression expr = expressions.getQuick(i);
                        final boolean isStatic = expr instanceof ColumnExpression col
                                && isStaticColumn(input, col.getColumnId());
                        output.setSymbolTableStatic(i, isStatic);
                    }
                }
            }
            case GroupingPlan grouping -> {
                final OutputSchema input = grouping.getChild().getOutput();
                final OutputSchema output = grouping.getOutput();
                final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
                final int keyCount = keys.size();
                for (int i = 0; i < keyCount; i++) {
                    if (ColumnType.isSymbol(output.getColumnType(i))) {
                        final BoundExpression key = keys.getQuick(i);
                        final boolean isStatic = key instanceof ColumnExpression col
                                && isStaticColumn(input, col.getColumnId());
                        output.setSymbolTableStatic(i, isStatic);
                    }
                }
                final ObjList<FunctionExpression> values = grouping.getAggregates();
                for (int i = 0, n = values.size(); i < n; i++) {
                    FunctionExpression call = values.getQuick(i);
                    final boolean isStatic = isStaticSymbolCall(call, input);
                    if (call.isSymbolTableStatic() != isStatic) {
                        call = withStaticSymbolTable(call, isStatic, planNodes);
                        values.setQuick(i, call);
                    }
                    final boolean isOutputStatic = isStatic
                            && !(grouping instanceof SampleByPlan sampleBy && sampleBy.isNonNullSymbolFillValue(i));
                    output.setSymbolTableStatic(keyCount + i, isOutputStatic);
                }
            }
            case WindowPlan window -> {
                final OutputSchema input = window.getChild().getOutput();
                final OutputSchema output = window.getOutput();
                final ObjList<FunctionExpression> functions = window.getFunctions();
                final int inputColumns = output.getColumnCount() - functions.size();
                for (int i = 0; i < inputColumns; i++) {
                    if (ColumnType.isSymbol(output.getColumnType(i))) {
                        output.setSymbolTableStatic(i, isStaticColumn(input, output.getColumnId(i)));
                    }
                }
                for (int i = 0, n = functions.size(); i < n; i++) {
                    FunctionExpression call = functions.getQuick(i);
                    final boolean isStatic = isStaticSymbolCall(call, input);
                    if (call.isSymbolTableStatic() != isStatic) {
                        call = withStaticSymbolTable(call, isStatic, planNodes);
                        functions.setQuick(i, call);
                    }
                    output.setSymbolTableStatic(inputColumns + i, isStatic);
                }
            }
            case WindowJoinPlan windowJoin -> {
                final OutputSchema master = windowJoin.getMaster().getOutput();
                final OutputSchema output = windowJoin.getOutput();
                int outputIndex = master.getColumnCount();
                for (int i = 0; i < outputIndex; i++) {
                    output.setSymbolTableStatic(i, master.isSymbolTableStatic(i));
                }
                final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
                for (int s = 0, m = steps.size(); s < m; s++) {
                    final WindowJoinStep step = steps.getQuick(s);
                    final OutputSchema masterScope = step.getMasterScope();
                    for (int i = 0, n = masterScope.getColumnCount(); i < n; i++) {
                        masterScope.setSymbolTableStatic(i, output.isSymbolTableStatic(i));
                    }
                    final OutputSchema slave = step.getSlave().getOutput();
                    final OutputSchema scope = step.getScope();
                    if (scope.getColumnCount() > 0) {
                        for (int i = 0; i < outputIndex; i++) {
                            scope.setSymbolTableStatic(i, output.isSymbolTableStatic(i));
                        }
                        for (int i = 0, n = slave.getColumnCount(); i < n; i++) {
                            scope.setSymbolTableStatic(outputIndex + i, slave.isSymbolTableStatic(i));
                        }
                    }
                    final ObjList<FunctionExpression> aggregates = step.getAggregates();
                    for (int i = 0, n = aggregates.size(); i < n; i++) {
                        FunctionExpression call = aggregates.getQuick(i);
                        final boolean isStatic = isStaticWindowJoinCall(call, output, outputIndex, slave);
                        if (call.isSymbolTableStatic() != isStatic) {
                            call = withStaticSymbolTable(call, isStatic, planNodes);
                            aggregates.setQuick(i, call);
                        }
                        output.setSymbolTableStatic(outputIndex, isStatic);
                        outputIndex++;
                    }
                }
            }
            case HorizonJoinPlan horizon -> {
                final OutputSchema output = horizon.getOutput();
                final OutputSchema master = horizon.getMaster().getOutput();
                final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    if (!ColumnType.isSymbol(output.getColumnType(i))) {
                        continue;
                    }
                    final int colId = output.getColumnId(i);
                    final int masterIdx = master.getColumnIndexById(colId);
                    if (masterIdx >= 0) {
                        output.setSymbolTableStatic(i, master.isSymbolTableStatic(masterIdx));
                        continue;
                    }
                    boolean found = false;
                    for (int s = 0, m = slaves.size(); s < m; s++) {
                        final OutputSchema slaveOut = slaves.getQuick(s).getInput().getOutput();
                        final int slaveIdx = slaveOut.getColumnIndexById(colId);
                        if (slaveIdx >= 0) {
                            output.setSymbolTableStatic(i, slaveOut.isSymbolTableStatic(slaveIdx));
                            found = true;
                            break;
                        }
                    }
                    if (!found) {
                        output.setSymbolTableStatic(i, false);
                    }
                }
            }
            case GuardedReadPlan read -> {
                final OutputSchema filtered = read.getFiltered().getOutput();
                final OutputSchema open = read.getOpen().getOutput();
                for (int i = 0, n = open.getColumnCount(); i < n; i++) {
                    read.getOutput().setSymbolTableStatic(i, filtered.isSymbolTableStatic(i) && open.isSymbolTableStatic(i));
                }
            }
            case SetOperationPlan op -> {
                final OutputSchema left = op.getLeft().getOutput();
                final OutputSchema output = op.getOutput();
                final boolean isStaticAllowed = !op.getOperation().isUnion() && !op.isCastRequired();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    if (ColumnType.isSymbol(output.getColumnType(i))) {
                        output.setSymbolTableStatic(i, isStaticAllowed && left.isSymbolTableStatic(i));
                    }
                }
            }
            case DomainReadPlan read -> {
                final OutputSchema producer = read.getProducer().getOutput();
                final OutputSchema output = read.getOutput();
                final IntList targets = read.getTargetColumnIds();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    if (ColumnType.isSymbol(output.getColumnType(i))) {
                        output.setSymbolTableStatic(i, isStaticColumn(producer, targets.getQuick(i)));
                    }
                }
            }
            case SourceReadPlan read -> {
                final OutputSchema source = read.getSource().getInput().getOutput();
                final OutputSchema output = read.getOutput();
                final IntList targets = read.getTargetColumnIds();
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    if (ColumnType.isSymbol(output.getColumnType(i))) {
                        output.setSymbolTableStatic(i, isStaticColumn(source, targets.getQuick(i)));
                    }
                }
            }
            case JoinPlan join -> syncJoinFromInputs(join);
            default -> {
            }
        }
    }

    /**
     * Synchronizes the entire subtree bottom-up.
     */
    static void syncTree(LogicalPlan plan, PlanNodePools planNodes) {
        if (plan instanceof JoinPlan join) {
            final ObjList<JoinInput> ordered = join.getOrderedInputs();
            for (int i = 0, n = ordered.size(); i < n; i++) {
                final LogicalPlan input = ordered.getQuick(i).getInput();
                if (input != null) {
                    syncTree(input, planNodes);
                }
            }
            syncJoinFromInputs(join);
            return;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            syncTree(plan.inputAt(i), planNodes);
        }
        syncNode(plan, planNodes);
    }

    private static boolean isEarlierSlaveKey(ObjList<JoinKey> keys, int currentIndex, int slaveId) {
        for (int i = 0; i < currentIndex; i++) {
            if (keys.getQuick(i).getSlaveColumnId() == slaveId) {
                return true;
            }
        }
        return false;
    }

    private static boolean isStaticColumn(OutputSchema schema, int columnId) {
        final int index = schema.getColumnIndexById(columnId);
        return index >= 0 && schema.isSymbolTableStatic(index);
    }

    private static boolean isStaticSymbolCall(FunctionExpression call, OutputSchema input) {
        if (!ColumnType.isSymbol(call.getDataType()) || call.getArgumentCount() == 0) {
            return call.isSymbolTableStatic();
        }
        final BoundExpression arg = call.argumentAt(0);
        if (arg instanceof ColumnExpression col) {
            return isStaticColumn(input, col.getColumnId());
        }
        if (arg instanceof OuterColumnExpression outer) {
            return outer.isSymbolTableStatic();
        }
        return false;
    }

    private static boolean isStaticWindowJoinCall(
            FunctionExpression call,
            OutputSchema output,
            int masterCount,
            OutputSchema slave
    ) {
        if (!ColumnType.isSymbol(call.getDataType()) || call.getArgumentCount() == 0) {
            return call.isSymbolTableStatic();
        }
        final BoundExpression arg = call.argumentAt(0);
        if (arg instanceof ColumnExpression col) {
            final int colId = col.getColumnId();
            final int slaveIdx = slave.getColumnIndexById(colId);
            if (slaveIdx >= 0) {
                return slave.isSymbolTableStatic(slaveIdx);
            }
            final int masterIdx = output.getColumnIndexById(colId);
            return masterIdx >= 0 && masterIdx < masterCount && output.isSymbolTableStatic(masterIdx);
        }
        if (arg instanceof OuterColumnExpression outer) {
            return outer.isSymbolTableStatic();
        }
        return false;
    }

    private static void syncJoinFromInputs(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 0, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            syncJoinStepOutput(i == 0 ? null : ordered.getQuick(i - 1).getOutput(), step);
        }
        final OutputSchema output = join.getOutput();
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (!ColumnType.isSymbol(output.getColumnType(i))) {
                continue;
            }
            final int colId = output.getColumnId(i);
            for (int k = 0, m = inputs.size(); k < m; k++) {
                final OutputSchema src = inputs.getQuick(k).getSourceOutput();
                final int idx = src.getColumnIndexById(colId);
                if (idx >= 0) {
                    output.setSymbolTableStatic(i, src.isSymbolTableStatic(idx));
                    break;
                }
            }
        }
    }

    private static FunctionExpression withStaticSymbolTable(
            FunctionExpression call,
            boolean isStatic,
            PlanNodePools planNodes
    ) {
        final int flags = isStatic
                ? call.getFunctionFlags() | BoundExpression.STATIC_SYMBOL_TABLE
                : call.getFunctionFlags() & ~BoundExpression.STATIC_SYMBOL_TABLE;
        return planNodes.functions.next().ofWithFlags(call, flags);
    }
}
