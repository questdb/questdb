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


package io.questdb.griffin.batch.plan;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.batch.join.JoinStepRules.KeySummary;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.join.JoinStepRules.stepFilter;
import static io.questdb.griffin.batch.plan.PlanRules.uniqueName;

/**
 * What the planners of a {@link BatchPlanGenerator} describe of the step of a join whichever way it runs, in the
 * drivers of a segment or on one driver: the columns of its joined rows, its keys, and its nodes in EXPLAIN.
 */
final class JoinStepLayout {
    private final BatchPlanGenerator generator;

    JoinStepLayout(BatchPlanGenerator generator) {
        this.generator = generator;
    }

    /**
     * Adds the columns of an input of a join step, named as legacy's join metadata names them.
     */
    static void addColumns(GenericRecordMetadata metadata, RecordMetadata input, @Nullable CharSequence alias) {
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            addColumn(metadata, input, i, alias);
        }
    }

    /**
     * Adds {@code columns} of an input of a join step.
     */
    static void addColumns(GenericRecordMetadata metadata, RecordMetadata input, IntList columns, @Nullable CharSequence alias) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            addColumn(metadata, input, columns.getQuick(i), alias);
        }
    }

    /**
     * The rows that step {@code position} of {@code join} puts out, those of its output: {@code masterColumns} of the rows
     * of {@code master}, those of the steps before it, and {@code slaveColumns} of the rows of {@code slave}, those of its
     * own input, see {@link #outputColumns}.
     */
    static GenericRecordMetadata joined(JoinPlan join, int position, RecordMetadata master, IntList masterColumns, RecordMetadata slave, IntList slaveColumns) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        assert steps.getQuick(position).getOutput().getColumnCount() == masterColumns.size() + slaveColumns.size();
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        addColumns(joined, master, masterColumns, position == 1 ? steps.getQuick(0).getBindingAlias() : null);
        addColumns(joined, slave, slaveColumns, steps.getQuick(position).getBindingAlias());
        joined.setTimestampIndex(LogicalPlans.isMasterTimestampKept(join, position)
                ? masterColumns.indexOf(master.getTimestampIndex(), 0, masterColumns.size()) : -1);
        return joined;
    }

    /**
     * The rows that relational step {@code position} of {@code join} puts out, those of its output, from rows of
     * {@code master} and of {@code slave}, which hold the outputs of the steps before it and of its input, and maybe more
     * columns behind them. Adds the place of each among the columns of {@code master} followed by those of {@code slave}
     * to {@code columns}.
     */
    static GenericRecordMetadata joined(JoinPlan join, int position, RecordMetadata master, RecordMetadata slave, IntList columns) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        final IntList masterColumns = outputColumns(steps.getQuick(position - 1).getOutput(), step.getOutput());
        final IntList slaveColumns = outputColumns(step.getInput().getOutput(), step.getOutput());
        columns.addAll(masterColumns);
        for (int i = 0, n = slaveColumns.size(); i < n; i++) {
            columns.add(master.getColumnCount() + slaveColumns.getQuick(i));
        }
        return joined(join, position, master, masterColumns, slave, slaveColumns);
    }

    /**
     * The columns of {@code input}, an input of a join, that {@code output}, that of the join, has.
     */
    static IntList outputColumns(OutputSchema input, OutputSchema output) {
        final IntList columns = new IntList();
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            if (output.getColumnIndexById(input.getColumnId(i)) >= 0) {
                columns.add(i);
            }
        }
        return columns;
    }

    /**
     * The rows that UNNEST step {@code position} of {@code join} puts out, those of its output, from rows of {@code master}:
     * their columns, which a standalone step has not, and then the elements.
     */
    static RecordMetadata unnested(JoinPlan join, int position, RecordMetadata master) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final UnnestSpec spec = step.getUnnest();
        final OutputSchema output = spec.getOutput();
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        if (!spec.isStandalone()) {
            addMaster(joined, join, position, master);
        }
        final CharSequence alias = step.getBindingAlias();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final String name = SqlUtil.toColumnName(output.getColumnName(i));
            joined.add(new TableColumnMetadata(uniqueName(joined, alias != null ? alias + "." + name : name), output.getColumnType(i)));
        }
        return joined;
    }

    private static void addColumn(GenericRecordMetadata metadata, RecordMetadata input, int column, @Nullable CharSequence alias) {
        final String name = input.getColumnName(column);
        // an input that joins several on its own has no alias, and may have names of the input before it
        metadata.add(TableColumnMetadata.copyOf(input, column, uniqueName(metadata, alias != null ? alias + "." + name : name)));
    }

    private static void addMaster(GenericRecordMetadata joined, JoinPlan join, int position, RecordMetadata master) {
        addColumns(joined, master, position == 1 ? join.getOrderedInputs().getQuick(0).getBindingAlias() : null);
        joined.setTimestampIndex(LogicalPlans.isMasterTimestampKept(join, position) ? master.getTimestampIndex() : -1);
    }

    /**
     * What decides the residual of {@code step} from {@code summary}, of a column of the rows of {@code slave}.
     */
    private static String summaryNote(JoinInput step, RecordMetadata slave, KeySummary summary) {
        final String column = slave.getColumnName(step.getInput().getOutput().getColumnIndexById(summary.value().getColumnId()));
        final CharSequence alias = step.getBindingAlias();
        final String name = alias != null ? alias + "." + column : column;
        return switch (summary.operator()) {
            case NOT_EQUAL -> "decides the filter from the minimum and the maximum of " + name + " per key";
            case LESS, LESS_OR_EQUAL -> "decides the filter from the minimum of " + name + " per key";
            default -> "decides the filter from the maximum of " + name + " per key";
        };
    }

    /**
     * The name of a step, whose Left and Right are the probing input and the built one, in the order of the plan's tree: a
     * Hash Right Join puts out every row it builds, and a Right Semi Join builds the rows it filters and probes with those
     * of its sub-query.
     */
    private static String operation(JoinInput step, boolean isKeyed, boolean isMasterBuilt) {
        return switch (step.getJoinType()) {
            case ASOF -> "Asof Join";
            case LT -> "Lt Join";
            case SPLICE -> "Splice Join";
            case LEFT_OUTER, RIGHT_OUTER ->
                    (isKeyed ? "Hash " : "Nested Loop ") + (isMasterBuilt == (step.getJoinType() == JoinKind.LEFT_OUTER) ? "Right Join" : "Left Join");
            case FULL_OUTER -> isKeyed ? "Hash Full Join" : "Nested Loop Full Join";
            case OUTER_CROSS -> "Outer Cross Join";
            case OUTER_LEFT -> "Outer Left Join";
            case SEMI -> (isKeyed ? "Hash " : "Nested Loop ") + (isMasterBuilt ? "Right Semi Join" : "Semi Join");
            case ANTI -> (isKeyed ? "Hash " : "Nested Loop ") + (isMasterBuilt ? "Right Anti Join" : "Anti Join");
            default -> isKeyed ? "Hash Join" : "Cross Join";
        };
    }

    /**
     * The node of the build of relational step {@code step} of a join, which {@code drivers} drivers collect from the rows
     * of {@code input}. {@code isCounting}: the step puts out nothing but the number of its rows.
     */
    ExplainNode explainBuild(JoinInput step, OutputSchema input, boolean isMasterBuilt, @Nullable KeySummary summary, boolean isCounting, int drivers) {
        final ExplainNode node = new ExplainNode(step.isKeyed() ? "Hash Build" : "Build").workers(drivers).output(input).keepRows();
        if (!step.isKeyed()) {
            return node;
        }
        if (summary != null) {
            return node.note("keeps a summary of its rows per key");
        }
        if (step.getJoinType().isFiltering() && !isMasterBuilt && stepFilter(step) == null) {
            return node.note("keeps the keys of its rows");
        }
        return isCounting ? node.note("counts matches per key") : node;
    }

    /**
     * The node of a step that matches rows of {@code master} and {@code slave}, with its sub-queries: what it matches
     * them by. {@code algorithm} names the way it runs behind the name of the join, or is empty. {@code isMasterBuilt}: a
     * relational step builds {@code master} and probes with {@code slave}.
     */
    ExplainNode explainStep(JoinInput step, String algorithm, boolean isKeyed, boolean isMasterBuilt, @Nullable KeySummary summary, RecordMetadata master, RecordMetadata slave)
            throws SqlException {
        final ExplainNode node = generator.subqueries.withJoinSubqueries(
                new ExplainNode(step.isMarkout() ? "Markout Horizon Join" : operation(step, isKeyed, isMasterBuilt) + algorithm).output(step.getOutput()), step);
        if (isKeyed) {
            node.predicate("condition", generator.printer.joinKeysText(step.getKeys()));
        }
        if (step.getToleranceInterval() != Numbers.LONG_NULL) {
            node.predicate("tolerance", generator.explainer.toleranceText(step.getToleranceInterval(), ColumnType.getHigherPrecisionTimestampType(
                    master.getColumnType(master.getTimestampIndex()), slave.getColumnType(slave.getTimestampIndex()))));
        }
        final BoundExpression filter = stepFilter(step);
        if (filter != null) {
            node.predicate("filter", generator.printer.expressionText(filter));
            if (summary != null) {
                node.note(summaryNote(step, slave, summary));
            }
        }
        return node;
    }

    /**
     * The node of an UNNEST step, with the sub-queries of its expressions.
     */
    ExplainNode explainUnnest(JoinInput step) throws SqlException {
        final UnnestSpec spec = step.getUnnest();
        final ExplainNode node = generator.subqueries.withSubqueries(new ExplainNode("Unnest")
                .detail("expressions", generator.printer.expressionsText(spec.getExpressions()))
                .detail("columns", generator.printer.outputNamesText(spec.getOutput())), spec);
        return (spec.hasOrdinality() ? node.detail("ordinality", "true") : node).output(step.getOutput());
    }
}
