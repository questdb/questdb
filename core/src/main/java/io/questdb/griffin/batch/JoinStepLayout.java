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


package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.codegen.JoinKeyLayout;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.JoinStepRules.buildValueName;
import static io.questdb.griffin.batch.JoinStepRules.scanUnderFilter;
import static io.questdb.griffin.batch.JoinStepRules.stepFilter;
import static io.questdb.griffin.batch.PlanRules.uniqueName;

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
            final String name = input.getColumnName(i);
            metadata.add(TableColumnMetadata.copyOf(input, i, alias != null ? alias + "." + name : name));
        }
    }

    /**
     * The rows step {@code position} of {@code join} joins from rows of {@code master}, those of the steps before it, and
     * of {@code slave}, those of its own input.
     */
    static GenericRecordMetadata joined(JoinPlan join, int position, RecordMetadata master, RecordMetadata slave) {
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        addMaster(joined, join, position, master);
        addColumns(joined, slave, join.getOrderedInputs().getQuick(position).getBindingAlias());
        return joined;
    }

    /**
     * The expansion of UNNEST step {@code position} of {@code join} over rows of {@code master}. A standalone step
     * outputs its elements alone.
     */
    static Unnest unnest(JoinPlan join, int position, RecordMetadata master) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final UnnestSpec spec = step.getUnnest();
        final OutputSchema output = spec.getOutput();
        final GenericRecordMetadata joined = new GenericRecordMetadata();
        final GenericRecordMetadata elements = new GenericRecordMetadata();
        if (!spec.isStandalone()) {
            addMaster(joined, join, position, master);
        }
        final CharSequence alias = step.getBindingAlias();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final String name = SqlUtil.toColumnName(output.getColumnName(i));
            elements.add(new TableColumnMetadata(name, output.getColumnType(i)));
            joined.add(new TableColumnMetadata(uniqueName(joined, alias != null ? alias + "." + name : name), output.getColumnType(i)));
        }
        return new Unnest(step, join.getOrderedInputs().getQuick(position - 1).getOutput(), master, elements, joined);
    }

    private static void addMaster(GenericRecordMetadata joined, JoinPlan join, int position, RecordMetadata master) {
        addColumns(joined, master, position == 1 ? join.getOrderedInputs().getQuick(0).getBindingAlias() : null);
        joined.setTimestampIndex(LogicalPlans.isMasterTimestampKept(join, position) ? master.getTimestampIndex() : -1);
    }

    private static String operation(JoinKind kind, boolean isKeyed) {
        return switch (kind) {
            case ASOF -> "Asof Join";
            case LT -> "Lt Join";
            case SPLICE -> "Splice Join";
            case LEFT_OUTER -> isKeyed ? "Hash Left Join" : "Nested Loop Left Join";
            case RIGHT_OUTER -> isKeyed ? "Hash Right Join" : "Nested Loop Right Join";
            case FULL_OUTER -> isKeyed ? "Hash Full Join" : "Nested Loop Full Join";
            case OUTER_CROSS -> "Outer Cross Join";
            case OUTER_LEFT -> "Outer Left Join";
            case SEMI -> isKeyed ? "Hash Semi Join" : "Nested Loop Semi Join";
            case ANTI -> isKeyed ? "Hash Anti Join" : "Nested Loop Anti Join";
            default -> isKeyed ? "Hash Join" : "Cross Join";
        };
    }

    /**
     * The node of a hash step whose build the drivers of its input's scan feed, {@code drivers} of them.
     * {@code isCounting}: the build keeps the count of the rows of each key in their place.
     */
    ExplainNode explainBuild(JoinInput step, @Nullable KeySetBuild keySet, boolean isCounting, int drivers) {
        final ExplainNode node = new ExplainNode("Hash Build").workers(drivers).output(step.getInput().getOutput());
        final String note = keySet != null ? keySet.buildNote() : isCounting ? "counts matches per key" : null;
        return note != null ? node.note(note) : node;
    }

    /**
     * The node of the filter of the joined rows of {@code step}, with its sub-queries.
     */
    ExplainNode explainFilter(JoinInput step) throws SqlException {
        final BoundExpression filter = step.getJoinedRowFilter();
        return generator.subqueries.withSubqueries(new ExplainNode("Filter").predicate("filter", generator.printer.expressionText(filter))
                .output(step.getOutput()), filter);
    }

    /**
     * The node of a step that matches rows of {@code master} and {@code slave}, with its sub-queries: what it matches
     * them by. {@code algorithm} names the way it runs behind the name of the join, or is empty.
     */
    ExplainNode explainStep(JoinInput step, String algorithm, boolean isKeyed, @Nullable KeySetBuild keySet, RecordMetadata master, RecordMetadata slave)
            throws SqlException {
        final ExplainNode node = generator.subqueries.withJoinSubqueries(
                new ExplainNode(step.isMarkout() ? "Markout Horizon Join" : operation(step.getJoinType(), isKeyed) + algorithm).output(step.getOutput()), step);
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
            if (keySet != null && keySet.isFilterSummarized()) {
                node.note(keySet.filterNote(buildValueName(step, slave, keySet)));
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

    /**
     * The keys of step {@code position} of a join, which match rows of {@code master}, those of the steps before it, to
     * rows of {@code slave}, those of its own input.
     */
    JoinKeys keys(ObjList<JoinInput> steps, int position, RecordMetadata master, RecordMetadata slave) {
        final JoinInput step = steps.getQuick(position);
        // SYMBOL keys of one table compare by their ids, which a projection of the columns of a build keeps
        final ScanPlan left = position == 1 ? scanUnderFilter(steps.getQuick(0).getInput()) : null;
        final ScanPlan right = scanUnderFilter(LogicalPlans.unwrapColumnProjections(step.getInput()));
        final boolean isSelfJoin = left != null && right != null && left.getTableToken().equals(right.getTableToken());
        return keys(steps.getQuick(position - 1).getOutput(), step.getInput().getOutput(), step.getKeys(), master, slave, isSelfJoin, null);
    }

    /**
     * The keys that match rows of {@code master} to rows of {@code slave}, which {@code slaveMapping} projects to
     * {@code slaveOutput} unless null.
     */
    JoinKeys keys(OutputSchema masterOutput, OutputSchema slaveOutput, ObjList<JoinKey> keys, RecordMetadata master, RecordMetadata slave,
                  boolean isSelfJoin, @Nullable IntList slaveMapping) {
        return new JoinKeys(JoinKeyLayout.of(masterOutput, slaveOutput, keys, master, slave, isSelfJoin, slaveMapping), generator.configuration,
                generator.asm, master, slave);
    }

    /**
     * The expansion of an UNNEST step over rows of {@code master}: the metadata of the elements its expressions yield,
     * and of the rows the step outputs.
     */
    record Unnest(JoinInput step, OutputSchema masterOutput, RecordMetadata master, RecordMetadata elements, RecordMetadata joined) {

        UnnestDescriptor descriptor(int maxJsonValueSize) {
            final UnnestSpec spec = step.getUnnest();
            return new UnnestDescriptor(spec, masterOutput, master, elements, spec.isStandalone() ? 0 : master.getColumnCount(), maxJsonValueSize);
        }
    }
}
