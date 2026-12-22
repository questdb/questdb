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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * One operation of a batch plan as EXPLAIN shows it: the row of the operation table and the details listed under
 * its id. The generator describes each operation once, when it builds it.
 */
public final class ExplainNode implements Plannable {
    private final ObjList<ExplainNode> children = new ObjList<>();
    private final ObjList<String> detailNames = new ObjList<>();
    private final ObjList<String> detailValues = new ObjList<>();
    private final ObjList<ExplainNode> subqueries = new ObjList<>();
    private final String operation;
    // the scan whose index read EXPLAIN samples, in the execution that samples it
    private @Nullable Handle<TableScan> adaptiveIndex;
    private boolean hasPredicate;
    private String note;
    private String output;
    // the plan of the sub-query whose tree the node holds, whose execution, which the execution that samples the node
    // records under this handle, the adaptive indexes of the node's tree sample; null for a node of the sampling plan
    private @Nullable Handle<BatchExecution> sampledExecution;
    private String table;
    private int workers = 1;

    public ExplainNode(String operation) {
        this.operation = operation;
    }

    /**
     * The node without its inputs: the operation, its facts and the sub-queries it reads.
     */
    ExplainNode copyLabel() {
        final ExplainNode copy = new ExplainNode(operation);
        copy.table = table;
        copy.note = note;
        copy.output = output;
        copy.workers = workers;
        copy.hasPredicate = hasPredicate;
        copy.adaptiveIndex = adaptiveIndex;
        copy.sampledExecution = sampledExecution;
        copy.detailNames.addAll(detailNames);
        copy.detailValues.addAll(detailValues);
        copy.subqueries.addAll(subqueries);
        return copy;
    }

    /**
     * Shows how the operation runs, as {@code choice} decided it: its workers, and the choice's note, if any.
     */
    ExplainNode choice(StageChoice choice) {
        workers = choice.workers();
        if (choice.note() != null) {
            note(choice.note());
        }
        return this;
    }

    /** Whether rendering the visible tree requires an execution to sample an index. */
    boolean hasAdaptiveIndex() {
        if (adaptiveIndex != null) {
            return true;
        }
        for (int i = 0, n = getChildCount(); i < n; i++) {
            if (getChild(i).hasAdaptiveIndex()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Makes the adaptive indexes of the node's tree sample the scans of the execution of the sub-query whose tree the
     * node holds, which each execution of the parent records under {@code execution}.
     */
    ExplainNode sampledBy(Handle<BatchExecution> execution) {
        sampledExecution = execution;
        return this;
    }

    /**
     * Samples the index read of the scan that {@code scan} names, in the execution that samples the node.
     */
    void setAdaptiveIndex(Handle<TableScan> scan) {
        adaptiveIndex = scan;
    }

    /**
     * The tree with the adaptive indexes sampled, against the scans of {@code execution}, unless a node of a
     * sub-query's tree names another; null for the tree of a sub-query that samples no index, or that the sampling
     * execution reads no copy of, whose nodes sample nothing.
     */
    ExplainNode sampleIndexes(SqlExecutionContext context, @Nullable ExplainSampling execution) throws SqlException {
        final ExplainSampling sampling = sampledExecution == null ? execution : execution != null ? execution.getSampledSubquery(sampledExecution) : null;
        final String reason = adaptiveIndex != null && sampling != null ? sampling.getAdaptiveScan(adaptiveIndex).sampleIndex(context) : null;
        final ExplainNode result = new ExplainNode(reason == null ? operation : "Frame Scan");
        result.table = table;
        result.note = note;
        result.output = output;
        result.workers = workers;
        result.hasPredicate = hasPredicate;
        for (int i = 0, n = getDetailCount(); i < n; i++) {
            String name = detailNames.getQuick(i);
            if (reason != null && "keys".equals(name)) {
                name = detailNames.indexOf("filter") >= 0 ? "key filter" : "filter";
            }
            result.detail(name, detailValues.getQuick(i));
        }
        if (reason != null) {
            result.detail("selectivity", reason);
        }
        for (int i = 0, n = children.size(); i < n; i++) {
            result.child(children.getQuick(i).sampleIndexes(context, sampling));
        }
        for (int i = 0, n = subqueries.size(); i < n; i++) {
            result.subquery(subqueries.getQuick(i).sampleIndexes(context, sampling));
        }
        return result;
    }

    public ExplainNode child(ExplainNode child) {
        children.add(child);
        return this;
    }

    public ExplainNode detail(String name, CharSequence value) {
        detailNames.add(name);
        detailValues.add(Chars.toString(value));
        return this;
    }

    /**
     * The inputs of the operation, then the sub-queries its expressions read.
     */
    public ExplainNode getChild(int index) {
        return index < children.size() ? children.getQuick(index) : subqueries.getQuick(index - children.size());
    }

    public int getChildCount() {
        return children.size() + subqueries.size();
    }

    public int getDetailCount() {
        return detailNames.size();
    }

    public String getDetailName(int index) {
        return detailNames.getQuick(index);
    }

    public String getDetailValue(int index) {
        return detailValues.getQuick(index);
    }

    /**
     * A fact about the operation that the plan's notes state under its id, or null.
     */
    public @Nullable String getNote() {
        return note;
    }

    public String getOperation() {
        return operation;
    }

    public @Nullable String getOutput() {
        return output;
    }

    public @Nullable String getTable() {
        return table;
    }

    public int getWorkers() {
        return workers;
    }

    public boolean hasPredicate() {
        return hasPredicate;
    }

    /**
     * States {@code note}, the one fact the plan notes of the operation: the decision that notes it makes it once.
     */
    public ExplainNode note(String note) {
        assert this.note == null : "operation " + operation + " already has the note: " + this.note;
        this.note = note;
        return this;
    }

    public ExplainNode output(OutputSchema schema) {
        final StringSink sink = new StringSink();
        sink.put('[');
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            sink.put(schema.getColumnName(i)).put(' ').put(ColumnType.nameOf(schema.getColumnType(i)));
        }
        output = sink.put(']').toString();
        return this;
    }

    public ExplainNode output(RecordMetadata metadata) {
        final StringSink sink = new StringSink();
        sink.put('[');
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            sink.put(metadata.getColumnName(i)).put(' ').put(ColumnType.nameOf(metadata.getColumnType(i)));
        }
        output = sink.put(']').toString();
        return this;
    }

    /**
     * The operation tests rows against a predicate, which its details state.
     */
    public ExplainNode predicate(String name, CharSequence value) {
        hasPredicate = true;
        return detail(name, value);
    }

    public ExplainNode subquery(ExplainNode subquery) {
        subqueries.add(subquery);
        return this;
    }

    public ExplainNode table(CharSequence table) {
        this.table = Chars.toString(table);
        return this;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type(operation);
        if (table != null) {
            sink.meta("table").val(table);
        }
        sink.meta("workers").val(workers);
        for (int i = 0, n = detailNames.size(); i < n; i++) {
            sink.attr(detailNames.getQuick(i)).val(detailValues.getQuick(i));
        }
        for (int i = 0, n = getChildCount(); i < n; i++) {
            sink.child(getChild(i));
        }
    }

    public ExplainNode workers(int workers) {
        this.workers = workers;
        return this;
    }
}
