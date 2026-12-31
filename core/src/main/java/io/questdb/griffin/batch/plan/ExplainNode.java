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

import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.ExplainSampling;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BoolList;
import io.questdb.std.Chars;
import io.questdb.std.FiberLocal;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * One operation of a batch plan as EXPLAIN shows it: the row of the operation table and the details listed under
 * its id. The generator describes each operation once, when it builds it.
 */
public final class ExplainNode implements Plannable {
    private static final FiberLocal<StringSink> OUTPUT_SINK = new FiberLocal<>(StringSink::new);
    private final ObjList<ExplainNode> children = new ObjList<>(0);
    private final BoolList detailIsPredicate = new BoolList();
    private final ObjList<String> detailNames = new ObjList<>(0);
    private final ObjList<String> detailValues = new ObjList<>(0);
    private final ObjList<ExplainNode> subqueries = new ObjList<>(0);
    private final String operation;
    // the scan whose index read EXPLAIN samples, in the execution that samples it
    private @Nullable Handle<TableScan> adaptiveIndex;
    // the bytes read by a scan in an analysed run, or -1
    private long bytesRead = -1;
    // total CPU time summed across all threads/steps of an analysed run, on the root node, or -1
    private long cpuNanos = -1;
    // the rows dropped by Parquet dictionary filters in an analysed run
    private long dictionaryDroppedRows;
    // the physical node whose objects put out the rows of the operation, see PhysicalNode#showAs
    private @Nullable PhysicalNode<?> emitter;
    // execution metrics snapshot populated by PlanAnalysis#writeTo on the root node, or null
    private long @Nullable [] executionMetrics;
    private boolean hasPredicate;
    // the operation puts out one row for each row of its inputs
    private boolean isRowPreserving;
    // other threads run the operation than the one above it, see #startSegment
    private boolean isSegmentTop;
    // the time the threads of a run worked for the operation, or -1, see PlanAnalysis
    private long nanos = -1;
    private String note;
    private String output;
    // peak native memory observed during an analysed run, on the root node, or -1
    private long peakMemoryBytes = -1;
    // the runtime read mode of a scan in an analysed run ("mmap", "io", or "direct_io"), or null
    private @Nullable String readMode;
    // the rows the operation put out in a run, or -1, see PlanAnalysis
    private long rows = -1;
    // the plan of the sub-query whose tree the node holds, whose execution, which the execution that samples the node
    // records under this handle, the adaptive indexes of the node's tree sample; null for a node of the sampling plan
    private @Nullable Handle<BatchExecution> sampledExecution;
    // partitions pruned by timestamp intervals in an analysed run
    private long skippedPartitions;
    // Parquet row groups skipped by pushdown or interval pruning in an analysed run
    private long skippedRowGroups;
    // storage format(s) read by a scan in an analysed run ("native", "parquet", or "native, parquet"), or null
    private @Nullable String storageFormat;
    private String table;
    // the wall time a run of the plan whose top operation this is took, or -1 for a plan that EXPLAIN did not run
    private long totalNanos = -1;
    private int drivers = 1;

    public ExplainNode(String operation) {
        this.operation = operation;
    }

    /**
     * The node without its inputs: the operation, its facts and the sub-queries it reads.
     */
    public ExplainNode copyLabel() {
        final ExplainNode copy = new ExplainNode(operation);
        copy.table = table;
        copy.note = note;
        copy.output = output;
        copy.drivers = drivers;
        copy.hasPredicate = hasPredicate;
        copy.isRowPreserving = isRowPreserving;
        copy.isSegmentTop = isSegmentTop;
        copy.adaptiveIndex = adaptiveIndex;
        copy.sampledExecution = sampledExecution;
        copy.detailIsPredicate.addAll(detailIsPredicate);
        copy.detailNames.addAll(detailNames);
        copy.detailValues.addAll(detailValues);
        copy.subqueries.addAll(subqueries);
        return copy;
    }

    /**
     * Shows how the operation runs, as {@code choice} decided it: its workers, and the choice's note, if any.
     */
    public ExplainNode choice(StageChoice choice) {
        drivers = choice.workers();
        if (choice.note() != null) {
            appendNote(choice.note());
        }
        return this;
    }

    /**
     * Whether rendering the visible tree requires an execution to sample an index.
     */
    public boolean hasAdaptiveIndex() {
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

    long getBytesRead() {
        return bytesRead;
    }

    long getCpuNanos() {
        return cpuNanos;
    }

    long getDictionaryDroppedRows() {
        return dictionaryDroppedRows;
    }

    public @Nullable PhysicalNode<?> getEmitter() {
        return emitter;
    }

    long @Nullable [] getExecutionMetrics() {
        return executionMetrics;
    }

    long getNanos() {
        return nanos;
    }

    long getPeakMemoryBytes() {
        return peakMemoryBytes;
    }

    @Nullable String getReadMode() {
        return readMode;
    }

    public long getRows() {
        return rows;
    }

    long getSkippedPartitions() {
        return skippedPartitions;
    }

    long getSkippedRowGroups() {
        return skippedRowGroups;
    }

    @Nullable String getStorageFormat() {
        return storageFormat;
    }

    long getTotalNanos() {
        return totalNanos;
    }

    boolean hasScanStats() {
        return readMode != null || bytesRead >= 0 || skippedPartitions > 0 || skippedRowGroups > 0 || dictionaryDroppedRows > 0;
    }

    public boolean isRowPreserving() {
        return isRowPreserving;
    }

    /**
     * The operation puts out one row for each row of its inputs, so that a run that counts either knows both.
     */
    public ExplainNode keepRows() {
        isRowPreserving = true;
        return this;
    }

    public void setCpuNanos(long nanos) {
        cpuNanos = nanos;
    }

    public void setExecutionMetrics(long @Nullable [] metrics) {
        executionMetrics = metrics;
    }

    void setEmitter(PhysicalNode<?> emitter) {
        this.emitter = emitter;
    }

    /**
     * Sets what a run of the plan measured of the operation: the {@code rows} it put out and the time {@code nanos} its
     * threads worked for it, each -1 where the run cannot tell it.
     */
    public void setNumbers(long rows, long nanos) {
        this.rows = rows;
        this.nanos = nanos;
    }

    public void setPeakMemoryBytes(long bytes) {
        peakMemoryBytes = bytes;
    }

    public void setScanStats(
            @Nullable String readMode,
            @Nullable String storageFormat,
            long bytesRead,
            long skippedPartitions,
            long skippedRowGroups,
            long dictionaryDroppedRows
    ) {
        this.readMode = readMode;
        this.storageFormat = storageFormat;
        this.bytesRead = bytesRead;
        this.skippedPartitions = skippedPartitions;
        this.skippedRowGroups = skippedRowGroups;
        this.dictionaryDroppedRows = dictionaryDroppedRows;
    }

    public void setTotalNanos(long nanos) {
        totalNanos = nanos;
    }

    /**
     * The threads that run the operation above run this one too: they are the drivers of the segment whose top this was.
     */
    public void joinSegment() {
        isSegmentTop = false;
    }

    /**
     * Samples the index read of the scan that {@code scan} names, in the execution that samples the node.
     */
    public void setAdaptiveIndex(Handle<TableScan> scan) {
        adaptiveIndex = scan;
    }

    /**
     * Returns a structural copy of this tree with the runtime adaptive-index outcomes recorded in
     * {@code analysis} applied to adaptive index scans, without opening any table or running any sub-query.
     */
    public ExplainNode copyForAnalysis(PlanAnalysis analysis) {
        final String reason = analysis.getAdaptiveIndexReason(this);
        final ExplainNode result = copyWithoutChildren(reason);
        for (int i = 0, n = children.size(); i < n; i++) {
            result.child(children.getQuick(i).copyForAnalysis(analysis));
        }
        for (int i = 0, n = subqueries.size(); i < n; i++) {
            result.subquery(subqueries.getQuick(i).copyForAnalysis(analysis));
        }
        return result;
    }

    /**
     * The tree with the adaptive indexes sampled, against the scans of {@code execution}, unless a node of a
     * sub-query's tree names another; null for the tree of a sub-query that samples no index, or that the sampling
     * execution reads no copy of, whose nodes sample nothing. The caller releases the snapshots the sampling takes, see
     * {@link BatchExecution#releaseSnapshots}.
     */
    public ExplainNode sampleIndexes(SqlExecutionContext context, @Nullable ExplainSampling execution) throws SqlException {
        final ExplainSampling sampling = sampledExecution == null ? execution : execution != null ? execution.getSampledSubquery(sampledExecution) : null;
        final String reason = adaptiveIndex != null && sampling != null ? sampling.getAdaptiveScan(adaptiveIndex).sampleIndex(context) : null;
        final ExplainNode result = copyWithoutChildren(reason);
        for (int i = 0, n = children.size(); i < n; i++) {
            result.child(children.getQuick(i).sampleIndexes(context, sampling));
        }
        for (int i = 0, n = subqueries.size(); i < n; i++) {
            result.subquery(subqueries.getQuick(i).sampleIndexes(context, sampling));
        }
        return result;
    }

    private ExplainNode copyWithoutChildren(@Nullable String reason) {
        final ExplainNode result = new ExplainNode(reason == null ? operation : "Frame Scan");
        result.table = table;
        result.note = note;
        result.output = output;
        result.drivers = drivers;
        result.hasPredicate = hasPredicate;
        result.isRowPreserving = isRowPreserving;
        result.isSegmentTop = isSegmentTop;
        for (int i = 0, n = getDetailCount(); i < n; i++) {
            String name = detailNames.getQuick(i);
            boolean isPred = detailIsPredicate.get(i);
            if (reason != null && "keys".equals(name)) {
                name = detailNames.indexOf("filter") >= 0 ? "key filter" : "filter";
                isPred = true;
            }
            if (isPred) {
                result.predicate(name, detailValues.getQuick(i));
            } else {
                result.detail(name, detailValues.getQuick(i));
            }
        }
        if (reason != null) {
            result.detail("selectivity", reason);
        }
        return result;
    }

    /**
     * The operation is the top one of a segment, or of a pipeline that completes before the operation above it starts:
     * EXPLAIN draws a line above it, so that each box holds the operations that the same threads run together.
     */
    public ExplainNode startSegment() {
        isSegmentTop = true;
        return this;
    }

    public ExplainNode child(ExplainNode child) {
        children.add(child);
        return this;
    }

    public ExplainNode detail(String name, CharSequence value) {
        detailNames.add(name);
        detailValues.add(Chars.toString(value));
        detailIsPredicate.add(false);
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

    boolean getDetailIsPredicate(int index) {
        return detailIsPredicate.get(index);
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

    /**
     * The inputs of the operation, which come first among its children, see {@link #getChild}.
     */
    public int getInputCount() {
        return children.size();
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

    /**
     * The workers that run the operation, beside the thread that runs the query when there are several drivers.
     */
    public int getWorkers() {
        return Math.max(1, drivers - 1);
    }

    /**
     * Whether several drivers run the operation.
     */
    boolean isParallel() {
        return drivers > 1;
    }

    public boolean hasPredicate() {
        return hasPredicate;
    }

    boolean isSegmentTop() {
        return isSegmentTop;
    }

    /**
     * Appends {@code additionalNote}, preserving any existing note on this operation without duplicating identical text.
     */
    public ExplainNode appendNote(String additionalNote) {
        if (this.note == null) {
            this.note = additionalNote;
        } else if (!this.note.equals(additionalNote)) {
            this.note = this.note + "; " + additionalNote;
        }
        return this;
    }

    /**
     * States {@code note}, the one fact the plan notes of the operation: the decision that notes it makes it once.
     */
    public ExplainNode note(String note) {
        if (this.note != null) {
            throw new IllegalStateException("operation " + operation + " already has the note: " + this.note);
        }
        this.note = note;
        return this;
    }

    public ExplainNode output(OutputSchema schema) {
        final StringSink sink = OUTPUT_SINK.get();
        sink.clear();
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
        final StringSink sink = OUTPUT_SINK.get();
        sink.clear();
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
        detailNames.add(name);
        detailValues.add(Chars.toString(value));
        detailIsPredicate.add(true);
        return this;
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
        sink.meta("workers").val(getWorkers());
        if (rows >= 0) {
            sink.meta("rows").val(rows);
        }
        if (nanos >= 0) {
            sink.meta("time ms").val(nanos / 1e6);
        }
        if (totalNanos >= 0) {
            sink.meta("total time ms").val(totalNanos / 1e6);
        }
        for (int i = 0, n = detailNames.size(); i < n; i++) {
            sink.attr(detailNames.getQuick(i)).val(detailValues.getQuick(i));
        }
        for (int i = 0, n = getChildCount(); i < n; i++) {
            sink.child(getChild(i));
        }
    }

    public ExplainNode workers(int drivers) {
        this.drivers = drivers;
        return this;
    }
}
