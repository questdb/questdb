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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.join.ScanRuntimeFilter;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the scan that a driver segment reads, from which each execution builds a scan of its own: the
 * scan of a table, see {@link PhysicalScan}, or of a table function whose rows come in page frames, see
 * {@link PhysicalProviderScan}. The facts are those of every scan this node builds, which reads the table as its
 * read path chooses, see {@link ReadPathPolicy}.
 */
public abstract class PhysicalTableScan extends PhysicalNode<MorselScan> {
    private final ReadPathPolicy.ReadPath readPath;
    // the VARCHAR query columns whose consumers only read aux (.i) headers, never .d data, or null
    private @Nullable IntHashSet auxOnlyColumns;
    // the VARCHAR query columns that may decode directly into dictionary codes (LAYOUT_DICT), or null
    private @Nullable IntHashSet dictColumns;
    // the scans split a partition into frames as for one driver, see #fixFrames
    private boolean isFrameSplitFixed;
    // the scans must acquire a private TableReader (never sharing partitions across snapshot readers)
    private boolean isPrivateReaderRequired;
    // dynamic runtime filters attached to this scan for Levels 1-2 pruning, or null when none are planned
    private @Nullable ObjList<ScanRuntimeFilter> runtimeFilters;

    public PhysicalTableScan(ReadPathPolicy.ReadPath readPath) {
        this.readPath = readPath;
    }

    /**
     * Builds the scan of the execution of {@code scope} in the path of the read path, of which it first tells the
     * observer of the test hooks, see {@link BatchTestHooks.CompileObserver#onScanBuild}.
     */
    @Override
    protected final MorselScan build(ExecutionScope scope, int driver) throws SqlException {
        final BatchTestHooks.CompileObserver observer = scope.getExecutionContext().getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onScanBuild(readPath.getPath(), readPath.getReason(), readPath.isDirectIo(), getScanName());
        }
        return buildScan(scope);
    }

    abstract @Nullable CharSequence getScanName();

    /**
     * The scan of the execution of {@code scope}, which the caller owns, in the path of the read path.
     */
    abstract MorselScan buildScan(ExecutionScope scope) throws SqlException;

    /**
     * What EXPLAIN shows of the scan: its label, see {@link #show}, with how the drivers of the segment that reads the
     * scan read it, see {@link ReadPathPolicy.ReadPath#explain}.
     */
    public final ExplainNode explain() {
        final ExplainNode node = explainOver(null, null);
        readPath.explain(node);
        return node;
    }

    /**
     * Makes the scans this node builds split each partition into frames as for one driver, whatever the drivers
     * of an execution, so that the ids of {@link TableScan.RowIds#FRAME} do not depend on them. The frames of a table
     * function come from its provider. The plan fixes them before it builds any scan.
     */
    public final void fixFrames() {
        checkDescribing();
        isFrameSplitFixed = true;
    }

    final @Nullable IntHashSet getAuxOnlyColumns() {
        return auxOnlyColumns;
    }

    public final void setAuxOnlyColumns(@Nullable IntHashSet auxOnlyColumns) {
        checkDescribing();
        this.auxOnlyColumns = auxOnlyColumns;
    }

    final @Nullable IntHashSet getDictColumns() {
        return dictColumns;
    }

    public final void setDictColumns(@Nullable IntHashSet dictColumns) {
        checkDescribing();
        this.dictColumns = dictColumns;
    }

    public abstract RecordMetadata getMetadata();

    /**
     * The scan of the execution of {@code scope}, which the caller owns, for a consumer that reads its frames, whose read
     * path keeps it on them, see {@link ReadPathPolicy.Reason#JOIN_FRAMES}.
     */
    public final TableScan instantiateFrames(ExecutionScope scope) throws SqlException {
        assert !readPath.isExplicit() : "a consumer reads the frames of a scan of explicit reads";
        return instantiate(scope).getFrameScan();
    }

    /**
     * How the scans this node builds read the table, which the stages over them and the consumer of the plan
     * settle as the plan is described.
     */
    public final ReadPathPolicy.ReadPath getReadPath() {
        return readPath;
    }

    final @Nullable ObjList<ScanRuntimeFilter> getRuntimeFilters() {
        return runtimeFilters;
    }

    /**
     * Whether an execution tells the number of matching rows without reading them: no uncountable index
     * or dynamic runtime filter selects the rows.
     */
    public final boolean countsRows() {
        return (!isIndexed() || canCountIndexedRows()) && !hasRuntimeFilters();
    }

    final boolean hasRuntimeFilters() {
        return runtimeFilters != null && runtimeFilters.size() > 0;
    }

    final void recordRuntimeFilterConsumers(PipelineGraph graph, int reader) {
        if (runtimeFilters == null) {
            return;
        }
        for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
            final RuntimeFilterSpec spec = runtimeFilters.getQuick(i).getSpec();
            if (spec.getCondition() == RuntimeFilterCatalog.Condition.ALWAYS) {
                graph.recordRuntimeFilterConsumer(spec, reader);
            }
        }
    }

    public final void setRuntimeFilters(@Nullable ObjList<ScanRuntimeFilter> runtimeFilters) {
        checkDescribing();
        this.runtimeFilters = runtimeFilters;
    }

    /**
     * Whether the scans split a partition into frames as for one driver, see {@link #fixFrames}.
     */
    final boolean isFrameSplitFixed() {
        return isFrameSplitFixed;
    }

    /**
     * Whether the scans must acquire a private {@link io.questdb.cairo.TableReader} rather than sharing
     * partitions across snapshot readers (e.g. {@code ASOF_INDEX} right scans in self-joins or dual joins).
     */
    public final boolean isPrivateReaderRequired() {
        return isPrivateReaderRequired;
    }

    public final void setPrivateReaderRequired(boolean privateReaderRequired) {
        checkDescribing();
        this.isPrivateReaderRequired = privateReaderRequired;
    }

    /**
     * See {@link TableScan#isIndexed()}.
     */
    public abstract boolean isIndexed();

    /**
     * Whether this indexed scan can count matching rows from index metadata without reading table rows.
     */
    public boolean canCountIndexedRows() {
        return false;
    }

    /**
     * Requests a pinned table reader snapshot so negative {@code LIMIT -N} tail scans can open a reverse cursor
     * at the same transaction snapshot.
     */
    public void requireTailSnapshot() {
    }

    /**
     * Marks this scan as count-only (serving {@code COUNT(*)}), allowing index open to skip eager row sampling
     * unless {@link TableScan#calculateSize()} falls back to scanning.
     */
    public void setCountOnly() {
    }

    /**
     * Whether the scans can read frames of Parquet files.
     */
    public abstract boolean isParquetRead();

    /**
     * See {@link TableScan#isRowBackward()}.
     */
    public abstract boolean isRowBackward();

    /**
     * The type of the table's native designated timestamp column, or {@link ColumnType#UNDEFINED} when unavailable.
     */
    int getNativeTimestampType() {
        return ColumnType.UNDEFINED;
    }

    /**
     * The output column index of the table's native designated timestamp when this scan reads it directly in forward
     * order without an index, residual filter, Parquet pushdown, update, or live view tier, or -1 otherwise.
     */
    int nativeTimestampOriginColumn() {
        return -1;
    }

    /**
     * See {@code TableScan.isUpdate()}.
     */
    public abstract boolean isUpdate();
}
