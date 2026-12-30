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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ProjectableRecordCursorFactory;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.scan.BatchScanProvider;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.scan.IoParquetScan;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.engine.table.PageFrameRecordCursorImpl;
import io.questdb.griffin.engine.table.PageFrameRowCursorFactory;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;

/**
 * Factory for parallel read_parquet() SQL function.
 */
public class ReadParquetPageFrameRecordCursorFactory extends ProjectableRecordCursorFactory implements BatchScanProvider {
    private final @Nullable CairoConfiguration configuration;
    private final boolean isBinaryAsString;
    private PageFrameRecordCursorImpl cursor;
    private ReadParquetPageFrameCursor pageFrameCursor;
    private Path path;
    private @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions;

    public ReadParquetPageFrameRecordCursorFactory(
            @Transient Path path,
            RecordMetadata metadata
    ) {
        this(null, path, metadata, false);
    }

    public ReadParquetPageFrameRecordCursorFactory(
            @Transient Path path,
            RecordMetadata metadata,
            boolean isBinaryAsString
    ) {
        this(null, path, metadata, isBinaryAsString);
    }

    public ReadParquetPageFrameRecordCursorFactory(
            @Nullable CairoConfiguration configuration,
            @Transient Path path,
            RecordMetadata metadata,
            boolean isBinaryAsString
    ) {
        super(metadata);
        this.configuration = configuration;
        this.path = new Path().of(path);
        this.isBinaryAsString = isBinaryAsString;
    }

    @Override
    public ExplainNode explain(ObjList<CharSequence> arguments) {
        final ExplainNode node = new ExplainNode("Function Scan").table("read_parquet").detail("path", arguments.getQuick(0));
        if (isBinaryAsString) {
            node.detail("binaryAsString", "true");
        }
        return node;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final CairoConfiguration configuration = executionContext.getCairoEngine().getConfiguration();
        if (cursor == null) {
            cursor = new PageFrameRecordCursorImpl(
                    configuration,
                    getMetadata(),
                    new PageFrameRowCursorFactory(ORDER_ASC),
                    true,
                    null
            );
        }
        if (pageFrameCursor == null) {
            pageFrameCursor = new ReadParquetPageFrameCursor(configuration.getFilesFacade(), getMetadata(), pushdownFilterConditions, isBinaryAsString);
        }
        pageFrameCursor.of(path.$(), executionContext);
        try {
            cursor.of(pageFrameCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            cursor.close();
            throw th;
        }
    }

    /**
     * The designated timestamp of the file. The rows inside each row group follow its order because the file declares
     * it, by QuestDB's designated-timestamp flag or by the ascending first {@code sorting_columns} entry of every row
     * group, and nothing reads the rows to check it. Only the order between the row groups is checked, from their
     * statistics, and {@link ReadParquetFunctionFactory} keeps the timestamp only when it holds.
     */
    @Override
    public int getOrderedColumnIndex() {
        return getMetadata().getTimestampIndex();
    }

    @Override
    public PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        assert order != ORDER_DESC;
        if (pageFrameCursor == null) {
            final CairoConfiguration configuration = executionContext.getCairoEngine().getConfiguration();
            pageFrameCursor = new ReadParquetPageFrameCursor(configuration.getFilesFacade(), getMetadata(), pushdownFilterConditions, isBinaryAsString);
        }
        pageFrameCursor.of(path.$(), executionContext);
        return pageFrameCursor;
    }

    // An already-open ReadParquetPageFrameCursor keeps its mmap/fd across toTop() without
    // reopening the external file, so rewinding it always replays the same snapshot.
    @Override
    public boolean isStableAcrossRewinds() {
        return true;
    }

    @Override
    public boolean mayHaveParquetPartitions(SqlExecutionContext executionContext) {
        return true;
    }

    @Override
    public MorselScan newExplicitScan(
            ReadPathPolicy.ReadPath readPath,
            CairoConfiguration configuration,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> conditions
    ) {
        return new IoParquetScan(readPath, configuration, this, path, metadata, conditions, isBinaryAsString);
    }

    @Override
    public MorselScan newScan(RecordMetadata metadata, @Nullable ObjList<PushdownFilterCondition> conditions) {
        if (configuration != null) {
            return new IoParquetScan(configuration, this, path, metadata, conditions, isBinaryAsString);
        }
        return new TableScan(metadata, new ReadParquetFrames(this, path, metadata, conditions, isBinaryAsString));
    }

    @Override
    public boolean supportsExplicitIo() {
        return true;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    // Reads a file outside the database: contents can change between cursor opens with no
    // transaction to observe, so a materialized view cannot be defined over it.
    @Override
    public boolean usesExternalDataSource() {
        return true;
    }

    @Override
    public void setPushdownFilterCondition(ObjList<PushdownFilterCondition> pushdownFilterConditions) {
        assert pageFrameCursor == null && this.pushdownFilterConditions == null;
        this.pushdownFilterConditions = pushdownFilterConditions;
    }

    @Override
    public boolean supportsPageFrameCursor() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("parquet page frame scan");
        sink.attr("columns").val(getMetadata());
        if (isBinaryAsString) {
            sink.attr("binaryAsString").val(true);
        }
    }

    @Override
    protected void _close() {
        final PageFrameRecordCursorImpl cursor = this.cursor;
        this.cursor = null;
        final ReadParquetPageFrameCursor pageFrameCursor = this.pageFrameCursor;
        this.pageFrameCursor = null;
        final Path path = this.path;
        this.path = null;
        final ObjList<PushdownFilterCondition> pushdownFilterConditions = this.pushdownFilterConditions;
        this.pushdownFilterConditions = null;
        Throwable failure = Misc.freeBestEffort(null, cursor);
        failure = Misc.freeBestEffort(failure, pageFrameCursor);
        failure = Misc.freeBestEffort(failure, path);
        failure = Misc.freeObjListBestEffort(failure, pushdownFilterConditions);
        if (pushdownFilterConditions != null) {
            pushdownFilterConditions.clear();
        }
        CairoException.rethrowCleanupFailure(failure);
    }
}
