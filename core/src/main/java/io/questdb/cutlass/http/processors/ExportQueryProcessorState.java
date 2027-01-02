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

package io.questdb.cutlass.http.processors;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cutlass.SelectCache;
import io.questdb.cutlass.SelectCacheKey;
import io.questdb.cutlass.http.HttpChunkedResponse;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpRequestHeader;
import io.questdb.cutlass.http.HttpResponseArrayWriteState;
import io.questdb.cutlass.parquet.CopyExportRequestTask;
import io.questdb.cutlass.parquet.HTTPSerialParquetExporter;
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.cutlass.text.CopyExportContext;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionOwner;
import io.questdb.griffin.batch.BatchProtocolEncoder;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.ops.CreateTableOperation;
import io.questdb.griffin.model.ExportModel;
import io.questdb.log.LogRecord;
import io.questdb.network.PeerDisconnectedException;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

public class ExportQueryProcessorState implements Mutable, Closeable {

    final StringSink fileName = new StringSink();
    final HybridColumnMaterializer materializer = new HybridColumnMaterializer();
    final DirectLongList materializerColumnData = new DirectLongList(32, MemoryTag.NATIVE_PARQUET_EXPORTER);
    final StringSink sqlText = new StringSink();
    private final CopyExportContext copyExportContext;
    private final StringSink errorMessage = new StringSink();
    private final ExportModel exportModel = new ExportModel();
    private final HttpConnectionContext httpConnectionContext;
    private final QueryVariablesParameter queryVariables = new QueryVariablesParameter();
    private final SelectCacheKey selectCacheKey = new SelectCacheKey();
    private final SqlExecutionOwner sqlExecutionOwner = new SqlExecutionOwner();
    private final ParquetWriteCallback writeCallback = new ParquetWriteCallback();
    HttpResponseArrayWriteState arrayState = new HttpResponseArrayWriteState();
    int columnIndex;
    boolean columnValueFullySent = true;
    long copyID = -1;
    long count;
    boolean countRows = false;
    RecordCursor cursor;
    ResultBatch resultBatch;
    char delimiter = ',';
    boolean descending;
    boolean firstParquetWriteCall = true;
    boolean hasNext;
    boolean isExpRequest;
    RecordMetadata metadata;
    boolean noMeta = false;
    PageFrameCursor pageFrameCursor;
    ParquetExportMode parquetExportMode;
    long parquetFileOffset = 0;
    QueryHandoff handoff;
    boolean pausedQuery = false;
    int queryState;
    int recompileAttempts;
    Record record;
    RecordCursorFactory recordCursorFactory;
    Rnd rnd;
    boolean serialExporterInit = false;
    long skip;
    long stop;
    CopyExportRequestTask task = new CopyExportRequestTask();
    long timeout;
    private BatchProtocolEncoder batchEncoder;
    private CreateTableOperation createParquetOp;
    private int errorPosition;
    private String parquetExportTableName;
    private boolean queryCacheable = false;
    private HTTPSerialParquetExporter serialParquetExporter;

    public ExportQueryProcessorState(HttpConnectionContext httpConnectionContext, CopyExportContext copyContext) {
        this.httpConnectionContext = httpConnectionContext;
        this.copyExportContext = copyContext;
        clear();
    }

    public void beginSqlExecutionOwner(
            CharSequence query,
            SqlExecutionContext executionContext,
            short compiledQueryType
    ) {
        sqlExecutionOwner.begin(query, executionContext, compiledQueryType);
    }

    @Override
    public void clear() {
        release(false);
    }

    @Override
    public void close() {
        release(true);
    }

    /**
     * Releases everything the state holds, in the order the resources depend on each other. The
     * HTTP exporter closes the task's Rust writer and drops a materialized temporary table while
     * the task identity is still intact, the task itself goes before the cursor unregisters its
     * tracker, and the execution owner ends before the factory goes back to the shared select
     * cache. A closing state frees the pooled task,
     * materializer and column data instead of clearing them and never caches its factory back.
     */
    private void release(boolean isClosing) {
        delimiter = ',';
        fileName.clear();
        rnd = null;
        record = null;
        Throwable cleanupFailure = null;
        if (serialParquetExporter != null) {
            try {
                serialParquetExporter.clearExportResources();
            } catch (Throwable th) {
                cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
            }
            if (isClosing) {
                serialParquetExporter = null;
            }
        }
        if (isClosing) {
            final CopyExportRequestTask task = this.task;
            this.task = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, task);
        } else {
            cleanupFailure = Misc.clearBestEffort(cleanupFailure, task);
        }
        if (isClosing) {
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, materializer);
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, materializerColumnData);
        } else {
            cleanupFailure = Misc.clearBestEffort(cleanupFailure, materializer);
            cleanupFailure = Misc.clearBestEffort(cleanupFailure, materializerColumnData);
        }
        if (isClosing) {
            final BatchProtocolEncoder encoder = this.batchEncoder;
            this.batchEncoder = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, encoder);
        } else if (batchEncoder != null) {
            try {
                batchEncoder.release();
            } catch (Throwable th) {
                cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
            }
        }
        final RecordCursor cursor = this.cursor;
        this.cursor = null;
        this.resultBatch = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, cursor);
        final PageFrameCursor pageFrameCursor = this.pageFrameCursor;
        this.pageFrameCursor = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, pageFrameCursor);
        firstParquetWriteCall = true;

        // End the owner before the factory goes back to the select cache. Ending it releases the
        // execution's resources, which include state of the factory's functions, and another
        // connection can take the factory from the shared cache as soon as it is there.
        boolean isOwnerEnded = false;
        try {
            sqlExecutionOwner.end();
            isOwnerEnded = true;
        } catch (Throwable th) {
            cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
        }

        final RecordCursorFactory recordCursorFactory = this.recordCursorFactory;
        this.recordCursorFactory = null;
        if (recordCursorFactory != null) {
            if (isClosing) {
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, recordCursorFactory);
            } else {
                try {
                    SelectCache.release(
                            httpConnectionContext.getSelectCache(),
                            getSelectCacheReturnKey(),
                            recordCursorFactory,
                            queryCacheable && isOwnerEnded
                    );
                } catch (Throwable th) {
                    cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
                }
            }
        }
        queryCacheable = false;
        selectCacheKey.clear();
        sqlText.clear();
        queryVariables.clear();
        queryState = JsonQueryProcessorState.QUERY_SETUP_FIRST_RECORD;
        recompileAttempts = 0;
        isExpRequest = false;
        columnIndex = 0;
        skip = 0;
        stop = 0;
        count = 0;
        noMeta = false;
        countRows = false;
        pausedQuery = false;
        handoff = null;
        arrayState.clear();
        columnValueFullySent = true;
        metadata = null;
        try {
            releaseExportEntry();
        } catch (Throwable th) {
            cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
        }
        final CreateTableOperation createParquetOp = this.createParquetOp;
        this.createParquetOp = null;
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, createParquetOp);
        parquetExportTableName = null;
        parquetExportMode = null;
        parquetFileOffset = 0;
        exportModel.clear();
        errorMessage.clear();
        errorPosition = 0;
        serialExporterInit = false;
        writeCallback.of(null, null);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    public ExportModel getExportModel() {
        return exportModel;
    }

    public long getFd() {
        return httpConnectionContext.getFd();
    }

    public HttpConnectionContext getHttpConnectionContext() {
        return httpConnectionContext;
    }

    public String getParquetExportTableName() {
        return parquetExportTableName;
    }

    public CreateTableOperation getParquetTempTableCreate() {
        return createParquetOp;
    }

    /**
     * Returns the variables the client declared for the query, empty without the variables
     * parameter, see {@link QueryVariablesParameter}.
     */
    public CharSequence getQueryVariables() {
        return queryVariables.getText();
    }

    /**
     * Returns the select cache key of the query and its variables for the principal, engine and format it runs for,
     * which clearing the state returns a cached factory to, see {@link #ofCompiled(CompiledQuery)}. The Parquet export
     * compiles a plan that reads the page frames of its scan, which other exports and queries do not share. The query,
     * the variables and the key stay intact until then.
     */
    public CharSequence getSelectCacheKey(SqlExecutionContext executionContext) {
        return httpConnectionContext.getSelectCacheKey(selectCacheKey.of(executionContext, isPageFrameRead()), sqlText, queryVariables.getText());
    }

    /**
     * Whether the plan of the query serves the page frames of its scan, which the Parquet export reads, see
     * {@link SqlExecutionContext#isPageFrameRead()}.
     */
    public boolean isPageFrameRead() {
        return exportModel.isParquetFormat();
    }

    CharSequence getSelectCacheReturnKey() {
        return httpConnectionContext.getSelectCacheReturnKey(selectCacheKey, sqlText, queryVariables.getText());
    }

    public boolean isQueryCacheable() {
        return queryCacheable;
    }

    /**
     * Qualifies the select cache key, which clearing the state returns the factory to, by the compiled query, see
     * {@link SelectCacheKey#ofCompiled(CompiledQuery)}.
     */
    public void ofCompiled(CompiledQuery compiledQuery) {
        selectCacheKey.ofCompiled(compiledQuery);
    }

    public void parkSqlExecutionOwner() {
        try {
            if (!pausedQuery) {
                suspendCursorTimer();
            }
            if (resultBatch != null) {
                cursor.setDeliveryBlocked(true);
            } else if (serialParquetExporter != null) {
                serialParquetExporter.setDeliveryBlocked(true);
            }
        } finally {
            sqlExecutionOwner.unmount();
        }
    }

    public void publishSqlExecutionOwner(boolean containsSecret) {
        sqlExecutionOwner.publish(sqlText, containsSecret);
    }

    public void resumeCursorTimer() {
        if (cursor != null) {
            cursor.resumeTimer();
        } else if (pageFrameCursor != null) {
            pageFrameCursor.resumeTimer();
        } else if (serialParquetExporter != null) {
            serialParquetExporter.resumeCursorTimer();
        }
    }

    public void resumeSqlExecutionOwner() {
        if (hasActiveSqlExecutionWork()) {
            resumeCursorTimer();
            sqlExecutionOwner.mount();
            if (resultBatch != null) {
                cursor.setDeliveryBlocked(false);
            } else if (serialParquetExporter != null) {
                serialParquetExporter.setDeliveryBlocked(false);
            }
        }
    }

    @TestOnly
    public void setFactoryForTest(RecordCursorFactory factory, boolean queryCacheable) {
        this.recordCursorFactory = factory;
        this.queryCacheable = queryCacheable;
    }

    public void setParquetExportTableName(String tableName) {
        this.parquetExportTableName = tableName;
    }

    public void setParquetTempTableCreate(CreateTableOperation createOp) {
        this.createParquetOp = createOp;
    }

    void clearExecutionForRecompile() {
        record = null;
        hasNext = false;
        count = 0;
        columnIndex = 0;
        columnValueFullySent = true;
        arrayState.clear();
        metadata = null;
        queryState = ExportQueryProcessor.QUERY_SETUP_FIRST_RECORD;
        parquetExportMode = null;
        parquetFileOffset = 0;
        firstParquetWriteCall = true;
        serialExporterInit = false;
        releaseBatchEncoder();
        materializer.clear();
        materializerColumnData.clear();
        resultBatch = null;
        cursor = Misc.free(cursor);
        pageFrameCursor = Misc.free(pageFrameCursor);
        final RecordCursorFactory outOfDate = recordCursorFactory;
        recordCursorFactory = null;
        if (outOfDate != null) {
            SelectCache.release(
                    httpConnectionContext.getSelectCache(),
                    getSelectCacheReturnKey(),
                    outOfDate,
                    false
            );
        }
        queryCacheable = false;
    }

    boolean advanceCsvRow() {
        return resultBatch == null ? cursor.hasNext() : resultBatch.advanceRow();
    }

    @TestOnly
    public void setTaskAndCursorForTest(CopyExportRequestTask task, RecordCursor cursor) {
        this.cursor = cursor;
        this.task = Misc.free(this.task);
        this.task = task;
    }

    public void suspendCursorTimer() {
        if (cursor != null) {
            cursor.suspendTimer();
        } else if (pageFrameCursor != null) {
            pageFrameCursor.suspendTimer();
        } else if (serialParquetExporter != null) {
            serialParquetExporter.suspendCursorTimer();
        }
    }

    boolean hasActiveBatchExecutionWork() {
        if (!hasActiveSqlExecutionWork()) {
            return false;
        }
        if (resultBatch != null) {
            return true;
        }
        return exportModel.isParquetFormat()
                && (parquetExportMode == ParquetExportMode.BATCH_COLUMNS
                || (recordCursorFactory != null && ParquetExportMode.unwrapFactory(recordCursorFactory) instanceof BatchRecordCursorFactory));
    }

    boolean hasActiveSqlExecutionWork() {
        if (!exportModel.isParquetFormat()) {
            return (cursor != null || pageFrameCursor != null)
                    && queryState != ExportQueryProcessor.QUERY_SEND_ERROR
                    && queryState != ExportQueryProcessor.QUERY_DONE;
        }
        // TEMP_TABLE and the exporter-owned cursor modes may not expose a cursor on this state.
        // They still execute query work through EXPORT_DATA. FILE_SEND_COMPLETE, DONE, and ERROR
        // are response-only states and must not reacquire admission merely to flush bytes.
        return switch (queryState) {
            case ExportQueryProcessor.QUERY_SETUP_FIRST_RECORD,
                 ExportQueryProcessor.QUERY_PARQUET_EXPORT_INIT,
                 ExportQueryProcessor.QUERY_PARQUET_SEND_HEADER,
                 ExportQueryProcessor.QUERY_PARQUET_SEND_MAGIC,
                 ExportQueryProcessor.QUERY_PARQUET_EXPORT_DATA -> true;
            default -> false;
        };
    }

    private void releaseExportEntry() {
        final long copyID = this.copyID;
        this.copyID = -1;
        if (copyID != -1) {
            CopyExportContext.ExportTaskEntry entry = copyExportContext.getEntry(copyID);
            if (entry != null) {
                copyExportContext.releaseEntry(entry);
            }
        }
    }

    BatchProtocolEncoder getBatchEncoder() {
        if (batchEncoder == null) {
            batchEncoder = new BatchProtocolEncoder();
        }
        return batchEncoder;
    }

    HTTPSerialParquetExporter getOrCreateSerialParquetExporter(
            CairoEngine engine,
            SqlExecutionContextImpl sqlExecutionContext
    ) {
        if (serialParquetExporter == null) {
            serialParquetExporter = new HTTPSerialParquetExporter(engine, sqlExecutionContext);
        }
        return serialParquetExporter;
    }

    CopyExportRequestTask.StreamWriteParquetCallBack getWriteCallback() {
        return writeCallback;
    }

    void initWriteCallback(ExportQueryProcessor processor) {
        this.writeCallback.of(processor, this);
    }

    /**
     * Decodes the variables parameter of the request.
     */
    void parseQueryVariables(HttpRequestHeader request) throws SqlException {
        queryVariables.of(request);
    }

    /**
     * Adds the variables the client declared and the position of an error in what the query was
     * compiled from to a log record that shows the query's text. The position is the one the
     * response reports, see {@link #storeError(int, CharSequence)}.
     */
    void putErrorLog(LogRecord log, int errorPosition) {
        queryVariables.putLog(log);
        queryVariables.putLogPosition(log, ", at=", errorPosition);
    }

    void releaseBatchEncoder() {
        if (batchEncoder != null) {
            batchEncoder.release();
        }
    }

    void resumeError(HttpChunkedResponse response) throws PeerIsSlowToReadException, PeerDisconnectedException {
        response.bookmark();
        response.putAscii('{')
                .putAsciiQuoted("query").putAscii(':').putQuote().escapeJsonStr(sqlText).putQuote().putAscii(',')
                .putAsciiQuoted("error").putAscii(':').putQuote().escapeJsonStr(errorMessage).putQuote().putAscii(',')
                .putAsciiQuoted("position").putAscii(':').put(errorPosition);
        queryVariables.putErrorSource(response);
        response.putAscii('}');
        queryState = ExportQueryProcessor.QUERY_DONE;
        response.sendChunk(true);

    }

    void setQueryCacheable(boolean queryCacheable) {
        this.queryCacheable = queryCacheable;
    }

    /**
     * Stores an error at a position in what the query was compiled from, which can lie in the
     * variables, see {@link QueryVariablesParameter#locateError}.
     */
    void storeError(int errorPosition, CharSequence errorMessage) {
        this.queryState = ExportQueryProcessor.QUERY_SEND_ERROR;
        this.errorPosition = queryVariables.locateError(errorPosition);
        this.errorMessage.clear();
        this.errorMessage.put(errorMessage);
    }

    /**
     * Stores an error in the variables parameter itself, at a position in its text.
     */
    void storeVariablesError(int errorPosition, CharSequence errorMessage) {
        this.queryState = ExportQueryProcessor.QUERY_SEND_ERROR;
        queryVariables.markError();
        this.errorPosition = errorPosition;
        this.errorMessage.clear();
        this.errorMessage.put(errorMessage);
    }

    private static final class ParquetWriteCallback implements CopyExportRequestTask.StreamWriteParquetCallBack {
        private ExportQueryProcessor processor;
        private ExportQueryProcessorState state;

        @Override
        public void onWrite(long dataPtr, long dataLen) throws Exception {
            if (processor != null && state != null) {
                processor.writeParquetData(state, dataPtr, dataLen);
            }
        }

        void of(ExportQueryProcessor processor, ExportQueryProcessorState state) {
            this.processor = processor;
            this.state = state;
        }
    }
}
