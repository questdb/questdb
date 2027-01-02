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

package io.questdb.griffin.engine.ops;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.pool.WriterSource;
import io.questdb.cairo.sql.InsertMethod;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.InsertRowImpl;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.ParquetPartitionSink;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;

public class InsertAsSelectOperationImpl implements InsertOperation {
    private static final Log LOG = LogFactory.getLog(InsertAsSelectOperationImpl.class);
    private final long batchSize;
    private final RecordToRowCopier copier;
    private final InsertSelectOperationFuture doneFuture = new InsertSelectOperationFuture();
    private final CairoEngine engine;
    private final RecordCursorFactory factory;
    private final InsertSelectMethodImpl insertMethod = new InsertSelectMethodImpl();
    private final long metadataVersion;
    private final long o3MaxLag;
    private final TableToken tableToken;
    private final @Nullable IntList targetColumns;
    private final int timestampIndex;
    private long rowCount;

    public InsertAsSelectOperationImpl(
            CairoEngine engine,
            TableToken tableToken,
            RecordCursorFactory cursorFactory,
            RecordToRowCopier copier,
            long metadataVersion,
            int timestampIndex,
            long batchSize,
            long o3MaxLag
    ) {
        this(engine, tableToken, cursorFactory, copier, null, metadataVersion, timestampIndex, batchSize, o3MaxLag);
    }

    public InsertAsSelectOperationImpl(
            CairoEngine engine,
            TableToken tableToken,
            RecordCursorFactory cursorFactory,
            RecordToRowCopier copier,
            @Nullable IntList targetColumns,
            long metadataVersion,
            int timestampIndex,
            long batchSize,
            long o3MaxLag
    ) {
        this.batchSize = batchSize;
        this.copier = copier;
        this.engine = engine;
        this.o3MaxLag = o3MaxLag;
        this.tableToken = tableToken;
        this.targetColumns = targetColumns;
        this.metadataVersion = metadataVersion;
        this.factory = cursorFactory;
        this.timestampIndex = timestampIndex;
    }

    @Override
    public void addInsertRow(InsertRowImpl row) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void close() {
        Misc.free(factory);
    }

    @Override
    public InsertMethod createMethod(SqlExecutionContext executionContext) throws SqlException {
        return createMethod(executionContext, engine);
    }

    @Override
    public InsertMethod createMethod(SqlExecutionContext executionContext, WriterSource writerSource) throws SqlException {
        SecurityContext securityContext = executionContext.getSecurityContext();
        securityContext.authorizeInsert(tableToken);

        if (insertMethod.writer == null) {
            final TableWriterAPI writer = writerSource.getTableWriterAPI(tableToken, "insertAsSelect");
            if (
                // when metadata changes the compiled insert may no longer be valid, we have to
                // recompile SQL text to ensure column indexes are correct
                    writer.getMetadataVersion() != metadataVersion
                            // when table names do not match, it means table was renamed (although our table token
                            // remains valid). We should not allow user to insert into new table name because they
                            // used "old" table name in SQL text
                            || !Chars.equals(tableToken.getTableName(), writer.getTableToken().getTableName())
            ) {
                LOG.error().$("insert-as-select table reference out of date [table=").$(tableToken.getTableName())
                        .$(", compileTableId=").$(tableToken.getTableId())
                        .$(", writerTableId=").$(writer.getTableToken().getTableId())
                        .$(", writerTableName=").$(writer.getTableToken().getTableName())
                        .$(", compileMetaVersion=").$(metadataVersion)
                        .$(", writerMetaVersion=").$(writer.getMetadataVersion())
                        .$(']').$();
                if (!writerSource.hasPendingWriter(tableToken, writer)) {
                    writer.close();
                }
                throw TableReferenceOutOfDateException.of(tableToken.getTableName());
            }
            insertMethod.writer = writer;
        }
        return insertMethod;
    }

    @Override
    public OperationFuture execute(SqlExecutionContext sqlExecutionContext) throws SqlException {
        try (InsertMethod insertMethod = createMethod(sqlExecutionContext)) {
            insertMethod.execute(sqlExecutionContext);
            insertMethod.commit();
            return doneFuture;
        }
    }

    public boolean hasStagedDirectParquet() {
        return insertMethod.stagedDirectParquet != null;
    }

    public void setAllowDirectParquetStaging(boolean isAllowed) {
        insertMethod.isAllowDirectParquetStaging = isAllowed;
    }

    private class InsertSelectMethodImpl implements InsertMethod {
        private final ObjList<ParquetPartitionSink.StagedDirectInsert> stagedDirectHolder = new ObjList<>(1);
        private boolean isAllowDirectParquetStaging = true;
        private @Nullable ParquetPartitionSink.StagedDirectInsert stagedDirectParquet = null;
        private TableWriterAPI writer = null;

        @Override
        public void close() {
            stagedDirectParquet = Misc.free(stagedDirectParquet);
            writer = Misc.free(writer);
        }

        @Override
        public void commit() {
            // Demote write-fence, mirrored from the ILP twin TableUpdateDetails.commit and the
            // pg-wire PGPipelineEntry.commit. The HTTP /exec path checks ReadOnlyStatementGate
            // before compiling, but that gate read is check-then-act: the writer is acquired while
            // the node is still PRIMARY, and the SELECT pump (which can run arbitrarily long) appends
            // every row into the writer's in-memory buffer; only this commit() externalizes them.
            // A PRIMARY->REPLICA flip anywhere across that whole pump window would otherwise append a
            // local txn on the already-demoting node and acknowledge an HTTP 200 for a write no
            // uploader will ever replicate. Because the pump only buffers and commit() is the sole
            // externalization point, the in-lock re-check here closes the entire SELECT-pump window;
            // no writer-generation barrier is needed.
            if (engine.isReadOnlyMode()) {
                stagedDirectParquet = Misc.free(stagedDirectParquet);
                writer.rollback();
                throw CairoException.readOnlyAccess();
            }
            if (stagedDirectParquet != null) {
                final ParquetPartitionSink.StagedDirectInsert staged = stagedDirectParquet;
                stagedDirectParquet = null;
                try {
                    // Stage & encode Parquet files OUTSIDE roleSwitchReadLock so role flips never stall on encoding.
                    final boolean isStaged = staged.stageParquetFiles();
                    if (isStaged) {
                        final Lock lock = engine.getRoleSwitchReadLock();
                        lock.lock();
                        try {
                            if (engine.isReadOnlyMode()) {
                                writer.rollback();
                                throw CairoException.readOnlyAccess();
                            }
                            if (staged.publishStagedPartitions() >= 0) {
                                return;
                            }
                        } finally {
                            lock.unlock();
                        }
                    }
                    // Direct publish declined (concurrent WAL txn, overlap, or contention): drain intact
                    // streamed Parquet files and in-RAM buffers into walWriter OUTSIDE roleSwitchReadLock,
                    // then commit walWriter under the read lock.
                    if (engine.isReadOnlyMode()) {
                        writer.rollback();
                        throw CairoException.readOnlyAccess();
                    }
                    staged.drainToWriter(writer);
                } finally {
                    staged.close();
                }
            }
            final Lock lock = engine.getRoleSwitchReadLock();
            lock.lock();
            try {
                // Authoritative in-lock re-check against the role flip, which holds the WRITE side of
                // this lock around the REPLICA flag publish. Either the flip ran first (we see REPLICA
                // and refuse without committing) or we run first (we commit as PRIMARY and the flip's
                // write acquire waits for this read hold to release). Concurrent commits on other
                // tables/protocols share the read side and never serialize against each other.
                if (engine.isReadOnlyMode()) {
                    writer.rollback();
                    throw CairoException.readOnlyAccess();
                }
                writer.commit();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public long execute(SqlExecutionContext executionContext) throws SqlException {
            executionContext.setUseSimpleCircuitBreaker(true);
            // The flag is restored even when getCursor() throws, as it does for a plan whose view
            // was redefined since it compiled. The caller recompiles and retries on this context,
            // and every statement after it would otherwise run against the simple circuit breaker.
            try {
                final RecordCursor cursor = factory.getCursor(executionContext);
                try (cursor) {
                    stagedDirectParquet = Misc.free(stagedDirectParquet);
                    if (timestampIndex == -1) {
                        rowCount = SqlCompilerImpl.copyUnordered(executionContext, cursor, factory.getMetadata(), targetColumns, writer, copier);
                    } else {
                        final long directRows = isAllowDirectParquetStaging
                                ? ParquetPartitionSink.tryStageInsertAsSelect(
                                engine,
                                executionContext,
                                tableToken,
                                writer,
                                factory.getMetadata(),
                                targetColumns,
                                cursor,
                                copier,
                                timestampIndex,
                                batchSize,
                                o3MaxLag,
                                stagedDirectHolder
                        )
                                : -1L;
                        if (directRows >= 0) {
                            rowCount = directRows;
                            stagedDirectParquet = stagedDirectHolder.size() > 0 ? stagedDirectHolder.getQuick(0) : null;
                            stagedDirectHolder.clear();
                        } else if (batchSize > 0) {
                            rowCount = SqlCompilerImpl.copyOrderedBatched(
                                    executionContext,
                                    writer,
                                    factory.getMetadata(),
                                    targetColumns,
                                    cursor,
                                    copier,
                                    timestampIndex,
                                    batchSize,
                                    o3MaxLag
                            );
                        } else {
                            rowCount = SqlCompilerImpl.copyOrderedBatched(executionContext, writer, factory.getMetadata(), targetColumns, cursor, copier, timestampIndex, Long.MAX_VALUE, 0);
                        }
                    }
                } catch (Throwable e) {
                    stagedDirectParquet = Misc.free(stagedDirectParquet);
                    // rollback data when system error occurs
                    try {
                        writer.rollback();
                    } catch (Throwable e2) {
                        // Writer is distressed, exception already logged, the pool will handle it when writer is returned
                        LOG.error().$("could not rollback, writer must be distressed [table=").$(tableToken).I$();
                    }
                    throw e;
                }
            } finally {
                isAllowDirectParquetStaging = true;
                executionContext.setUseSimpleCircuitBreaker(false);
            }
            return rowCount;
        }

        @Override
        public TableWriterAPI getWriter() {
            return writer;
        }

        @Override
        public TableWriterAPI popWriter() {
            if (stagedDirectParquet != null) {
                final ParquetPartitionSink.StagedDirectInsert staged = stagedDirectParquet;
                stagedDirectParquet = null;
                try {
                    if (writer != null) {
                        staged.drainToWriter(writer);
                    }
                } finally {
                    staged.close();
                }
            }
            TableWriterAPI w = writer;
            this.writer = null;
            return w;
        }
    }

    private class InsertSelectOperationFuture extends DoneOperationFuture {
        @Override
        public long getAffectedRowsCount() {
            return rowCount;
        }
    }
}
