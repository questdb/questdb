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

package io.questdb.cairo;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.mp.SynchronizedJob;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.WeakMutableObjectPool;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.tasks.PostingSealPurgeTask;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.util.PriorityQueue;
import java.util.concurrent.locks.Lock;

public class PostingSealPurgeJob extends SynchronizedJob implements Closeable {
    // the name of the purge log, after the system table prefix
    public static final String TABLE_NAME = "posting_seal_purge_log";
    private static final int COLUMN_NAME_COLUMN = 3;
    // Hitting this many consecutive errors switches the job into throttled
    // mode: subsequent iterations are skipped until ERROR_BACKOFF_MICROS
    // elapses, at which point one more attempt is allowed. A clean
    // iteration drops the count back to zero. The job is never permanently
    // disabled — that would leak orphan sidecar files for the rest of the
    // process lifetime.
    private static final long ERROR_BACKOFF_MICROS = 60L * 1_000_000L;
    private static final int FROM_TABLE_TXN_COLUMN = 9;
    private static final Log LOG = LogFactory.getLog(PostingSealPurgeJob.class);
    // The reopen of the log after a log failure waits a delay that starts at 0, then 1 s, and doubles up to 60 s, as
    // MetricsPersistenceJob waits to reopen its writer
    private static final long LOG_RETRY_DELAY_MAX_MICROS = Micros.MINUTE_MICROS;
    private static final long LOG_RETRY_DELAY_START_MICROS = Micros.SECOND_MICROS;
    private static final int MAX_ERRORS = 11;
    private static final int PARTITION_BY_COLUMN = 8;
    private static final int PARTITION_NAME_TXN_COLUMN = 7;
    private static final int PARTITION_TIMESTAMP_COLUMN = 6;
    private static final int POSTING_COLUMN_NAME_TXN_COLUMN = 4;
    private static final int SEAL_TXN_COLUMN = 5;
    private static final int TABLE_ID_COLUMN = 2;
    private static final int TABLE_NAME_COLUMN = 1;
    private static final int TIMESTAMP_TYPE_COLUMN = 11;
    private static final int TO_TABLE_TXN_COLUMN = 10;
    private final MicrosecondClock clock;
    private final Path completedPath;
    private final CairoEngine engine;
    private final FilesFacade ff;
    private final RingQueue<PostingSealPurgeTask> inQueue;
    private final SCSequence inSubSequence;
    private final int pathRootLen;
    private final long retryDelay;
    private final long retryDelayLimit;
    private final double retryDelayMultiplier;
    private final PriorityQueue<RetryEntry> retryQueue;
    private final TableToken tableToken;
    private long completedFd = -1;
    private long completedFdPartitionTimestamp = Long.MIN_VALUE;
    private int completedWriterIndex;
    private int errorCount;
    // the clock at the reopen of the log writer the job holds
    private long logReopenTimestamp;
    // The delay of the reopen after the next log failure. A commit that saves rows through a writer held since its
    // reopen for at least this delay resets it to 0.
    private long logRetryDelay;
    // the clock from which the job reopens the log, after a log failure
    private long logRetryTimestamp;
    private long longBuf;
    private long nextErrorRetryAtMicros;
    private PostingSealPurgeOperator operator;
    private SqlExecutionContextImpl sqlExecutionContext;
    private WeakMutableObjectPool<RetryEntry> taskPool;
    private TableWriter writer;

    public PostingSealPurgeJob(CairoEngine engine) throws SqlException {
        try {
            this.engine = engine;
            CairoConfiguration configuration = engine.getConfiguration();
            this.clock = configuration.getMicrosecondClock();
            this.ff = configuration.getFilesFacade();
            this.completedPath = new Path(255, MemoryTag.NATIVE_SQL_COMPILER);
            this.completedPath.of(configuration.getDbRoot());
            this.pathRootLen = completedPath.size();
            this.longBuf = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_SQL_COMPILER);
            this.inQueue = engine.getMessageBus().getPostingSealPurgeQueue();
            this.inSubSequence = engine.getMessageBus().getPostingSealPurgeSubSeq();
            this.taskPool = new WeakMutableObjectPool<>(RetryEntry::new, configuration.getColumnPurgeTaskPoolCapacity());
            this.retryQueue = new PriorityQueue<>(configuration.getColumnPurgeQueueCapacity(), PostingSealPurgeJob::compareRetry);
            this.retryDelay = configuration.getColumnPurgeRetryDelay();
            this.retryDelayLimit = configuration.getColumnPurgeRetryDelayLimit();
            this.retryDelayMultiplier = configuration.getColumnPurgeRetryDelayMultiplier();
            this.sqlExecutionContext = new SqlExecutionContextImpl(engine, 1);
            this.sqlExecutionContext.with(
                    configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                    null,
                    null
            );
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                this.tableToken = createLogTable(configuration, compiler, sqlExecutionContext);
            }
            this.writer = engine.getWriter(tableToken, TableUtils.SYSTEM_WRITER_LOCK_REASON);
            this.completedWriterIndex = writer.getMetadata().getColumnIndex("completed");
            this.operator = new PostingSealPurgeOperator(engine);
            recoverOpenTasks(engine);
            reopenLogWriterIfDue();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public static boolean persistReadyTasksDirect(
            CairoEngine engine,
            ObjList<PostingSealPurgeTask> tasks,
            int lo,
            int hi,
            long currentTableTxn
    ) {
        if (tasks == null || hi <= lo) {
            return true;
        }
        boolean hasReadyTask = false;
        for (int i = lo, n = Math.min(hi, tasks.size()); i < n; i++) {
            PostingSealPurgeTask task = tasks.getQuick(i);
            if (task == null || task.isEmpty()) {
                continue;
            }
            long toTxn = task.getToTableTxn();
            if (toTxn == Long.MAX_VALUE) {
                logUnclampedSentinel(task);
                return false;
            }
            if (toTxn <= currentTableTxn) {
                hasReadyTask = true;
            }
        }
        if (!hasReadyTask) {
            return true;
        }
        return persistTasksDirect0(engine, tasks, lo, hi, currentTableTxn);
    }

    @Override
    public void close() {
        closeCompletedFd();
        Misc.free(completedPath);
        if (longBuf != 0L) {
            Unsafe.free(longBuf, Long.BYTES, MemoryTag.NATIVE_SQL_COMPILER);
            longBuf = 0L;
        }
        this.writer = Misc.free(writer);
        this.sqlExecutionContext = Misc.free(sqlExecutionContext);
        this.operator = Misc.free(operator);
        this.taskPool = Misc.free(taskPool);
    }

    @TestOnly
    public int getErrorCountForTesting() {
        return errorCount;
    }

    @TestOnly
    public String getLogTableName() {
        return tableToken == null ? null : tableToken.getTableName();
    }

    @TestOnly
    public int getOutstandingPurgeTasks() {
        return retryQueue.size();
    }

    @TestOnly
    public boolean isJobAliveForTesting() {
        // Whether the job holds its log writer. Error overflow only throttles
        // the job via a backoff window, and never closes it. The job also
        // drains and purges without the log writer, which it reopens on a
        // retry schedule after a log failure, see reopenLogWriterIfDue().
        return writer != null;
    }

    @TestOnly
    public void setErrorCountForTesting(int v) {
        errorCount = v;
    }

    private static long appendTask(TableWriter writer, PostingSealPurgeTask task, long scheduledAt) {
        TableToken tok = task.getTableToken();
        TableWriter.Row row = writer.newRow(scheduledAt);
        row.putSym(TABLE_NAME_COLUMN, tok.getDirName());
        row.putInt(TABLE_ID_COLUMN, tok.getTableId());
        row.putSym(COLUMN_NAME_COLUMN, task.getIndexColumnName());
        row.putLong(POSTING_COLUMN_NAME_TXN_COLUMN, task.getPostingColumnNameTxn());
        row.putLong(SEAL_TXN_COLUMN, task.getSealTxn());
        row.putTimestamp(PARTITION_TIMESTAMP_COLUMN, task.getPartitionTimestamp());
        row.putLong(PARTITION_NAME_TXN_COLUMN, task.getPartitionNameTxn());
        row.putInt(PARTITION_BY_COLUMN, task.getPartitionBy());
        row.putLong(FROM_TABLE_TXN_COLUMN, task.getFromTableTxn());
        row.putLong(TO_TABLE_TXN_COLUMN, task.getToTableTxn());
        row.putInt(TIMESTAMP_TYPE_COLUMN, task.getTimestampType());
        row.append();
        return Rows.toRowID(writer.getPartitionCount() - 1, writer.getTransientRowCount() - 1);
    }

    private static void closeDirectPersistResource(Closeable resource) {
        if (resource != null) {
            try {
                resource.close();
            } catch (Throwable th) {
                LOG.error().$("posting seal purge: direct persist cleanup failed [err=").$(th).I$();
            }
        }
    }

    private static int compareRetry(RetryEntry a, RetryEntry b) {
        return Long.compare(a.nextRunTime, b.nextRunTime);
    }

    private static TableToken createLogTable(
            CairoConfiguration configuration,
            SqlCompiler compiler,
            SqlExecutionContextImpl sqlExecutionContext
    ) throws SqlException {
        String tableName = configuration.getSystemTableNamePrefix() + TABLE_NAME;
        return compiler.query()
                .$("CREATE TABLE IF NOT EXISTS \"")
                .$(tableName)
                .$("\" (" +
                        "ts timestamp, " +
                        "table_name symbol, " +
                        "table_id int, " +
                        "column_name symbol, " +
                        "posting_column_name_txn long, " +
                        "seal_txn long, " +
                        "partition_timestamp timestamp, " +
                        "partition_name_txn long, " +
                        "partition_by int, " +
                        "from_table_txn long, " +
                        "to_table_txn long, " +
                        "timestamp_type int, " +
                        "completed timestamp" +
                        ") timestamp(ts) partition by MONTH BYPASS WAL"
                )
                .createTable(sqlExecutionContext);
    }

    private static void logUnclampedSentinel(PostingSealPurgeTask task) {
        LOG.error().$("posting seal purge: refusing to persist unclamped sentinel toTxn [table=")
                .$(task.getTableToken())
                .$(", column=").$(task.getIndexColumnName())
                .$(", sealTxn=").$(task.getSealTxn())
                .I$();
    }

    private static boolean persistTasksDirect0(
            CairoEngine engine,
            ObjList<PostingSealPurgeTask> tasks,
            int lo,
            int hi,
            long currentTableTxn
    ) {
        TableWriter logWriter = null;
        SqlExecutionContextImpl sqlExecutionContext = null;
        try {
            CairoConfiguration configuration = engine.getConfiguration();
            sqlExecutionContext = new SqlExecutionContextImpl(engine, 1);
            sqlExecutionContext.with(
                    configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                    null,
                    null
            );
            TableToken logTableToken;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                logTableToken = createLogTable(configuration, compiler, sqlExecutionContext);
            }
            logWriter = engine.getWriter(logTableToken, TableUtils.SYSTEM_WRITER_LOCK_REASON);
            long scheduledAt = configuration.getMicrosecondClock().getTicks();
            for (int i = lo, n = Math.min(hi, tasks.size()); i < n; i++) {
                PostingSealPurgeTask task = tasks.getQuick(i);
                if (task != null && !task.isEmpty() && task.getToTableTxn() <= currentTableTxn) {
                    appendTask(logWriter, task, scheduledAt);
                }
            }
            logWriter.commit();
            return true;
        } catch (Throwable th) {
            LOG.error().$("posting seal purge: direct task batch persist failed [err=").$(th).I$();
            return false;
        } finally {
            closeDirectPersistResource(logWriter);
            closeDirectPersistResource(sqlExecutionContext);
        }
    }

    private void calculateNextRunTime(RetryEntry entry, long now) {
        entry.retryDelay = Math.min(retryDelayLimit, (long) (entry.retryDelay * retryDelayMultiplier));
        entry.nextRunTime = now + entry.retryDelay;
    }

    private void closeCompletedFd() {
        if (completedFd != -1) {
            ff.close(completedFd);
            completedFd = -1;
            completedFdPartitionTimestamp = Long.MIN_VALUE;
        }
    }

    private void commit() {
        if (writer != null) {
            try {
                final boolean isSavingRows = writer.getUncommittedRowCount() > 0;
                writer.commit();
                // the log took rows through a writer that the job has held for the retry delay since its reopen
                if (isSavingRows && logRetryDelay > 0 && clock.getTicks() - logReopenTimestamp >= logRetryDelay) {
                    logRetryDelay = 0;
                }
            } catch (Throwable th) {
                releaseLogWriter("could not commit", th);
            }
        }
    }

    private boolean ensureCompletedFdForPartition(long partitionTimestamp) {
        if (writer == null || completedWriterIndex < 0) {
            return false;
        }
        if (completedFd != -1 && completedFdPartitionTimestamp == partitionTimestamp) {
            return true;
        }
        closeCompletedFd();
        try {
            completedPath.trimTo(pathRootLen).concat(writer.getTableToken().getDirName());
            int partitionIndex = writer.getPartitionIndexByTimestamp(partitionTimestamp);
            if (partitionIndex < 0) {
                return false;
            }
            long partitionNameTxn = writer.getPartitionNameTxn(partitionIndex);
            TableUtils.setPathForNativePartition(
                    completedPath,
                    writer.getMetadata().getTimestampType(),
                    writer.getPartitionBy(),
                    partitionTimestamp,
                    partitionNameTxn
            );
            TableUtils.dFile(
                    completedPath,
                    "completed",
                    writer.getColumnNameTxn(partitionTimestamp, completedWriterIndex)
            );
            completedFd = TableUtils.openRW(ff, completedPath.$(), LOG, writer.getConfiguration().getWriterFileOpenOpts());
            completedFdPartitionTimestamp = partitionTimestamp;
            return true;
        } catch (Throwable th) {
            LOG.error().$("posting seal purge: cannot open completed-column file [err=").$(th).I$();
            errorCount++;
            closeCompletedFd();
            return false;
        }
    }

    private void markCompleted(long rowId, long completionTime) {
        if (rowId < 0 || writer == null || completedWriterIndex < 0) {
            return;
        }
        try {
            int partitionIndex = Rows.toPartitionIndex(rowId);
            long partitionTimestamp = writer.getPartitionTimestamp(partitionIndex);
            if (!ensureCompletedFdForPartition(partitionTimestamp)) {
                return;
            }
            long localRowId = Rows.toLocalRowID(rowId);
            long offset = localRowId * Long.BYTES;
            Unsafe.putLong(longBuf, completionTime);
            if (ff.write(completedFd, longBuf, Long.BYTES, offset) != Long.BYTES) {
                LOG.error().$("posting seal purge: completed-column write failed [errno=").$(ff.errno())
                        .$(", offset=").$(offset)
                        .$(", fd=").$(completedFd)
                        .I$();
                errorCount++;
                closeCompletedFd();
            }
        } catch (Throwable th) {
            LOG.error().$("posting seal purge: failed to mark row complete [rowId=").$(rowId).$(", err=").$(th).I$();
            errorCount++;
            closeCompletedFd();
        }
    }

    // Without the log writer the entry keeps its row id, -1 for an entry the job drains then, and markCompleted() uses
    // none until the reopen writes the entry back.
    private void persistTask(RetryEntry entry) {
        if (writer == null) {
            return;
        }
        try {
            // At or after the last row of the log, where rows of one timestamp keep the order of their appends: an
            // out-of-order append would move the rows whose ids the queued entries keep.
            entry.logRowId = appendTask(writer, entry, Math.max(entry.scheduledAt, writer.getMaxTimestamp()));
        } catch (Throwable th) {
            releaseLogWriter("could not save purge task", th);
        }
    }

    private boolean processInQueue() {
        boolean useful = false;
        long now = clock.getTicks();
        while (true) {
            long cursor = inSubSequence.next();
            if (cursor < -1) {
                Os.pause();
                continue;
            }
            if (cursor < 0) {
                break;
            }
            PostingSealPurgeTask src = inQueue.get(cursor);
            RetryEntry entry = taskPool.pop();
            // First attempt immediate; retryDelay seeded with config base so
            // the first-failure backoff multiplies from a non-zero value.
            entry.copyFrom(src, now, retryDelay, now);
            inSubSequence.done(cursor);
            persistTask(entry);
            retryQueue.add(entry);
            useful = true;
        }
        if (useful) {
            commit();
        }
        reopenLogWriterIfDue();
        return useful;
    }

    private boolean processRetryQueue() {
        boolean useful = false;
        long now = clock.getTicks();
        // A purge attempt can outlast another task's backoff. Bound this pass to the initial queue size,
        // otherwise pinned tasks can rotate through the queue forever and monopolize the worker.
        for (int remaining = retryQueue.size(); remaining > 0 && !retryQueue.isEmpty(); remaining--) {
            RetryEntry head = retryQueue.peek();
            if (head.nextRunTime > now) {
                return useful;
            }
            retryQueue.poll();
            useful = true;
            boolean done;
            try {
                done = operator.purge(head, false);
            } catch (Throwable th) {
                LOG.error().$("posting seal purge: operator threw, re-queuing [err=").$(th).I$();
                done = false;
            }
            // Refresh after the I/O so scheduling and completed timestamp
            // reflect the time purge actually took.
            now = clock.getTicks();
            if (done) {
                markCompleted(head.logRowId, now);
                head.clear();
                taskPool.push(head);
            } else {
                calculateNextRunTime(head, now);
                retryQueue.add(head);
            }
        }
        if (useful) {
            commit();
        }
        return useful;
    }

    private void recoverOpenTasks(CairoEngine engine) {
        RecordCursorFactory factory;
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            factory = compiler.query()
                    .$("SELECT * FROM \"")
                    .$(tableToken.getTableName())
                    .$("\" WHERE completed = null")
                    .compile(sqlExecutionContext)
                    .getRecordCursorFactory();
        } catch (Throwable th) {
            LOG.advisory().$("posting seal purge: recovery query failed, starting empty [err=").$(th).I$();
            return;
        }
        int succeeded = 0;
        int failed = 0;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Record rec = cursor.getRecord();
            RetryEntry entry = taskPool.pop();
            try {
                while (cursor.hasNext()) {
                    CharSequence tableDirName = rec.getSymA(TABLE_NAME_COLUMN);
                    int tableId = rec.getInt(TABLE_ID_COLUMN);
                    TableToken token = engine.getTableTokenByDirName(tableDirName);
                    if (token == null || token.getTableId() != tableId) {
                        continue;
                    }
                    String columnName = io.questdb.std.Chars.toString(rec.getSymA(COLUMN_NAME_COLUMN));
                    entry.of(
                            token,
                            columnName,
                            rec.getLong(POSTING_COLUMN_NAME_TXN_COLUMN),
                            rec.getLong(SEAL_TXN_COLUMN),
                            rec.getTimestamp(PARTITION_TIMESTAMP_COLUMN),
                            rec.getLong(PARTITION_NAME_TXN_COLUMN),
                            rec.getInt(PARTITION_BY_COLUMN),
                            rec.getInt(TIMESTAMP_TYPE_COLUMN),
                            rec.getLong(FROM_TABLE_TXN_COLUMN),
                            rec.getLong(TO_TABLE_TXN_COLUMN)
                    );
                    boolean done;
                    try {
                        done = operator.purge(entry, true);
                    } catch (Throwable th) {
                        LOG.error().$("posting seal purge: recovery purge failed [err=").$(th).I$();
                        done = false;
                    }
                    if (done) {
                        succeeded++;
                    } else {
                        failed++;
                    }
                }
            } finally {
                entry.clear();
                taskPool.push(entry);
            }
            if (succeeded + failed > 0) {
                LOG.info().$("posting seal purge: recovery done [succeeded=").$(succeeded)
                        .$(", failed=").$(failed).I$();
            }
        } catch (Throwable th) {
            LOG.error().$("posting seal purge: recovery cursor failed [err=").$(th).I$();
        } finally {
            operator.releaseTxnScoreboard();
            Misc.free(factory);
        }

        if (failed == 0 && succeeded > 0 && writer != null) {
            try {
                writer.truncate();
            } catch (Throwable th) {
                releaseLogWriter("could not truncate", th);
            }
        }
    }

    // Gives the log writer up after a log failure, and sets the reopen a retry delay ahead. The failure left the writer
    // in an unknown state, so the job marks it distressed and the pool closes it: the pool keeps a writer whose failed
    // row was the first since its last commit, see TableWriter.rollback(). The job drains and purges without the log
    // meanwhile, and marks nothing. Log failures do not count as errors: the retry schedule paces them.
    private void releaseLogWriter(CharSequence reason, Throwable cause) {
        final TableWriter releasedWriter = writer;
        writer = null;
        closeCompletedFd();
        logRetryTimestamp = clock.getTicks() + logRetryDelay;
        logRetryDelay = logRetryDelay == 0 ? LOG_RETRY_DELAY_START_MICROS : Math.min(LOG_RETRY_DELAY_MAX_MICROS, 2 * logRetryDelay);
        if (releasedWriter != null) {
            releasedWriter.markDistressed();
            Misc.free(releasedWriter, cause);
        }
        LOG.error().$("posting seal purge: log failed, purging without it until it reopens [table=").$(tableToken)
                .$(", reason=").$(reason)
                .$(", retryAt=").$ts(logRetryTimestamp)
                .$(", error=").$(cause)
                .I$();
    }

    // Reopens the log once the retry delay after a log failure has passed, and writes every queued entry back to it at
    // fresh timestamps: the rows that the job wrote before may be gone or moved, so their ids name no entry any more.
    private void reopenLogWriterIfDue() {
        if (writer != null) {
            return;
        }
        final long now = clock.getTicks();
        if (now < logRetryTimestamp) {
            return;
        }
        try {
            writer = engine.getWriter(tableToken, TableUtils.SYSTEM_WRITER_LOCK_REASON);
            logReopenTimestamp = now;
            completedWriterIndex = writer.getMetadata().getColumnIndex("completed");
            for (RetryEntry entry : retryQueue) {
                entry.scheduledAt = now;
                persistTask(entry);
                if (writer == null) {
                    // persistTask() gave the writer up
                    return;
                }
            }
            commit();
        } catch (Throwable th) {
            releaseLogWriter("could not reopen", th);
        }
    }

    @Override
    protected boolean runSerially() {
        final Lock tableDirReplaceLock = engine.getTableDirReplaceLock().readLock();
        if (!tableDirReplaceLock.tryLock()) {
            return false;
        }
        try {
            // Throttle iterations after consecutive-error overflow: skip until
            // the backoff window elapses, then allow ONE attempt. If that
            // attempt is clean, the trailing reset below brings errorCount back
            // to zero. If it errors again, the next retry slot is pushed out
            // by another window. The job is never permanently closed.
            if (errorCount >= MAX_ERRORS) {
                long now = clock.getTicks();
                if (now < nextErrorRetryAtMicros) {
                    return false;
                }
                nextErrorRetryAtMicros = now + ERROR_BACKOFF_MICROS;
            }
            int before = errorCount;
            boolean queueUseful = false;
            boolean retryUseful = false;
            try {
                queueUseful = processInQueue();
                retryUseful = processRetryQueue();
            } catch (Throwable th) {
                LOG.error().$("posting seal purge: job loop failed [err=").$(th).I$();
                errorCount++;
            }
            if (errorCount == before) {
                errorCount = 0;
                nextErrorRetryAtMicros = 0L;
            } else if (errorCount >= MAX_ERRORS && before < MAX_ERRORS) {
                // First time crossing the threshold — log once and arm the
                // throttle. We do NOT close() the job: the orphan-scan would
                // never see those rows again, and a transient I/O glitch must
                // not permanently disable cleanup.
                LOG.critical().$("posting seal purge: error count crossed threshold, throttling retries [maxErrors=").$(MAX_ERRORS)
                        .$(", backoffMicros=").$(ERROR_BACKOFF_MICROS).$(']').$();
                nextErrorRetryAtMicros = clock.getTicks() + ERROR_BACKOFF_MICROS;
            }
            return queueUseful || retryUseful;
        } finally {
            operator.releaseTxnScoreboard();
            tableDirReplaceLock.unlock();
        }
    }

    static final class RetryEntry extends PostingSealPurgeTask {
        long logRowId = -1;
        long nextRunTime;
        long retryDelay;
        long scheduledAt;

        @Override
        public void clear() {
            super.clear();
            logRowId = -1;
            nextRunTime = 0L;
            retryDelay = 0L;
            scheduledAt = 0L;
        }

        void copyFrom(PostingSealPurgeTask src, long scheduledAt, long retryDelay, long nextRunTime) {
            this.scheduledAt = scheduledAt;
            this.retryDelay = retryDelay;
            this.nextRunTime = nextRunTime;
            of(
                    src.getTableToken(),
                    src.getIndexColumnName(),
                    src.getPostingColumnNameTxn(),
                    src.getSealTxn(),
                    src.getPartitionTimestamp(),
                    src.getPartitionNameTxn(),
                    src.getPartitionBy(),
                    src.getTimestampType(),
                    src.getFromTableTxn(),
                    src.getToTableTxn()
            );
        }
    }
}
