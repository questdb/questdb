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

import io.questdb.PropertyKey;
import io.questdb.cairo.AlterTableContextException;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.AsyncWriterCommand;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.griffin.QueryFutureUpdateListener;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlTimeoutException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.FanOut;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SCSequence;
import io.questdb.std.AbstractSelfReturningObject;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.WeakSelfReturningObjectPool;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.tasks.TableWriterTask;

import static io.questdb.cairo.sql.AsyncWriterCommand.Error.OK;
import static io.questdb.cairo.sql.AsyncWriterCommand.Error.READER_OUT_OF_DATE;
import static io.questdb.tasks.TableWriterTask.TSK_BEGIN;
import static io.questdb.tasks.TableWriterTask.TSK_COMPLETE;

class OperationFutureImpl extends AbstractSelfReturningObject<OperationFutureImpl> implements OperationFuture {
    private static final Log LOG = LogFactory.getLog(OperationFutureImpl.class);
    private final CairoEngine engine;
    private long affectedRowsCount;
    private AsyncWriterCommand asyncWriterCommand;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private boolean closing;
    private long correlationId;
    private long deltaSwitchTxn = -1;
    private SCSequence eventSubSeq;
    private QueryFutureUpdateListener queryFutureUpdateListener;
    private int status;
    private int tableNamePositionInSql;
    private TableToken tableToken;

    OperationFutureImpl(CairoEngine engine, WeakSelfReturningObjectPool<OperationFutureImpl> pool) {
        super(pool);
        this.engine = engine;
    }

    @Override
    public void await() throws SqlException {
        long busyWaitTimeout = engine.getConfiguration().getWriterAsyncCommandBusyWaitTimeout();
        await(busyWaitTimeout);
        if (status == QUERY_STARTED) {
            await(engine.getConfiguration().getWriterAsyncCommandMaxTimeout() - busyWaitTimeout);
        }
        if (status != QUERY_COMPLETE) {
            throw SqlTimeoutException
                    .timeout("Timeout expired on waiting for the async command execution result [instance=").put(correlationId)
                    .put(", timeout=").put(busyWaitTimeout).put("ms]");
        }
    }

    @Override
    public int await(long timeout) throws SqlException {
        return await0(timeout > 0 ? timeout : engine.getConfiguration().getWriterAsyncCommandBusyWaitTimeout());
    }

    @Override
    public void close() {
        if (eventSubSeq != null) {
            engine.getMessageBus().getTableWriterEventFanOut().remove(eventSubSeq);
            eventSubSeq = null;
        }
        correlationId = -1;
        deltaSwitchTxn = -1;
        circuitBreaker = null;
        tableToken = null;
        asyncWriterCommand = Misc.free(asyncWriterCommand);

        if (!closing) {
            closing = true;
            super.close();
            closing = false;
        }
    }

    @Override
    public long getAffectedRowsCount() {
        return affectedRowsCount;
    }

    @Override
    public int getStatus() {
        return status;
    }

    /***
     * Initializes instance of OperationFuture with the parameters to wait for the new command
     * @param eventSubSeq - event sequence used to wait for the command execution to be signaled as complete
     */
    public void of(
            AsyncWriterCommand asyncWriterCommand,
            SqlExecutionContext executionContext,
            SCSequence eventSubSeq,
            int tableNamePositionInSql,
            boolean closeOnDone
    ) throws AlterTableContextException {
        assert eventSubSeq != null : "event subscriber sequence must be provided";
        this.queryFutureUpdateListener = executionContext.getQueryFutureUpdateListener();
        this.tableNamePositionInSql = tableNamePositionInSql;
        // Set up execution wait sequence to listen to async writer events
        final FanOut writerEventFanOut = engine.getMessageBus().getTableWriterEventFanOut();
        writerEventFanOut.and(eventSubSeq);
        this.eventSubSeq = eventSubSeq;
        this.asyncWriterCommand = closeOnDone ? asyncWriterCommand : null;

        try {
            // Publish new command and get published command correlation id.
            final CharSequence cmdName = asyncWriterCommand.getCommandName();
            tableToken = asyncWriterCommand.getTableToken();
            correlationId = engine.getCommandCorrelationId();
            asyncWriterCommand.setCommandCorrelationId(correlationId);

            try (TableWriter writer = engine.getWriterOrPublishCommand(asyncWriterCommand.getTableToken(), asyncWriterCommand)) {
                if (writer != null) {
                    LOG.info()
                            .$("published SYNC writer command [name=").$(cmdName)
                            .$(",tableName=").$(tableToken)
                            .$(",instance=").$(correlationId)
                            .I$();
                    affectedRowsCount = writer.applyOutsideWal(asyncWriterCommand, true);
                    status = QUERY_COMPLETE;
                } else {
                    LOG.info()
                            .$("published ASYNC writer command [name=").$(cmdName)
                            .$(",tableName=").$(tableToken)
                            .$(",instance=").$(correlationId)
                            .I$();
                    // No need to call asyncWriterCommand.startAsync() method here since
                    // it's done when publishing to the writer queue.
                    affectedRowsCount = 0;
                    status = QUERY_NO_RESPONSE;
                }
            }

            queryFutureUpdateListener.reportStart(asyncWriterCommand.getTableToken(), correlationId);
        } catch (Throwable ex) {
            close();
            throw ex;
        }
    }

    public void ofDeltaTableSwitch(
            TableToken tableToken,
            long switchTxn,
            SqlExecutionContext executionContext,
            int tableNamePositionInSql
    ) {
        this.affectedRowsCount = 0;
        this.circuitBreaker = executionContext.getCircuitBreaker();
        this.correlationId = engine.getCommandCorrelationId();
        this.deltaSwitchTxn = switchTxn;
        this.queryFutureUpdateListener = executionContext.getQueryFutureUpdateListener();
        this.status = QUERY_STARTED;
        this.tableNamePositionInSql = tableNamePositionInSql;
        this.tableToken = tableToken;
        try {
            queryFutureUpdateListener.reportStart(tableToken, correlationId);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    private int await0(long timeout) throws SqlException {
        if (status == QUERY_COMPLETE) {
            return status;
        }
        status = Math.max(status, deltaSwitchTxn >= 0 ? awaitDeltaTableSwitch(timeout) : awaitWriterEvent(timeout));
        return status;
    }

    private int awaitDeltaTableSwitch(long timeout) throws SqlException {
        final MillisecondClock clock = engine.getConfiguration().getMillisecondClock();
        final long start = clock.getTicks();
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(tableToken);
        while (!engine.getDeltaTableCoordinator().isSwitchComplete(tableToken, deltaSwitchTxn)) {
            if (tracker.isDropped() || engine.isTableDropped(tableToken) || engine.getUpdatedTableToken(tableToken) == null) {
                throw CairoException.tableDoesNotExist(tableToken.getTableName());
            }
            if (tracker.isSuspended() || engine.isWalApplySuspended(tableToken, tracker)) {
                throw SqlException.$(tableNamePositionInSql, "Delta table switch is suspended, to finish it take the table out of ")
                        .put(PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES.getPropertyPath())
                        .put(" if it is listed there and run ALTER TABLE RESUME WAL [table=").put(tableToken.getTableName())
                        .put(", error=").put(tracker.getErrorMessage())
                        .put(']');
            }
            if (circuitBreaker != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
            }
            if (clock.getTicks() - start > timeout) {
                queryFutureUpdateListener.reportBusyWaitExpired(tableToken, correlationId);
                return QUERY_STARTED;
            }
            Os.sleep(1);
        }
        queryFutureUpdateListener.reportProgress(correlationId, QUERY_COMPLETE);
        return QUERY_COMPLETE;
    }

    private int awaitWriterEvent(long timeout) throws SqlException {
        assert eventSubSeq != null : "No sequence to wait on";
        assert correlationId > -1 : "No command id to wait for";
        assert timeout > 0;

        final MillisecondClock clock = engine.getConfiguration().getMillisecondClock();
        final long start = clock.getTicks();
        final RingQueue<TableWriterTask> tableWriterEventQueue = engine.getMessageBus().getTableWriterEventQueue();

        int status = this.status;
        while (true) {
            long seq = eventSubSeq.next();
            if (seq < 0) {
                if (seq == -1) {
                    // Queue is empty, check if the execution blocked for too long.
                    if (clock.getTicks() - start > timeout) {
                        queryFutureUpdateListener.reportBusyWaitExpired(tableToken, correlationId);
                        return status;
                    }
                } else {
                    Os.pause();
                }
                continue;
            }

            try {
                TableWriterTask event = tableWriterEventQueue.get(seq);
                int type = event.getType();
                if (event.getInstance() != correlationId || (type != TSK_BEGIN && type != TSK_COMPLETE)) {
                    LOG.info()
                            .$("writer command response received and ignored [instance=").$(event.getInstance())
                            .$(", type=").$(type)
                            .$(", expectedInstance=").$(correlationId)
                            .I$();
                    Os.pause();
                } else if (type == TSK_COMPLETE) {
                    LOG.info().$("writer command response received [instance=").$(correlationId).I$();
                    final int code = Unsafe.getInt(event.getData());
                    switch (code) {
                        case OK:
                            affectedRowsCount = Unsafe.getInt(event.getData() + Integer.BYTES);
                            queryFutureUpdateListener.reportProgress(correlationId, QUERY_COMPLETE);
                            return QUERY_COMPLETE;
                        case READER_OUT_OF_DATE:
                            throw TableReferenceOutOfDateException.of(tableToken);
                        default:
                            LOG.error().$("error writer command response [instance=").$(correlationId)
                                    .$(", errorCode=").$(code).I$();
                            final int strLen = Unsafe.getInt(event.getData() + Integer.BYTES);
                            final long strLo = event.getData() + 2L * Integer.BYTES;
                            if (strLen == 0) {
                                throw SqlException.$(tableNamePositionInSql, "statement execution failed");
                            } else {
                                throw SqlException.$(tableNamePositionInSql, strLo, strLo + 2L * strLen);
                            }
                    }
                } else {
                    status = QUERY_STARTED;
                    queryFutureUpdateListener.reportProgress(correlationId, QUERY_STARTED);
                    LOG.info().$("writer command QUERY_STARTED response received [instance=").$(correlationId).I$();
                }
            } finally {
                eventSubSeq.done(seq);
            }
        }
    }
}
