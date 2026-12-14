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

package io.questdb.cutlass.line.tcp;

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.IODispatcher;
import io.questdb.network.IOOperation;
import io.questdb.network.IORequestProcessor;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Pool;
import io.questdb.std.Utf8StringObjHashMap;
import io.questdb.std.WeakClosableObjectPool;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.NotNull;

import static io.questdb.network.IODispatcher.DISCONNECT_REASON_RETRY_FAILED;
import static io.questdb.network.IODispatcher.DISCONNECT_REASON_UNKNOWN_OPERATION;

class LineTcpNetworkIOJob implements NetworkIOJob {
    private static final int IO_DONE = 0;
    private static final int IO_QUEUE_FULL = 1;
    private static final int IO_TABLE_BUSY = 2;
    private final static Log LOG = LogFactory.getLog(LineTcpNetworkIOJob.class);
    private static final long TABLE_BUSY_RETRY_DELAY_MS = 2;
    private final ObjList<LineTcpConnectionContext> deferredContexts = new ObjList<>();
    private final LongList deferredRetryAfterMillis = new LongList();
    private final IODispatcher<LineTcpConnectionContext> dispatcher;
    private final long maintenanceInterval;
    private final MillisecondClock millisecondClock;
    private final LineTcpMeasurementScheduler scheduler;
    private final Utf8StringObjHashMap<TableUpdateDetails> tableUpdateDetailsUtf8 = new Utf8StringObjHashMap<>();
    private final WeakClosableObjectPool<SymbolCache> unusedSymbolCaches;
    private final int workerId;
    // Context blocked on LineTcpMeasurementScheduler queue
    private LineTcpConnectionContext busyContext = null;
    private final IORequestProcessor<LineTcpConnectionContext> onRequest = this::onRequest;
    private long deferredCloseRetryAfterMillis;
    private long maintenanceJobDeadline;

    LineTcpNetworkIOJob(
            LineTcpReceiverConfiguration configuration,
            LineTcpMeasurementScheduler scheduler,
            IODispatcher<LineTcpConnectionContext> dispatcher,
            int workerId
    ) {
        try {
            this.millisecondClock = configuration.getMillisecondClock();
            this.maintenanceInterval = configuration.getMaintenanceInterval();
            this.scheduler = scheduler;
            this.maintenanceJobDeadline = millisecondClock.getTicks() + maintenanceInterval;
            this.dispatcher = dispatcher;
            this.workerId = workerId;
            this.unusedSymbolCaches = new WeakClosableObjectPool<>(() -> new SymbolCache(configuration), 10, true);
        } catch (Throwable t) {
            close();
            throw t;
        }
    }

    @Override
    public void addTableUpdateDetails(Utf8String tableNameUtf8, TableUpdateDetails tableUpdateDetails) {
        tableUpdateDetailsUtf8.put(tableNameUtf8, tableUpdateDetails);
        tableUpdateDetails.addReference(workerId);
    }

    @Override
    public void close() {
        if (busyContext != null) {
            dispatcher.disconnect(busyContext, DISCONNECT_REASON_RETRY_FAILED);
            busyContext = null;
        }
        for (int i = deferredContexts.size() - 1; i >= 0; i--) {
            dispatcher.disconnect(deferredContexts.getQuick(i), DISCONNECT_REASON_RETRY_FAILED);
        }
        deferredContexts.clear();
        deferredRetryAfterMillis.clear();
        Misc.free(unusedSymbolCaches);
    }

    @Override
    public TableUpdateDetails getLocalTableDetails(DirectUtf8Sequence tableNameUtf8) {
        return tableUpdateDetailsUtf8.get(tableNameUtf8);
    }

    @Override
    public Pool<SymbolCache> getSymbolCachePool() {
        return unusedSymbolCaches;
    }

    @Override
    public int getWorkerId() {
        return workerId;
    }

    @Override
    public void releaseWalTableDetails() {
        scheduler.releaseWalTableDetails(tableUpdateDetailsUtf8);
    }

    @Override
    public boolean run(@NotNull WorkerContext workerContext) {
        // This job ignores workerContext.carrierId(): legacy ILP scratch
        // (TableUpdateDetails.localDetailsArray) is keyed by the pool-local writer
        // slot baked into this.workerId at construction time, so all routing and
        // array-indexing below uses this.workerId.
        boolean busy = false;
        if (busyContext != null) {
            final int res = handleIO(busyContext, dispatcher);
            if (res == IO_QUEUE_FULL) {
                // queue is still full
                return true;
            }
            if (res == IO_TABLE_BUSY) {
                deferredContexts.add(busyContext);
                deferredRetryAfterMillis.add(millisecondClock.getTicks() + TABLE_BUSY_RETRY_DELAY_MS);
            } else {
                LOG.debug().$("context is no longer waiting on a full queue [fd=").$(busyContext.getFd()).$(']').$();
                busy = true;
            }
            busyContext = null;
        }

        if (deferredContexts.size() > 0) {
            final long now = millisecondClock.getTicks();
            for (int i = deferredContexts.size() - 1; i >= 0; i--) {
                if (now >= deferredRetryAfterMillis.getQuick(i)) {
                    final LineTcpConnectionContext deferred = deferredContexts.getQuick(i);
                    final int res = handleIO(deferred, dispatcher);
                    if (res == IO_DONE) {
                        deferredContexts.remove(i);
                        deferredRetryAfterMillis.removeIndex(i);
                        busy = true;
                    } else if (res == IO_QUEUE_FULL) {
                        deferredContexts.remove(i);
                        deferredRetryAfterMillis.removeIndex(i);
                        busyContext = deferred;
                        return true;
                    } else {
                        deferredRetryAfterMillis.setQuick(i, now + TABLE_BUSY_RETRY_DELAY_MS);
                    }
                }
            }
        }

        if (dispatcher.processIOQueue(onRequest)) {
            busy = true;
        }

        final long millis = millisecondClock.getTicks();
        if (scheduler.hasDeferredClosingWalTuds() && millis >= deferredCloseRetryAfterMillis) {
            busy = scheduler.drainDeferredClosingWalTuds() || busy;
            deferredCloseRetryAfterMillis = millis + TABLE_BUSY_RETRY_DELAY_MS;
        }
        if (millis > maintenanceJobDeadline) {
            busy = scheduler.doMaintenance(tableUpdateDetailsUtf8, workerId, millis) || busy;
            if (!busy) {
                maintenanceJobDeadline = millis + maintenanceInterval;
            }
        }

        return busy;
    }

    private int handleIO(LineTcpConnectionContext context, IODispatcher<LineTcpConnectionContext> dispatcher) {
        if (!context.invalid()) {
            switch (context.handleIO(this)) {
                case NEEDS_READ:
                    dispatcher.registerChannel(context, IOOperation.READ);
                    return IO_DONE;
                case NEEDS_WRITE:
                    dispatcher.registerChannel(context, IOOperation.WRITE);
                    return IO_DONE;
                case QUEUE_FULL:
                    return IO_QUEUE_FULL;
                case TABLE_BUSY:
                    return IO_TABLE_BUSY;
                case NEEDS_DISCONNECT:
                    dispatcher.disconnect(context, DISCONNECT_REASON_UNKNOWN_OPERATION);
                    return IO_DONE;
            }
        }
        return IO_DONE;
    }

    private boolean onRequest(int operation, LineTcpConnectionContext context, IODispatcher<LineTcpConnectionContext> dispatcher) {
        if (operation == IOOperation.HEARTBEAT) {
            context.doMaintenance(millisecondClock.getTicks());
            dispatcher.registerChannel(context, IOOperation.HEARTBEAT);
            return false;
        }
        final int res = handleIO(context, dispatcher);
        if (res == IO_QUEUE_FULL) {
            busyContext = context;
            LOG.debug().$("context is waiting on a full queue [fd=").$(context.getFd()).$(']').$();
            return false;
        }
        if (res == IO_TABLE_BUSY) {
            deferredContexts.add(context);
            deferredRetryAfterMillis.add(millisecondClock.getTicks() + TABLE_BUSY_RETRY_DELAY_MS);
            return true;
        }
        return true;
    }
}
