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

package io.questdb.network;

import io.questdb.std.LongIntHashMap;
import io.questdb.std.Misc;

public class IODispatcherWindows<C extends IOContext<C>> extends AbstractIODispatcher<C> {
    private final LongIntHashMap fds = new LongIntHashMap();
    private final FDSet readFdSet;
    private final SelectFacade sf;
    private final FDSet writeFdSet;
    private boolean listenerRegistered;

    public IODispatcherWindows(
            IODispatcherConfiguration configuration,
            IOContextFactory<C> ioContextFactory,
            boolean isPortShared
    ) {
        super(configuration, ioContextFactory, isPortShared);
        this.sf = configuration.getSelectFacade();
        this.readFdSet = new FDSet(configuration.getEventCapacity());
        this.writeFdSet = new FDSet(configuration.getEventCapacity());
        readFdSet.add(serverFd);
        readFdSet.setCount(1);
        writeFdSet.setCount(0);
        listenerRegistered = true;
    }

    @Override
    public void close() {
        super.close();
        Misc.free(readFdSet);
        Misc.free(writeFdSet);
        LOG.info().$("closed").$();
    }

    private boolean processRegistrations(long timestamp) {
        long cursor;
        boolean useful = false;
        while ((cursor = interestSubSeq.next()) > -1) {
            final IOEvent<C> evt = interestQueue.get(cursor);
            final C context = evt.context;
            int operation = evt.operation;
            if (evt.deferredRepublish) {
                evt.deferredRepublish = false;
                interestSubSeq.done(cursor);
                publishOperation(operation, context);
                useful = true;
                continue;
            }
            final long srcOpId = context.getAndResetHeartbeatId();

            final long opId = nextOpId();
            final long fd = context.getFd();

            interestSubSeq.done(cursor);
            if (operation == IOOperation.HEARTBEAT) {
                assert srcOpId != -1;

                int heartbeatRow = pendingHeartbeats.binarySearch(srcOpId, OPM_ID);
                if (heartbeatRow < 0) {
                    LOG.info().$("could not find heartbeat, connection must be already closed [fd=").$(fd)
                            .$(", srcId=").$(srcOpId)
                            .I$();
                    continue;
                } else {
                    operation = (int) pendingHeartbeats.get(heartbeatRow, OPM_OPERATION);

                    LOG.debug().$("processing heartbeat registration [fd=").$(fd)
                            .$(", op=").$(operation)
                            .$(", srcId=").$(srcOpId)
                            .$(", id=").$(opId)
                            .I$();

                    int r = pending.addRow();
                    pending.set(r, OPM_CREATE_TIMESTAMP, pendingHeartbeats.get(heartbeatRow, OPM_CREATE_TIMESTAMP));
                    pending.set(r, OPM_HEARTBEAT_TIMESTAMP, timestamp);
                    pending.set(r, OPM_FD, fd);
                    pending.set(r, OPM_ID, opId);
                    pending.set(r, OPM_OPERATION, operation);
                    pending.set(r, context);

                    pendingHeartbeats.deleteRow(heartbeatRow);
                }
            } else {
                if (operation == IOOperation.READ && context.getSocket().isMorePlaintextBuffered()) {
                    publishOperation(IOOperation.READ, context);
                    continue;
                }

                // Dedupe by fd: see IODispatcherLinux.processRegistrations for
                // the full motivation. Windows's select-FDSet is content-
                // addressable so the Linux opId-overwrite race manifests
                // here as double-publish on the same fd; the fix is the
                // same shape - dedupe to one pending row per fd and treat
                // OPM_OPERATION as a bitmask.
                int existingRow = findPendingRowByFd(fd);
                if (existingRow >= 0) {
                    int existingMask = (int) pending.get(existingRow, OPM_OPERATION);
                    int combinedMask = existingMask | operation;
                    pending.set(existingRow, OPM_OPERATION, combinedMask);
                    pending.set(existingRow, OPM_HEARTBEAT_TIMESTAMP, timestamp);
                    LOG.debug().$("merging registration [fd=").$(fd)
                            .$(", existingMask=").$(existingMask)
                            .$(", addedOp=").$(operation)
                            .$(", combinedMask=").$(combinedMask)
                            .I$();
                    useful = true;
                    continue;
                }

                LOG.debug().$("processing registration [fd=").$(fd)
                        .$(", op=").$(operation)
                        .$(", id=").$(opId)
                        .I$();

                int r = pending.addRow();
                pending.set(r, OPM_CREATE_TIMESTAMP, timestamp);
                pending.set(r, OPM_HEARTBEAT_TIMESTAMP, timestamp);
                pending.set(r, OPM_FD, context.getFd());
                pending.set(r, OPM_ID, opId);
                pending.set(r, OPM_OPERATION, operation);
                pending.set(r, context);
            }
            useful = true;
        }
        return useful;
    }

    /**
     * Linear scan for a pending row whose {@code OPM_FD} matches. Returns
     * the row index, or -1 when no row exists for this fd. See
     * IODispatcherLinux for the full rationale.
     */
    private int findPendingRowByFd(long fd) {
        for (int i = 0, n = pending.size(); i < n; i++) {
            if (pending.get(i, OPM_FD) == fd) {
                return i;
            }
        }
        return -1;
    }

    private void queryFdSets(long timestamp) {
        // collect reads into hash map
        for (int i = 0, n = readFdSet.getCount(); i < n; i++) {
            final long fd = readFdSet.get(i);
            if (fd == serverFd) {
                accept(timestamp);
            } else {
                fds.put(fd, SelectAccessor.FD_READ);
            }
        }

        // collect writes into hash map
        for (int i = 0, n = writeFdSet.getCount(); i < n; i++) {
            final long fd = writeFdSet.get(i);
            final int index = fds.keyIndex(fd);
            if (fds.valueAt(index) == -1) {
                fds.putAt(index, fd, SelectAccessor.FD_WRITE);
            } else {
                fds.putAt(index, fd, SelectAccessor.FD_READ | SelectAccessor.FD_WRITE);
            }
        }
    }

    @Override
    protected void pendingAdded(int index) {
        pending.set(index, OPM_OPERATION, initialBias == IODispatcherConfiguration.BIAS_READ ? IOOperation.READ : IOOperation.WRITE);
    }

    @Override
    protected void registerListenerFd() {
        listenerRegistered = true;
    }

    @Override
    protected boolean runSerially() {
        final long timestamp = clock.getTicks();
        boolean useful = processDisconnects(timestamp);

        int count;
        if (readFdSet.getCount() > 0 || writeFdSet.getCount() > 0) {
            count = sf.select(readFdSet.address(), writeFdSet.address(), 0, 0);
            if (count < 0) {
                LOG.error().$("select failure [err=").$(nf.errno()).I$();
                return useful;
            }
        } else {
            count = 0;
        }

        fds.clear();
        int watermark = pending.size();
        // collect reads into hash map
        if (count > 0) {
            queryFdSets(timestamp);
            useful = true;
        }

        // process returned fds
        useful |= processRegistrations(timestamp);

        // re-arm select() fds
        int readFdCount = 0;
        int writeFdCount = 0;
        readFdSet.clear();
        writeFdSet.clear();
        long deadline = timestamp - idleConnectionTimeout;
        final long heartbeatTimestamp = timestamp - heartbeatIntervalMs;
        for (int i = 0, n = pending.size(); i < n; ) {
            final C context = pending.get(i);

            final long fd = pending.get(i, OPM_FD);
            final int newOp = fds.get(fd);
            assert fd != serverFd;

            if (newOp == -1) {
                // new operation case

                // check if the connection was idle for too long
                if (pending.get(i, OPM_CREATE_TIMESTAMP) < deadline) {
                    doDisconnect(context, DISCONNECT_SRC_IDLE);
                    pending.deleteRow(i);
                    n--;
                    if (i < watermark) {
                        watermark--;
                    }
                    useful = true;
                    continue;
                }

                // check if we have heartbeats to be sent
                if (i < watermark && pending.get(i, OPM_HEARTBEAT_TIMESTAMP) < heartbeatTimestamp) {
                    final long opId = pending.get(i, OPM_ID);
                    context.setHeartbeatId(opId);
                    publishOperation(IOOperation.HEARTBEAT, context);

                    int r = pendingHeartbeats.addRow();
                    pendingHeartbeats.set(r, OPM_CREATE_TIMESTAMP, pending.get(i, OPM_CREATE_TIMESTAMP));
                    pendingHeartbeats.set(r, OPM_FD, fd);
                    pendingHeartbeats.set(r, OPM_ID, opId);
                    pendingHeartbeats.set(r, OPM_OPERATION, pending.get(i, OPM_OPERATION));
                    pendingHeartbeats.set(r, context);

                    pending.deleteRow(i);
                    n--;
                    watermark--;
                    useful = true;
                } else {
                    int operationMask = (int) pending.get(i, OPM_OPERATION);
                    i++;

                    if ((operationMask & IOOperation.READ) != 0 || context.getSocket().wantsTlsRead()) {
                        readFdSet.add(fd);
                        readFdCount++;
                    }
                    if ((operationMask & IOOperation.WRITE) != 0 || context.getSocket().wantsTlsWrite()) {
                        writeFdSet.add(fd);
                        writeFdCount++;
                    }
                }
            } else {
                // select()'ed operation case

                // we got a (potentially requested) event
                useful = true;

                // OPM_OPERATION is a bitmask of armed ops (READ / WRITE)
                // accumulated by processRegistrations's dedupe-by-fd path.
                final int requestedMask = (int) pending.get(i, OPM_OPERATION);
                final boolean readyForWrite = (newOp & SelectAccessor.FD_WRITE) > 0;
                final boolean readyForRead = (newOp & SelectAccessor.FD_READ) > 0;

                boolean writeReady = (requestedMask & IOOperation.WRITE) != 0 && readyForWrite;
                boolean readReady = (requestedMask & IOOperation.READ) != 0 && readyForRead;

                if (writeReady || readReady) {
                    int primaryOp = writeReady ? IOOperation.WRITE : IOOperation.READ;
                    if (context.getSocket().tlsIO(tlsIOFlags(primaryOp, readyForRead, readyForWrite)) < 0) {
                        doDisconnect(context, DISCONNECT_SRC_TLS_ERROR);
                        pending.deleteRow(i);
                        n--;
                        watermark--;
                        continue;
                    }
                    int satisfiedMask = 0;
                    if (writeReady) {
                        publishOperation(IOOperation.WRITE, context);
                        satisfiedMask |= IOOperation.WRITE;
                    }
                    if (readReady) {
                        publishOperation(IOOperation.READ, context);
                        satisfiedMask |= IOOperation.READ;
                    }
                    int remainingMask = requestedMask & ~satisfiedMask;
                    if (remainingMask == 0) {
                        pending.deleteRow(i);
                        n--;
                        watermark--;
                    } else {
                        // Some armed ops still pending; keep the row and
                        // re-arm select for what's left.
                        pending.set(i, OPM_OPERATION, remainingMask);
                        if ((remainingMask & IOOperation.READ) != 0 || context.getSocket().wantsTlsRead()) {
                            readFdSet.add(fd);
                            readFdCount++;
                        }
                        if ((remainingMask & IOOperation.WRITE) != 0 || context.getSocket().wantsTlsWrite()) {
                            writeFdSet.add(fd);
                            writeFdCount++;
                        }
                        i++; // advance past this row, keep iterating
                    }
                } else {
                    // It's something different from the requested operations.
                    if (context.getSocket().tlsIO(tlsIOFlags(readyForRead, readyForWrite)) < 0) {
                        doDisconnect(context, DISCONNECT_SRC_TLS_ERROR);
                        pending.deleteRow(i);
                        n--;
                        watermark--;
                        continue;
                    }
                    // Now we need to re-arm poll for the full requested mask.
                    if ((requestedMask & IOOperation.READ) != 0 || context.getSocket().wantsTlsRead()) {
                        readFdSet.add(fd);
                        readFdCount++;
                    }
                    if ((requestedMask & IOOperation.WRITE) != 0 || context.getSocket().wantsTlsWrite()) {
                        writeFdSet.add(fd);
                        writeFdCount++;
                    }
                    i++; // now skip to the next operation
                }
            }
        }

        if (listenerRegistered) {
            assert serverFd >= 0;
            readFdSet.add(serverFd);
            readFdCount++;
        }

        readFdSet.setCount(readFdCount);
        writeFdSet.setCount(writeFdCount);
        return useful;
    }

    @Override
    protected void unregisterListenerFd() {
        listenerRegistered = false;
    }
}
