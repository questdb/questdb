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

package io.questdb.cairo.wal;

import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.TableToken;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;

/**
 * Fans out WAL events to a primary listener and to a dynamic list of additional
 * listeners. The primary listener fills the engine's single-listener slot, see
 * {@link io.questdb.cairo.CairoEngine#setWalListener(WalListener)}: replacing it is
 * a single volatile write, so a commit thread delivers each event to exactly one of
 * the old and the new primary. The primary receives each event before the
 * additional listeners.
 * <p>
 * Additional listeners come and go via {@link #add(WalListener)} and
 * {@link #remove(WalListener)}. Iteration on the hot path (commit thread) reads a
 * volatile snapshot. Add/remove rebuild the snapshot under a monitor and publish
 * atomically, so callbacks never see a torn list.
 * <p>
 * Listeners must execute quickly and must not block on I/O or long-running work,
 * since callbacks fire on the WAL writer's commit thread.
 */
public class CompositeWalListener implements WalListener {
    private final Object writeLock = new Object();
    private volatile ObjList<WalListener> listeners = new ObjList<>(0);
    private volatile @NotNull WalListener primary = DefaultWalListener.INSTANCE;

    public void add(@NotNull WalListener listener) {
        synchronized (writeLock) {
            ObjList<WalListener> snapshot = listeners;
            for (int i = 0, n = snapshot.size(); i < n; i++) {
                if (snapshot.getQuick(i) == listener) {
                    return;
                }
            }
            ObjList<WalListener> next = new ObjList<>(snapshot.size() + 1);
            for (int i = 0, n = snapshot.size(); i < n; i++) {
                next.add(snapshot.getQuick(i));
            }
            next.add(listener);
            listeners = next;
        }
    }

    @Override
    public void dataTxnCommitted(TableToken tableToken, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
        primary.dataTxnCommitted(tableToken, txn, timestamp, walId, segmentId, segmentTxn);
        ObjList<WalListener> snapshot = listeners;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            snapshot.getQuick(i).dataTxnCommitted(tableToken, txn, timestamp, walId, segmentId, segmentTxn);
        }
    }

    public @NotNull WalListener getPrimary() {
        return primary;
    }

    /**
     * Whether no additional listener is registered. The primary listener does not count.
     */
    public boolean isEmpty() {
        return listeners.size() == 0;
    }

    @Override
    public void nonDataTxnCommitted(TableToken tableToken, long txn, long timestamp) {
        primary.nonDataTxnCommitted(tableToken, txn, timestamp);
        ObjList<WalListener> snapshot = listeners;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            snapshot.getQuick(i).nonDataTxnCommitted(tableToken, txn, timestamp);
        }
    }

    public void remove(@NotNull WalListener listener) {
        synchronized (writeLock) {
            ObjList<WalListener> snapshot = listeners;
            int idx = -1;
            for (int i = 0, n = snapshot.size(); i < n; i++) {
                if (snapshot.getQuick(i) == listener) {
                    idx = i;
                    break;
                }
            }
            if (idx < 0) {
                return;
            }
            ObjList<WalListener> next = new ObjList<>(snapshot.size() - 1);
            for (int i = 0, n = snapshot.size(); i < n; i++) {
                if (i != idx) {
                    next.add(snapshot.getQuick(i));
                }
            }
            listeners = next;
        }
    }

    @Override
    public void segmentClosed(final TableToken tableToken, long txn, int walId, int segmentId) {
        primary.segmentClosed(tableToken, txn, walId, segmentId);
        ObjList<WalListener> snapshot = listeners;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            snapshot.getQuick(i).segmentClosed(tableToken, txn, walId, segmentId);
        }
    }

    /**
     * Replaces the primary listener. Additional listeners stay registered.
     */
    public void setPrimary(@NotNull WalListener primary) {
        this.primary = primary;
    }

    /**
     * The number of additional listeners. The primary listener does not count.
     */
    public int size() {
        return listeners.size();
    }

    @Override
    public void tableCreated(TableToken tableToken, long timestamp) {
        primary.tableCreated(tableToken, timestamp);
        ObjList<WalListener> snapshot = listeners;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            snapshot.getQuick(i).tableCreated(tableToken, timestamp);
        }
    }

    @Override
    public void tableDropped(TableToken tableToken, long txn, long timestamp) {
        primary.tableDropped(tableToken, txn, timestamp);
        ObjList<WalListener> snapshot = listeners;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            snapshot.getQuick(i).tableDropped(tableToken, txn, timestamp);
        }
    }

    @Override
    public void tableRenamed(TableToken tableToken, long txn, long timestamp, TableToken oldTableToken) {
        primary.tableRenamed(tableToken, txn, timestamp, oldTableToken);
        ObjList<WalListener> snapshot = listeners;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            snapshot.getQuick(i).tableRenamed(tableToken, txn, timestamp, oldTableToken);
        }
    }

    @Override
    public void tableSuspendedOnApplyFailure(TableToken tableToken, ErrorTag errorTag, CharSequence errorMessage) {
        primary.tableSuspendedOnApplyFailure(tableToken, errorTag, errorMessage);
        ObjList<WalListener> snapshot = listeners;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            snapshot.getQuick(i).tableSuspendedOnApplyFailure(tableToken, errorTag, errorMessage);
        }
    }

    @Override
    public void walClosed(TableToken tableToken, long txn, int walId) {
        primary.walClosed(tableToken, txn, walId);
        ObjList<WalListener> snapshot = listeners;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            snapshot.getQuick(i).walClosed(tableToken, txn, walId);
        }
    }
}
