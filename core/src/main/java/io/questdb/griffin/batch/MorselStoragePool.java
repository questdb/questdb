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

package io.questdb.griffin.batch;

import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import org.jetbrains.annotations.Nullable;

/**
 * The storages of the windows or morsels of a reader of a {@link MorselScan}, which it keeps for its later windows and
 * executions, so that it builds a storage only when it holds more at once than ever before. A storage whose last batch
 * released it returns to the pool on the thread that released it, see {@link #recycle}: it stays warm, keeping the
 * memory of its window for a later window of the execution, while the execution keeps memory, the storage is of the
 * open execution and the warm storages fit the window budget; any other frees its memory and stays spare. The end of the
 * execution frees the memory of the warm storages and makes every storage forget the execution, see {@link #release}:
 * between executions the pool keeps storages that hold no memory.
 */
final class MorselStoragePool<S extends PooledStorage> {
    // builds a storage when the pool keeps none to take
    private final ObjectFactory<S> factory;
    private final ObjList<S> spareStorages = new ObjList<>();
    private final ObjList<S> warmStorages = new ObjList<>();
    // the storages the execution took when the pool kept none, which the pool built
    private long builtStorages;
    // the memory the warm storages keep at most, the window budget of the execution
    private long byteLimit;
    // the storages the execution took without the memory of an earlier window
    private long freshStorages;
    // the execution the pool serves, which each storage it hands out takes, see PooledStorage#generation
    private int generation;
    // whether a storage the open execution releases keeps the memory of its window for a later one
    private boolean isKeepingMemory;
    private boolean isOpen;
    // the tracker of the open execution, which a released storage compares its own with
    private @Nullable MemoryTracker tracker;
    private long warmBytes;

    MorselStoragePool(ObjectFactory<S> factory) {
        this.factory = factory;
    }

    /**
     * Frees the memory of the warm storages, as the execution keeps no memory for later windows any more.
     */
    synchronized @Nullable Throwable freeWarm(@Nullable Throwable failure) {
        isKeepingMemory = false;
        for (int i = 0, n = warmStorages.size(); i < n; i++) {
            final S warm = warmStorages.getQuick(i);
            failure = warm.clear(failure);
            spareStorages.add(warm);
        }
        warmStorages.clear();
        warmBytes = 0;
        return failure;
    }

    long getBuiltStorages() {
        return builtStorages;
    }

    long getFreshStorages() {
        return freshStorages;
    }

    /**
     * The execution keeps the memory of the storages it releases for its later windows again.
     */
    synchronized void keepMemory() {
        assert isOpen : "no execution keeps memory";
        isKeepingMemory = true;
    }

    /**
     * Begins an execution, whose memory {@code tracker} charges: the storages it releases keep their memory for its
     * later windows.
     */
    synchronized void open(@Nullable MemoryTracker tracker) {
        this.tracker = tracker;
        generation++;
        isOpen = true;
        isKeepingMemory = true;
        builtStorages = 0;
        freshStorages = 0;
    }

    /**
     * Takes back {@code released}, whose last batch has been released, on the thread that released it. A parkable
     * storage of the open execution stays warm while the execution keeps memory and the warm storages fit the window
     * budget. Any other frees its memory, that of an earlier execution while the pin or the reads that released it
     * still hold the tracker that charges it, and stays spare, forgetting its execution when that is not the open one.
     */
    @Nullable Throwable recycle(S released, @Nullable Throwable failure) {
        final MemoryTracker owner = released.tracker;
        final int ownerGeneration = released.generation;
        if (released.isParkable()) {
            final Throwable parked = released.park(null);
            if (parked == null && keepWarm(released, owner, ownerGeneration)) {
                return failure;
            }
            if (parked != null) {
                failure = Misc.foldCleanupFailure(failure, parked);
            }
        }
        return keepSpare(released, owner, ownerGeneration, released.clear(failure));
    }

    /**
     * Ends the execution: frees the memory of the warm storages, and makes every storage the pool keeps forget the
     * execution, see {@link PooledStorage#forgetExecution}.
     */
    synchronized @Nullable Throwable release(@Nullable Throwable failure) {
        failure = freeWarm(failure);
        for (int i = 0, n = spareStorages.size(); i < n; i++) {
            failure = spareStorages.getQuick(i).forgetExecution(failure);
        }
        isOpen = false;
        tracker = null;
        return failure;
    }

    /**
     * Sets the memory the warm storages keep at most, the window budget of the execution.
     */
    synchronized void setByteLimit(long bytes) {
        byteLimit = bytes;
    }

    /**
     * Takes a storage no batch reads, of the open execution: a warm one when {@code isWarmTaken} and the pool keeps one,
     * otherwise a spare one, which keeps no memory, or one the pool builds when it keeps none. Only a warm storage is
     * not counted fresh.
     */
    synchronized S take(boolean isWarmTaken) {
        final int warmCount = warmStorages.size();
        if (isWarmTaken && warmCount > 0) {
            final S warm = warmStorages.getQuick(warmCount - 1);
            warmStorages.setPos(warmCount - 1);
            warmBytes -= warm.getKeptBytes();
            return warm;
        }
        freshStorages++;
        final int spareCount = spareStorages.size();
        final S spare;
        if (spareCount == 0) {
            builtStorages++;
            spare = factory.newInstance();
        } else {
            spare = spareStorages.getQuick(spareCount - 1);
            spareStorages.setPos(spareCount - 1);
        }
        spare.generation = generation;
        return spare;
    }

    /**
     * Whether a storage of tracker {@code owner} that the pool handed out in execution {@code ownerGeneration} is of the
     * open execution: a tracker that serves several executions does not tell them apart, and a storage whose reads
     * could not keep its tracker let go of it, see {@link IoMorselSource}.
     */
    private boolean isOfOpenExecution(@Nullable MemoryTracker owner, int ownerGeneration) {
        return isOpen && ownerGeneration == generation && owner == tracker;
    }

    private synchronized boolean keepWarm(S warm, @Nullable MemoryTracker owner, int ownerGeneration) {
        final long bytes = warm.getKeptBytes();
        if (isKeepingMemory && isOfOpenExecution(owner, ownerGeneration) && warmBytes + bytes <= byteLimit) {
            warmBytes += bytes;
            warmStorages.add(warm);
            return true;
        }
        return false;
    }

    private synchronized @Nullable Throwable keepSpare(S spare, @Nullable MemoryTracker owner, int ownerGeneration, @Nullable Throwable failure) {
        if (!isOfOpenExecution(owner, ownerGeneration)) {
            failure = spare.forgetExecution(failure);
        }
        spareStorages.add(spare);
        return failure;
    }
}
