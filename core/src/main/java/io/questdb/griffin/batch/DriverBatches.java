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

import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Owns one {@link NativeBatch} per driver and a reusable {@link KeptBlock} array of widest
 * {@code SYMBOL} dictionary addresses across active drivers for blocking operators that collect
 * rows on multiple drivers before combining them in rounds.
 */
public final class DriverBatches implements QuietCloseable {
    // by driver, null for one that no execution opened yet
    private final ObjList<NativeBatch> batches;
    private final KeptBlock dictionaries;
    private final @Nullable IntHashSet dictionaryColumns;
    private final boolean hasLocators;
    private final @Nullable ExecutionMemory memory;
    private final RecordMetadata metadata;
    private int openCount;
    private @Nullable MemoryTracker tracker;

    public DriverBatches(RecordMetadata metadata, int driverCount, @Nullable ExecutionMemory memory) {
        this(metadata, null, false, driverCount, memory);
    }

    public DriverBatches(RecordMetadata metadata, boolean hasLocators, int driverCount, @Nullable ExecutionMemory memory) {
        this(metadata, null, hasLocators, driverCount, memory);
    }

    public DriverBatches(RecordMetadata metadata, @Nullable IntHashSet dictionaryColumns, int driverCount, @Nullable ExecutionMemory memory) {
        this(metadata, dictionaryColumns, false, driverCount, memory);
    }

    private DriverBatches(
            RecordMetadata metadata,
            @Nullable IntHashSet dictionaryColumns,
            boolean hasLocators,
            int driverCount,
            @Nullable ExecutionMemory memory
    ) {
        this.metadata = metadata;
        this.dictionaryColumns = dictionaryColumns;
        this.hasLocators = hasLocators;
        this.memory = memory;
        this.dictionaries = new KeptBlock(memory);
        this.batches = new ObjList<>(driverCount);
        batches.setPos(driverCount);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, dictionaries);
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, batches));
    }

    /**
     * Allocates or reuses native space for {@code count} dictionary address entries and returns its base address.
     */
    public long allocateDictionaries(int count) {
        return dictionaries.get(Math.max((long) count * Long.BYTES, 1), tracker);
    }

    /**
     * Populates the dictionary address array for columns {@code 0..columnCount-1} with the widest
     * dictionary seen by any open driver and returns its address.
     */
    public long describeDictionaries(int columnCount) {
        final long address = allocateDictionaries(columnCount);
        for (int i = 0; i < columnCount; i++) {
            Unsafe.putLong(address + (long) i * Long.BYTES, widestDictionary(i));
        }
        return address;
    }

    /**
     * The batches of {@code driver}, which exist from the first execution on that {@link #open opens} them. Before it, the
     * thread that builds or opens the execution makes them here.
     */
    public NativeBatch get(int driver) {
        NativeBatch batch = batches.getQuick(driver);
        if (batch == null) {
            final ExecutionMemory driverMemory = driver == 0 ? memory : null;
            batch = dictionaryColumns != null
                    ? new NativeBatch(metadata, dictionaryColumns, driverMemory)
                    : new NativeBatch(metadata, hasLocators, driverMemory);
            batches.setQuick(driver, batch);
        }
        return batch;
    }

    public long getDictionariesAddress() {
        return dictionaries.getAddress();
    }

    public void open(@Nullable MemoryTracker tracker) {
        open(tracker, batches.size());
    }

    public void open(@Nullable MemoryTracker tracker, int driverCount) {
        assert openCount == 0 : "DriverBatches opened without releasing previous execution";
        assert driverCount >= 0 && driverCount <= batches.size();
        this.tracker = tracker;
        for (int i = 0; i < driverCount; i++) {
            get(i).open(tracker);
            openCount = i + 1;
        }
    }

    public @Nullable Throwable release(@Nullable Throwable failure) {
        dictionaries.release();
        for (int i = 0; i < openCount; i++) {
            failure = batches.getQuick(i).release(failure);
        }
        openCount = 0;
        tracker = null;
        return failure;
    }

    public int size() {
        return batches.size();
    }

    /**
     * Returns the dictionary description for {@code column} with the most keys across all open drivers,
     * or 0 when no open driver described a dictionary for that column.
     */
    public long widestDictionary(int column) {
        long widest = 0;
        for (int i = 0; i < openCount; i++) {
            widest = NativeDictionary.wider(widest, batches.getQuick(i).getDictionary(column));
        }
        return widest;
    }
}
