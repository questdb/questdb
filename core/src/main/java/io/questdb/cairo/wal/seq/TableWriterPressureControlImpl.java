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

package io.questdb.cairo.wal.seq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.wal.TableWriterPressureControl;
import io.questdb.std.datetime.millitime.MillisecondClock;

// Implements TableWriterPressureControl interface and regulates number of transactions and partitions
// TableWriter uses when applying wal transactions.
// See TableWriterPressureControl interface for more information.
public class TableWriterPressureControlImpl implements TableWriterPressureControl {
    private static final int PARTITION_COUNT_SCALE_DOWN_FACTOR = 4;
    private static final int PARTITION_COUNT_SCALE_UP_FACTOR = 4;
    private static final int TXN_COUNT_SCALE_DOWN_FACTOR = 4;
    private static final int TXN_COUNT_SCALE_UP_FACTOR = 1000;
    private final CairoConfiguration configuration;
    private final MillisecondClock millisecondClock;
    private long inflightBlockRowCount;
    private long inflightTxnCount;
    private long maxBlockRowCount = Integer.MAX_VALUE;
    private int maxRecordedInflightPartitions = 1;
    // positive int: holds max parallelism
    // negative int: parallelism is at its minimum, and each out-of-memory error backs off
    private int memoryPressureRegulationValue = Integer.MAX_VALUE;
    // Read cross-thread by the live-view refresh readiness guard (isReadyToProcess)
    // while the apply worker writes it, so it must be volatile for visibility.
    private volatile long walBackoffUntilEpochMs = Long.MIN_VALUE;

    public TableWriterPressureControlImpl(CairoConfiguration configuration) {
        this.configuration = configuration;
        this.millisecondClock = configuration.getMillisecondClock();
    }

    public long getMaxBlockRowCount() {
        return Math.max(1, maxBlockRowCount);
    }

    public int getMemoryPressureLevel() {
        if (memoryPressureRegulationValue == Integer.MAX_VALUE) {
            return 0;
        }
        if (memoryPressureRegulationValue < 0) {
            return 2;
        }
        return 1;
    }

    public int getMemoryPressureRegulationValue() {
        return Math.max(1, memoryPressureRegulationValue);
    }

    public boolean isReadyToProcess() {
        return getTicks() > walBackoffUntilEpochMs;
    }

    /**
     * ApplyWal2TableJob calls it once it holds the table writer, before each attempt to apply the table's
     * WAL transactions. The attempt starts with nothing in flight, so an out-of-memory error before it
     * reaches a transaction block, such as in an ALTER, finds nothing to reduce and backs off instead of
     * counting an earlier block.
     */
    public void onApplyStart() {
        inflightTxnCount = 0;
        maxRecordedInflightPartitions = 1;
    }

    @Override
    public void onBlockApplyError() {
        maxBlockRowCount = Math.max(1, inflightBlockRowCount / TXN_COUNT_SCALE_DOWN_FACTOR);
        inflightBlockRowCount = 1;
    }

    @Override
    public boolean onEnoughMemory() {
        maxRecordedInflightPartitions = 1;
        walBackoffUntilEpochMs = Long.MIN_VALUE;
        maxBlockRowCount = Math.max(maxBlockRowCount, maxBlockRowCount * TXN_COUNT_SCALE_UP_FACTOR);

        if (memoryPressureRegulationValue == Integer.MAX_VALUE) {
            // already at max parallelism, can't go more optimistic
            return false;
        }
        if (memoryPressureRegulationValue < 0) {
            // was in backoff, go back to parallelism = 1
            memoryPressureRegulationValue = 1;
            return true;
        }
        if (configuration.getRandom().nextInt(4) == 0) {
            memoryPressureRegulationValue = (int) Math.min(
                    Integer.MAX_VALUE,
                    (long) memoryPressureRegulationValue * PARTITION_COUNT_SCALE_UP_FACTOR
            );
        }
        return true;
    }

    /**
     * Applies an anti-OOM measure. While the failed apply ran several partitions or a block of
     * several transactions, it reduces them and leaves the table ready, so the apply retries at once.
     * Otherwise nothing is left to reduce: it backs off for a random delay, during which
     * {@link #isReadyToProcess()} returns false and the apply job suspends the table. It backs off
     * after every later out-of-memory error at that level too, so the table is suspended again each
     * time, until a successful apply calls {@link #onEnoughMemory()}. ApplyWal2TableJob calls it before it
     * returns the table writer, so the in-flight counts it reads are those of the failed apply.
     */
    @Override
    public void onOutOfMemory() {
        long inflightRows = inflightBlockRowCount;
        inflightBlockRowCount = maxBlockRowCount = Math.max(1, inflightRows / TXN_COUNT_SCALE_DOWN_FACTOR);

        if (maxRecordedInflightPartitions == 1 && inflightTxnCount <= 1) {
            // There was no parallelism and no multi transaction block. Reporting the table ready here
            // would make the apply job retry it in a loop with no backoff and never suspend it.
            backOff();
            return;
        }
        // Limit parallelism but keep at least one partition available for the retry.
        walBackoffUntilEpochMs = Long.MIN_VALUE;
        memoryPressureRegulationValue = Math.max(1, maxRecordedInflightPartitions / PARTITION_COUNT_SCALE_DOWN_FACTOR);
        maxRecordedInflightPartitions = 1;
    }

    /**
     * ApplyWal2TableJob calls it for an out-of-memory error that the apply met without holding the table
     * writer, such as one that stopped the writer from opening. The apply had nothing in flight, so it backs
     * off. It leaves the in-flight counts alone: another apply of the table may hold the writer.
     */
    public void onOutOfMemoryWithoutWriter() {
        backOff();
    }

    @Override
    public void setMaxBlockRowCount(int count) {
        maxBlockRowCount = count;
    }

    @Override
    public void updateInflightPartitions(int count) {
        maxRecordedInflightPartitions = Math.max(maxRecordedInflightPartitions, count);
    }

    @Override
    public void updateInflightTxnBlockLength(long txnCount, long rowCount) {
        inflightBlockRowCount = rowCount;
        inflightTxnCount = txnCount;
    }

    private void backOff() {
        memoryPressureRegulationValue = -1;
        long delayMillis = 1 + configuration.getRandom().nextLong(configuration.getWriteBackOffTimeoutOnMemPressureMs() - 1);
        walBackoffUntilEpochMs = getTicks() + delayMillis;
    }

    private long getTicks() {
        return millisecondClock.getTicks();
    }
}
