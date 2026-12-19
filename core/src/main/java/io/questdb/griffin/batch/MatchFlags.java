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

import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * A byte per row of a hash build or a block join's copy: whether a probe row matched the row. The probes store their
 * flags plainly, as a flag only goes from zero to one and each row has a byte of its own, and the scan for the rows
 * nothing matched reads them once every probe finished, see {@link UnmatchedRows}.
 */
final class MatchFlags implements QuietCloseable {
    // the flags a zeroing covers between checks of the circuit breaker
    private static final long ZEROED_ROWS = 1L << 20;
    private final DirectLongList flags = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private SqlExecutionCircuitBreaker circuitBreaker;

    @Override
    public void close() {
        flags.close();
        circuitBreaker = null;
    }

    boolean isMatched(long row) {
        return Unsafe.getByte(flags.getAddress() + row) != 0;
    }

    void mark(long row) {
        Unsafe.putByte(flags.getAddress() + row, (byte) 1);
    }

    /**
     * The first row from {@code row} on, below {@code hi}, that no probe row matched, or {@code hi}.
     */
    long nextUnmatched(long row, long hi) {
        final long address = flags.getAddress();
        for (; row < hi; row++) {
            if ((row & (BatchRuntime.BATCH_ROW_COUNT - 1)) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (Unsafe.getByte(address + row) == 0) {
                return row;
            }
        }
        return hi;
    }

    /**
     * Binds the execution, whose rows the flags then take from {@code tracker}.
     */
    void open(@Nullable MemoryTracker tracker, SqlExecutionCircuitBreaker circuitBreaker) {
        flags.setMemoryTracker(tracker);
        this.circuitBreaker = circuitBreaker;
    }

    /**
     * Takes a flag no probe row stored for each of {@code rowCount} rows.
     */
    void reset(long rowCount) {
        flags.setCapacity(Math.max(1, (rowCount + Long.BYTES - 1) / Long.BYTES));
        for (long offset = 0; offset < rowCount; offset += ZEROED_ROWS) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            Vect.memset(flags.getAddress() + offset, Math.min(ZEROED_ROWS, rowCount - offset), 0);
        }
    }

    /**
     * Adds the rows from {@code row} on, below {@code hi}, that no probe row matched to {@code rows}, until they hold
     * {@code limit} rows, and returns the row after the last it read.
     */
    long selectUnmatched(long row, long hi, DirectIntList rows, int limit) {
        while (rows.size() < limit && (row = nextUnmatched(row, hi)) < hi) {
            rows.add((int) row++);
        }
        return row;
    }
}
