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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.QuietCloseable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;

/**
 * The slave rows of a window join, in timestamp order, through a {@link RowAccess}: the join reads the rows through
 * the timestamps of a window, see {@link #readThrough}, then finds the bounds of the window among them, see
 * {@link #bound}, and positions its record on the rows between. A wait for a partition another driver opens leaves a
 * search where it was, to continue when the join calls again.
 */
final class BatchWindowInput implements QuietCloseable, SymbolTableSource {
    private final RowAccess access;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the search of a bound: the rows between first and last hold it, see #bound
    private long first;
    private long hi;
    private boolean isDone;
    private long last;
    // the timestamp of the last row read through, or Long.MIN_VALUE before the first
    private long lastTimestamp;
    private long lo;
    // where the searches of the lower and the upper bounds start, the bounds they found last
    private long lowerHint;
    private Search search = Search.START;
    private long step;
    private long upperHint;
    private BatchView view;

    /**
     * Takes {@code access}.
     */
    BatchWindowInput(RowAccess access) {
        this.access = access;
    }

    @Override
    public void close() {
        view = null;
        // the access releases itself when it closes
        access.close();
    }

    @Override
    public SymbolTable getSymbolTable(int index) {
        return access.getSymbolTable(index);
    }

    @Override
    public SymbolTable newSymbolTable(int index) {
        return access.newSymbolTable(index);
    }

    void beginOpen(BatchOpen open) throws SqlException {
        circuitBreaker = open.getExecutionContext().getCircuitBreaker();
        isDone = false;
        lastTimestamp = Long.MIN_VALUE;
        access.beginOpen(open);
    }

    /**
     * The first row whose timestamp, in the units of {@code scale}, is at {@code target} or after it, or after it when
     * {@code isUpper}, among the rows read so far: a search from where the last search for the same bound ended, by
     * steps that double, then by halves.
     */
    long bound(long target, boolean isUpper, BatchRecord record, int column, long scale) {
        final long size = access.getRowCount();
        if (search == Search.START) {
            first = isUpper ? upperHint : lowerHint;
            last = first;
            step = 1;
            search = Search.FORWARD;
        }
        if (search == Search.FORWARD) {
            while (last < size) {
                position(record, last);
                if (!precedes(target, isUpper, record, column, scale)) {
                    break;
                }
                first = last + 1;
                last = Math.min(size, first + step);
                step = Math.min(step * 2, size);
            }
            search = Search.BACKWARD;
        }
        if (search == Search.BACKWARD) {
            while (first > 0) {
                position(record, first - 1);
                if (precedes(target, isUpper, record, column, scale)) {
                    break;
                }
                last = first - 1;
                first = Math.max(0, last - step);
                step = Math.min(step * 2, size);
            }
            search = Search.BINARY;
        }
        while (first < last) {
            final long mid = (first + last) >>> 1;
            position(record, mid);
            if (precedes(target, isUpper, record, column, scale)) {
                first = mid + 1;
            } else {
                last = mid;
            }
        }
        search = Search.START;
        if (isUpper) {
            upperHint = first;
        } else {
            lowerHint = first;
        }
        return first;
    }

    void position(BatchRecord record, long row) {
        if (row < lo || row >= hi) {
            view = access.position(row);
            lo = access.getRangeLo();
            hi = access.getRangeHi();
        }
        record.of(view);
        record.setRow((int) (row - lo));
    }

    /**
     * Reads the next block of the rows unless the rows read so far end after {@code target}, and returns whether they
     * hold every row at {@code target} and before it.
     */
    boolean readThrough(long target, BatchRecord record, int column, long scale) {
        if (!isDone && lastTimestamp <= target) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (access.extend()) {
                position(record, access.getRowCount() - 1);
                lastTimestamp = scaleTimestamp(record.getTimestamp(column), scale);
            } else {
                access.checkEnd();
                isDone = true;
            }
        }
        return isDone || lastTimestamp > target;
    }

    void release() {
        view = null;
        lo = hi = lowerHint = upperHint = 0;
        search = Search.START;
        CairoException.rethrowCleanupFailure(access.release(null));
    }

    private static boolean precedes(long target, boolean isUpper, BatchRecord record, int column, long scale) {
        final long timestamp = scaleTimestamp(record.getTimestamp(column), scale);
        return timestamp < target || isUpper && timestamp == target;
    }

    private enum Search {START, FORWARD, BACKWARD, BINARY}
}
