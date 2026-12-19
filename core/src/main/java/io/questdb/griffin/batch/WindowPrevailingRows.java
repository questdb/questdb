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
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Vect;

final class WindowPrevailingRows implements QuietCloseable {
    private final DirectLongList keys = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final DirectLongList latest = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int masterColumn;
    private final int slaveColumn;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private StaticSymbolTable dictionary;
    int remaining;
    private boolean direct;
    private boolean isIndexed;
    private MemoryTracker memoryTracker;
    private long scannedHi;
    private long scannedLo;

    WindowPrevailingRows(int masterColumn, int slaveColumn) {
        this.masterColumn = masterColumn;
        this.slaveColumn = slaveColumn;
    }

    @Override
    public void close() {
        Misc.free(keys);
        Misc.free(latest);
        dictionary = null;
        memoryTracker = null;
        isIndexed = false;
        direct = false;
    }

    void beginBatch(BatchRecord master, int count) {
        if (direct) {
            return;
        }
        isIndexed = false;
        if (dictionary == null) {
            return;
        }
        final long availableBytes = memoryTracker != null ? memoryTracker.getAvailableBytes() : Long.MAX_VALUE;
        final long cardinality = (long) dictionary.getSymbolCount() + 1;
        if (cardinality <= 64 * 1024 && cardinality * Long.BYTES <= Math.max(availableBytes, 0) / 4) {
            try {
                latest.setCapacity(cardinality);
                latest.setPos(cardinality);
                latest.fill(-1);
                scannedHi = -1;
                direct = isIndexed = true;
                return;
            } catch (CairoException e) {
                Misc.free(latest);
                if (!e.isOutOfMemory()) {
                    throw e;
                }
            }
        }
        if (count < 2) {
            return;
        }
        if (availableBytes != Long.MAX_VALUE) {
            final long heldBytes = 2L * Long.BYTES * keys.getCapacity();
            final long available = Math.max(availableBytes, 0) + heldBytes;
            if (Math.max(heldBytes, 2L * Long.BYTES * count) > available / 4) {
                Misc.free(keys);
                Misc.free(latest);
                return;
            }
        }
        if (count > keys.getCapacity()) {
            try {
                keys.setCapacity(count);
                latest.setCapacity(count);
            } catch (CairoException e) {
                Misc.free(keys);
                Misc.free(latest);
                if (!e.isOutOfMemory()) {
                    throw e;
                }
                return;
            }
        }
        keys.clear();
        for (int row = 0; row < count; row++) {
            master.setRow(row);
            keys.add(Integer.toUnsignedLong(dictionary.keyOf(master.getSymA(masterColumn))));
        }
        keys.sortAsUnsigned();
        latest.fill(-1);
        isIndexed = true;
        scannedHi = -1;
    }

    // latest holds the last row of each requested key in [scannedLo, scannedHi).
    long candidate(long start, BatchRecord master, BatchWindowInput slave, BatchRecord record, int budget) {
        remaining = budget;
        if (!isIndexed || start == 0) {
            return start - 1;
        }
        final int key = dictionary.keyOf(master.getSymA(masterColumn));
        if (key == SymbolTable.VALUE_NOT_FOUND) {
            return -1;
        }
        final long slot = slot(key);
        assert slot >= 0;
        if (scannedHi < 0) {
            scannedLo = scannedHi = start;
        }
        if (start < scannedHi) {
            return start - 1;
        }
        while (scannedHi < start) {
            if (remaining == 0) {
                return Long.MIN_VALUE;
            }
            remaining--;
            final long row = scannedHi;
            final long index = slotAt(row, slave, record);
            scannedHi++;
            if (index >= 0) {
                latest.set(index, row);
            }
        }
        long candidate = latest.get(slot);
        while (candidate < 0 && scannedLo > 0) {
            if (remaining == 0) {
                return Long.MIN_VALUE;
            }
            remaining--;
            final long row = scannedLo - 1;
            final long index = slotAt(row, slave, record);
            scannedLo--;
            if (index >= 0 && latest.get(index) < 0) {
                latest.set(index, row);
                if (index == slot) {
                    candidate = row;
                }
            }
        }
        return candidate;
    }

    void open(BatchWindowInput slave, SqlExecutionContext context) {
        final SymbolTable symbols = slave.getSymbolTable(slaveColumn);
        dictionary = symbols instanceof StaticSymbolTable table ? table : null;
        circuitBreaker = context.getCircuitBreaker();
        memoryTracker = context.getMemoryTracker();
        keys.setMemoryTracker(memoryTracker);
        latest.setMemoryTracker(memoryTracker);
    }

    private long slot(int key) {
        if (direct) {
            return TableUtils.toIndexKey(key);
        }
        return keys.binarySearch(Integer.toUnsignedLong(key), Vect.BIN_SEARCH_SCAN_UP);
    }

    private long slotAt(long row, BatchWindowInput slave, BatchRecord record) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        slave.position(record, row);
        return slot(record.getInt(slaveColumn));
    }
}
