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
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/** Rows of each slave symbol in the indexed interval, linked in timestamp order. */
final class WindowKeyRows implements QuietCloseable {
    private final DirectIntList keys = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final DirectIntList links = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int masterColumn;
    private final int slaveColumn;
    int remaining;
    private long base;
    private StaticSymbolTable dictionary;
    private int maxRows;
    private int slot;

    WindowKeyRows(int masterColumn, int slaveColumn) {
        this.masterColumn = masterColumn;
        this.slaveColumn = slaveColumn;
    }

    @Override
    public void close() {
        keys.close();
        links.close();
        dictionary = null;
    }

    void open(BatchWindowInput slave, @Nullable MemoryTracker tracker, int pageSize) {
        final SymbolTable symbols = slave.getSymbolTable(slaveColumn);
        if (!(symbols instanceof StaticSymbolTable table)) {
            return;
        }
        final long keyInts = ((long) table.getSymbolCount() + 1) * 3;
        final long available = tracker != null ? tracker.getAvailableBytes() : Long.MAX_VALUE;
        final long budget = available == Long.MAX_VALUE ? pageSize : Math.min(pageSize, Math.max(available, 0) / 4);
        maxRows = (int) Math.max(0, budget / Integer.BYTES - keyInts);
        if (maxRows < 2) {
            return;
        }
        try {
            keys.setMemoryTracker(tracker);
            links.setMemoryTracker(tracker);
            keys.setCapacity(keyInts);
            keys.setPos(keyInts);
            keys.zero(-1);
            dictionary = table;
            base = -1;
        } catch (CairoException e) {
            close();
            if (!e.isOutOfMemory()) {
                throw e;
            }
        }
    }

    boolean begin(long start, long end, BatchRecord master) {
        if (dictionary == null || end - start < 2) {
            return false;
        }
        if (end - start > maxRows) {
            links.close();
            base = -1;
            return false;
        }
        if (base < 0 || start < base || start > base + links.size() || end - base > maxRows) {
            links.clear();
            keys.zero(-1);
            base = start;
        }
        final int key = dictionary.keyOf(master.getSymA(masterColumn));
        slot = key == SymbolTable.VALUE_NOT_FOUND ? -1 : 3 * TableUtils.toIndexKey(key);
        try {
            if (slot >= 0 && end - base > links.getCapacity()) {
                final long nextCapacity = Math.min(maxRows, Math.max(64, links.getCapacity() * 2));
                links.setCapacity(Math.max(end - base, nextCapacity));
            }
        } catch (CairoException e) {
            close();
            if (!e.isOutOfMemory()) {
                throw e;
            }
            return false;
        }
        return true;
    }

    // The first matching row at or after start, or end. A negative result asks the caller to resume.
    long first(long start, long end, int budget, BatchWindowInput slave, BatchRecord record) {
        remaining = budget;
        if (slot < 0) {
            return end;
        }
        while (base + links.size() < end) {
            if (remaining == 0) {
                return -1;
            }
            remaining--;
            int index = (int) links.size();
            slave.position(record, base + index);
            final int symbol = 3 * TableUtils.toIndexKey(record.getInt(slaveColumn));
            final int tail = keys.get(symbol + 1);
            links.add(-1);
            if (tail < 0) {
                keys.set(symbol, index);
            } else {
                links.set(tail, index);
            }
            keys.set(symbol + 1, index);
        }
        int row = keys.get(slot + 2);
        if (row < 0 || base + row > start) {
            row = keys.get(slot);
        }
        while (row >= 0 && base + row < start) {
            if (remaining == 0) {
                keys.set(slot + 2, row);
                return -1;
            }
            remaining--;
            final int next = links.get(row);
            if (next < 0) {
                keys.set(slot + 2, row);
                return end;
            }
            row = next;
        }
        keys.set(slot + 2, row);
        return row >= 0 ? Math.min(end, base + row) : end;
    }

    long next(long row, long end) {
        final int next = links.get(row - base);
        return next >= 0 ? Math.min(end, base + next) : end;
    }
}
