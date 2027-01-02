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

package io.questdb.griffin.engine.functions.rnd;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.SqlException;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
import io.questdb.std.str.DirectString;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

class RndStringMemory implements Closeable {
    private final int count;
    private final int hi;
    private final MemoryCARW idxMem;
    private final int lo;
    private final MemoryCARW strMem;

    RndStringMemory(String signature, int count, int lo, int hi, int position, CairoConfiguration configuration) throws SqlException {
        try {
            this.count = count;
            this.lo = lo;
            this.hi = hi;

            final int pageSize = configuration.getRndFunctionMemoryPageSize();
            final int maxPages = configuration.getRndFunctionMemoryMaxPages();
            validateMemoryLimit(signature, count, hi, position, configuration);

            final int idxPages = count * 8 / pageSize + 1;
            strMem = Vm.getCARWInstance(pageSize, maxPages - idxPages, MemoryTag.NATIVE_FUNC_RSS);
            idxMem = Vm.getCARWInstance(pageSize, idxPages, MemoryTag.NATIVE_FUNC_RSS);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    static void validateMemoryLimit(
            String signature,
            int count,
            int hi,
            int position,
            CairoConfiguration configuration
    ) throws SqlException {
        final int pageSize = configuration.getRndFunctionMemoryPageSize();
        final int maxPages = configuration.getRndFunctionMemoryMaxPages();
        final long memLimit = (long) maxPages * pageSize;
        // check against worst case, the highest possible mem usage
        final long requiredMem = count * (Vm.getStorageLength(hi) + Long.BYTES);
        if (requiredMem > memLimit) {
            throw SqlException.position(position)
                    .put("breached memory limit set for ").put(signature)
                    .put(" [pageSize=").put(pageSize)
                    .put(", maxPages=").put(maxPages)
                    .put(", memLimit=").put(memLimit)
                    .put(", requiredMem=").put(requiredMem)
                    .put(']');
        }
    }

    @Override
    public void close() {
        Misc.free(strMem);
        Misc.free(idxMem);
    }

    public int getHi() {
        return hi;
    }

    public int getLo() {
        return lo;
    }

    private long getStrAddress(long index) {
        return idxMem.getLong(index * Long.BYTES);
    }

    private void initFixedLength(Rnd rnd) {
        final long storageLength = Vm.getStorageLength(lo);
        for (int i = 0; i < count; i++) {
            final long o = strMem.putStr(rnd.nextChars(lo));
            idxMem.putLong(o - storageLength);
        }
    }

    private void initVariableLength(Rnd rnd) {
        for (int i = 0; i < count; i++) {
            final int len = lo + rnd.nextPositiveInt() % (hi - lo + 1);
            final long o = strMem.putStr(rnd.nextChars(len));
            idxMem.putLong(o - Vm.getStorageLength(len));
        }
    }

    CharSequence getStr(long index) {
        if (index < 0) {
            return null;
        }
        return strMem.getStrA(getStrAddress(index));
    }

    CharSequence getStr2(long index) {
        if (index < 0) {
            return null;
        }
        return strMem.getStrB(getStrAddress(index));
    }

    SymbolTable newSymbolTable() {
        return new SymbolTable() {
            private final DirectString a = new DirectString();
            private final DirectString b = new DirectString();

            @Override
            public boolean supportsKeyValueAccess() {
                return true;
            }

            @Override
            public CharSequence valueBOf(int key) {
                return key < 0 ? null : strMem.getStr(getStrAddress(key), b);
            }

            @Override
            public CharSequence valueOf(int key) {
                return key < 0 ? null : strMem.getStr(getStrAddress(key), a);
            }
        };
    }

    void setMemoryTracker(@Nullable MemoryTracker tracker) {
        strMem.setMemoryTracker(tracker);
        idxMem.setMemoryTracker(tracker);
    }

    void init(Rnd rnd) {
        strMem.jumpTo(0);
        idxMem.jumpTo(0);

        if (lo == hi) {
            initFixedLength(rnd);
        } else {
            initVariableLength(rnd);
        }
    }
}
