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
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The code that the generations of one cached plan compile, by its content, so that each generation after the first
 * finds what an earlier one compiled: the classes of their bytecode and the native code of their JIT filters, by the
 * filter's IR, options and JIT mode. Executions share the code and never its instances. The cache holds one reference
 * on each native code, and each filter that runs the code holds its own, so the code an execution runs outlives the
 * plan's close.
 */
public final class BatchArtifactCache implements QuietCloseable {
    private final BytecodeAssembler.DefinedClasses classes = new BytecodeAssembler.DefinedClasses();
    private final ObjList<Filter> filters = new ObjList<>();
    private boolean isClosed;

    @Override
    public synchronized void close() {
        isClosed = true;
        Throwable failure = null;
        for (int i = 0, n = filters.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, filters.getQuick(i).code);
        }
        filters.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    private static boolean isSameIr(MemoryCARW ir, byte[] code) {
        if (ir.getAppendOffset() != code.length) {
            return false;
        }
        final long address = ir.getPageAddress(0);
        for (int i = 0; i < code.length; i++) {
            if (Unsafe.getByte(address + i) != code[i]) {
                return false;
            }
        }
        return true;
    }

    BytecodeAssembler.DefinedClasses classes() {
        return classes;
    }

    /**
     * Keeps a reference on {@code code}, the native code of {@code ir}, until the cache closes; a closed cache keeps none.
     */
    synchronized void putFilter(MemoryCARW ir, int options, int mode, BatchCompiledFilter.SharedCode code) {
        if (!isClosed) {
            final byte[] bytes = new byte[(int) ir.getAppendOffset()];
            Unsafe.copyMemory(null, ir.getPageAddress(0), bytes, Unsafe.BYTE_OFFSET, bytes.length);
            filters.add(new Filter(bytes, options, mode, code));
            code.retain();
        }
    }

    /**
     * A reference, which the caller owns, on the native code compiled from {@code ir} with {@code options} under JIT
     * mode {@code mode}, or null when the cache holds none.
     */
    synchronized @Nullable BatchCompiledFilter.SharedCode retainFilter(MemoryCARW ir, int options, int mode) {
        for (int i = 0, n = filters.size(); i < n; i++) {
            final Filter filter = filters.getQuick(i);
            if (filter.options == options && filter.mode == mode && isSameIr(ir, filter.ir)) {
                return filter.code.retain();
            }
        }
        return null;
    }

    private record Filter(byte[] ir, int options, int mode, BatchCompiledFilter.SharedCode code) {
    }
}
