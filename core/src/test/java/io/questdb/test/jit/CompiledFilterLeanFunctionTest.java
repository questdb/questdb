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

package io.questdb.test.jit;

import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.SqlException;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.jit.CompiledFilterIRSerializer;
import io.questdb.jit.JitUtil;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

public class CompiledFilterLeanFunctionTest extends AbstractCairoTest {
    // the column that the filters run over
    private static final long[] COLUMN = {-3, 0, 7, -1, 5, 0, 2, -9};
    // An eight-byte lane, log2 3 in bits 1-3, and the scalar execution hint, 0 in bits 4-5, which
    // every backend runs.
    private static final int OPTIONS = 3 << 1;
    // the width of a bind variable slot, see AsyncFilterUtils.prepareBindVarMemory()
    private static final int SLOT_SIZE = 2 * Long.BYTES;
    // one past the last opcode that the backends know
    private static final int UNKNOWN_OPCODE = 23;

    @Test
    public void testCallRunsLeanFunctionWhereLastSlotHoldsOne() throws Exception {
        // The JIT filter of an IN over a date variable expression that it checks with more than one
        // range has a lean function, which checks the first range only, see
        // CompiledFilterIRSerializer.compactToLeanFilter(), and call() runs it where the last bind
        // variable slot, which CompiledFilterLeanSelector fills, holds 1. Here the two functions
        // select different rows, column > 0 and column >= 0, so the rows show which one ran.
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            try (
                    MemoryCARW ir = Vm.getCARWInstance(2_048, 1, MemoryTag.NATIVE_JIT);
                    CompiledFilter filter = new CompiledFilter();
                    CompiledCountOnlyFilter countFilter = new CompiledCountOnlyFilter()
            ) {
                writeComparison(ir, CompiledFilterIRSerializer.GT);
                filter.compile(ir, OPTIONS);
                countFilter.compile(ir, OPTIONS);
                // Without a lean function, the slot selects nothing.
                assertCall(filter, countFilter, 1, false, "2,4,6", 3);

                writeComparison(ir, CompiledFilterIRSerializer.GE);
                filter.compileLean(ir, OPTIONS);
                countFilter.compileLean(ir, OPTIONS);
                assertCall(filter, countFilter, 1, true, "1,2,4,5,6", 5);
                assertCall(filter, countFilter, 0, false, "2,4,6", 3);
                // only 1 selects the lean function
                assertCall(filter, countFilter, 2, false, "2,4,6", 3);
                assertCall(filter, countFilter, 1, true, "1,2,4,5,6", 5);
            }
            // close() freed both functions of each filter, which assertMemoryLeak() checks
        });
    }

    @Test
    public void testLeanFunctionThatFailsToCompileLeavesFilter() throws Exception {
        // A lean function that does not compile fails the compilation, which falls back to the Java
        // filter, and leaves the filter as it was: call() runs the filter, and close() frees it. The
        // backends decline an opcode that they do not know.
        Assume.assumeTrue(JitUtil.isJitSupported());
        assertMemoryLeak(() -> {
            try (
                    MemoryCARW ir = Vm.getCARWInstance(2_048, 1, MemoryTag.NATIVE_JIT);
                    CompiledFilter filter = new CompiledFilter();
                    CompiledCountOnlyFilter countFilter = new CompiledCountOnlyFilter()
            ) {
                writeComparison(ir, CompiledFilterIRSerializer.GT);
                filter.compile(ir, OPTIONS);
                countFilter.compile(ir, OPTIONS);

                writeComparison(ir, UNKNOWN_OPCODE);
                try {
                    filter.compileLean(ir, OPTIONS);
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "JIT compilation failed");
                    TestUtils.assertContains(e.getFlyweightMessage(), "unsupported opcode");
                }
                try {
                    countFilter.compileLean(ir, OPTIONS);
                    Assert.fail();
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "JIT count-only compilation failed");
                    TestUtils.assertContains(e.getFlyweightMessage(), "unsupported opcode");
                }
                assertCall(filter, countFilter, 1, false, "2,4,6", 3);
            }
        });
    }

    // Runs both filters over COLUMN with two bind variable slots, which their IR does not read, and
    // the given value in the last one.
    private static void assertCall(
            CompiledFilter filter,
            CompiledCountOnlyFilter countFilter,
            long lastSlot,
            boolean isLeanExpected,
            String expectedRows,
            long expectedCount
    ) {
        final int rowCount = COLUMN.length;
        final long columnSize = (long) rowCount * Long.BYTES;
        final long varsSize = 2 * SLOT_SIZE;
        final long rowsSize = (long) rowCount * Long.BYTES;
        long columnAddress = 0;
        long dataAddress = 0;
        long auxAddress = 0;
        long varsAddress = 0;
        long rowsAddress = 0;
        try {
            columnAddress = Unsafe.malloc(columnSize, MemoryTag.NATIVE_DEFAULT);
            dataAddress = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            auxAddress = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            varsAddress = Unsafe.malloc(varsSize, MemoryTag.NATIVE_DEFAULT);
            rowsAddress = Unsafe.malloc(rowsSize, MemoryTag.NATIVE_DEFAULT);
            for (int i = 0; i < rowCount; i++) {
                Unsafe.putLong(columnAddress + (long) i * Long.BYTES, COLUMN[i]);
            }
            Unsafe.putLong(dataAddress, columnAddress);
            Unsafe.putLong(auxAddress, 0L);
            Unsafe.getUnsafe().setMemory(varsAddress, varsSize, (byte) 0);
            Unsafe.putLong(varsAddress + SLOT_SIZE, lastSlot);

            Assert.assertEquals(isLeanExpected, filter.isLeanSelected(varsAddress, 2));
            Assert.assertEquals(isLeanExpected, countFilter.isLeanSelected(varsAddress, 2));
            final long selected = filter.call(dataAddress, 1, auxAddress, varsAddress, 2, rowsAddress, rowCount);
            final StringSink rows = new StringSink();
            for (long i = 0; i < selected; i++) {
                if (i > 0) {
                    rows.putAscii(',');
                }
                rows.put(Unsafe.getLong(rowsAddress + i * Long.BYTES));
            }
            TestUtils.assertEquals(expectedRows, rows);
            Assert.assertEquals(expectedCount, countFilter.call(dataAddress, 1, auxAddress, varsAddress, 2, rowCount));
        } finally {
            if (rowsAddress != 0) {
                Unsafe.free(rowsAddress, rowsSize, MemoryTag.NATIVE_DEFAULT);
            }
            if (varsAddress != 0) {
                Unsafe.free(varsAddress, varsSize, MemoryTag.NATIVE_DEFAULT);
            }
            if (auxAddress != 0) {
                Unsafe.free(auxAddress, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
            if (dataAddress != 0) {
                Unsafe.free(dataAddress, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
            if (columnAddress != 0) {
                Unsafe.free(columnAddress, columnSize, MemoryTag.NATIVE_DEFAULT);
            }
        }
    }

    private static void putInstruction(MemoryCARW ir, int opcode, int typeCode, long payload) {
        ir.putInt(opcode);
        ir.putInt(typeCode);
        ir.putLong(payload);
        ir.putLong(0L);
    }

    // "column <comparison> 0": the backend pops the left operand first, so the stream pushes the
    // right one first
    private static void writeComparison(MemoryCARW ir, int comparison) {
        ir.truncate();
        putInstruction(ir, CompiledFilterIRSerializer.IMM, CompiledFilterIRSerializer.I8_TYPE, 0);
        putInstruction(ir, CompiledFilterIRSerializer.MEM, CompiledFilterIRSerializer.I8_TYPE, 0);
        putInstruction(ir, comparison, 0, 0);
        putInstruction(ir, CompiledFilterIRSerializer.RET, 0, 0);
    }
}
