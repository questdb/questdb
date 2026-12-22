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

package io.questdb.griffin.batch.kernel;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;

/**
 * The expression engine in Rust ({@code qdbr/src/kernel/expr}): Java lowers a bound expression into a program, see
 * {@code NativeProgramWriter}, and evaluates the program over the columns of a batch. The Rust module documents every
 * call; the layouts below mirror its {@code #[repr(C)]} descriptors, which {@code NativeExpressionTest} checks against
 * the sizes Rust reports.
 */
public final class NativeExpressions {
    public static final int CELL_ERROR_A_OFFSET = 8;
    public static final int CELL_ERROR_B_OFFSET = 16;
    public static final int CELL_ERROR_C_OFFSET = 24;
    public static final int CELL_ERROR_KIND_OFFSET = 6;
    public static final int CELL_ERROR_ROOT_OFFSET = 4;
    public static final int CELL_ERROR_ROW_OFFSET = 0;
    public static final int CELL_ERROR_SIZE = 32;
    public static final int COLUMN_DESC_AUX_OFFSET = 24;
    public static final int COLUMN_DESC_AUX_SIZE_OFFSET = 32;
    public static final int COLUMN_DESC_DATA_OFFSET = 8;
    public static final int COLUMN_DESC_DATA_SIZE_OFFSET = 16;
    public static final int COLUMN_DESC_ERRORS_OFFSET = 56;
    public static final int COLUMN_DESC_ERROR_COUNT_OFFSET = 64;
    public static final int COLUMN_DESC_IDENTITY_START_OFFSET = 48;
    public static final int COLUMN_DESC_IDENTITY_STEP_OFFSET = 52;
    public static final int COLUMN_DESC_INDEX_OFFSET = 40;
    public static final int COLUMN_DESC_LAYOUT_OFFSET = 0;
    public static final int COLUMN_DESC_SIZE = 80;
    public static final int COLUMN_DESC_SYMBOLS_OFFSET = 72;
    public static final int COLUMN_DESC_TYPE_OFFSET = 4;
    /** A row of an input column holds an error: {@code a} is the column, {@code b} the physical row. */
    public static final int ERROR_INPUT = 1;
    /** {@code ImplicitCastException.inconvertibleValue((char) a, (int) b, (int) c)}. */
    public static final int ERROR_INCONVERTIBLE_CHAR = 2;
    /** {@code ImplicitCastException.inconvertibleValue(a, (int) b, (int) c)}. */
    public static final int ERROR_INCONVERTIBLE_LONG = 3;
    public static final int FLAG_NEGATED = 1 << 8;
    /** The flags of a bound expression a program keeps: CONSTANT to RANDOM, the same bits. */
    public static final int FLAG_MASK = 0x1F;
    public static final int LAYOUT_ABSENT = 0;
    public static final int LAYOUT_ARRAY = 1;
    public static final int LAYOUT_BINARY = 2;
    public static final int LAYOUT_FIXED = 3;
    public static final int LAYOUT_STRING = 4;
    public static final int LAYOUT_VARCHAR = 5;
    public static final int LAYOUT_VARCHAR_SLICE = 6;
    public static final int OUTPUT_DESC_AUX_OFFSET = 24;
    public static final int OUTPUT_DESC_AUX_SIZE_OFFSET = 32;
    public static final int OUTPUT_DESC_DATA_OFFSET = 8;
    public static final int OUTPUT_DESC_DATA_SIZE_OFFSET = 16;
    public static final int OUTPUT_DESC_LAYOUT_OFFSET = 0;
    public static final int OUTPUT_DESC_ROWS_OFFSET = 4;
    public static final int OUTPUT_DESC_SIZE = 40;
    /** "QXP1", little-endian. */
    public static final int PROGRAM_MAGIC = 0x3150_5851;
    public static final short PROGRAM_VERSION = 1;

    private NativeExpressions() {
    }

    /**
     * The exception of the cell error at {@code address}, other than {@link #ERROR_INPUT}, which rethrows the error the
     * input column holds for the row.
     */
    public static RuntimeException cellError(long address) {
        final int kind = Unsafe.getShort(address + CELL_ERROR_KIND_OFFSET) & 0xFFFF;
        final long a = Unsafe.getLong(address + CELL_ERROR_A_OFFSET);
        final int b = (int) Unsafe.getLong(address + CELL_ERROR_B_OFFSET);
        final int c = (int) Unsafe.getLong(address + CELL_ERROR_C_OFFSET);
        return switch (kind) {
            case ERROR_INCONVERTIBLE_CHAR -> ImplicitCastException.inconvertibleValue((char) a, b, c);
            case ERROR_INCONVERTIBLE_LONG -> ImplicitCastException.inconvertibleValue(a, b, c);
            default -> CairoException.critical(0).put("unexpected native expression error [kind=").put(kind).put(']');
        };
    }

    public static native long cellErrorSize();

    public static native long columnDescSize();

    public static native long createProgram(long allocator, long program, int length);

    public static native long createState(long program, long allocator);

    public static native void destroyProgram(long program);

    public static native void destroyState(long state);

    public static native int errorCount(long state);

    public static native long errors(long state);

    public static native void evaluate(long state, long columns, int columnCount, int rows);

    public static native long outputDescSize();

    public static native long outputs(long state);

    public static native void release(long state);

    public static native void setBind(long state, int slot, long value, int length);

    static {
        Os.init();
    }
}
