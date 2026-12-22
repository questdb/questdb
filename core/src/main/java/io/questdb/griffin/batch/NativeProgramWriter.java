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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.bytes.DirectByteSink;

/**
 * Writes a program of the Rust expression engine in its wire format, see {@code qdbr/src/kernel/expr/program.rs}: a
 * table of operation names, the instructions in post order, each after its arguments, the roots and the constant
 * pool. Every instruction but a root has exactly one reader.
 * <p>
 * The writer only serializes: it names each call's operation, lists the call's arguments in the order of the
 * operation, declares their types and carries the call's flags. Rust resolves each operation and inserts the
 * conversions of its arguments, so that every semantic lives in one place.
 */
public final class NativeProgramWriter implements QuietCloseable, Mutable {
    private static final int HEADER_SIZE = 16;
    /** The immediates of the next call after the declared types of its arguments. */
    private final LongList callImms = new LongList();
    private final CharSequenceIntHashMap nameIndex = new CharSequenceIntHashMap();
    private final ObjList<CharSequence> names = new ObjList<>();
    /** The arguments of the calls still open, and their declared types, in the order of the operations. */
    private final IntList pendingArgs = new IntList();
    private final IntList pendingTypes = new IntList();
    private final IntList roots = new IntList();
    private final IntList types = new IntList();
    private DirectByteSink instructions;
    private DirectByteSink pool;
    private DirectByteSink program;

    public NativeProgramWriter() {
        try {
            instructions = new DirectByteSink(256, MemoryTag.NATIVE_DEFAULT);
            pool = new DirectByteSink(64, MemoryTag.NATIVE_DEFAULT);
            program = new DirectByteSink(512, MemoryTag.NATIVE_DEFAULT);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /** The bytes of a fixed-width value of {@code type}, or of the one byte a bare NULL takes. */
    public static int width(int type) {
        return ColumnType.tagOf(type) == ColumnType.NULL ? 1 : ColumnType.sizeOf(type);
    }

    /**
     * Adds {@code instruction} as the next argument of the next {@link #call}, in the order of its operation, with the
     * type its overload declares for it.
     */
    public void argument(int instruction, int declaredType) {
        pendingArgs.add(instruction);
        pendingTypes.add(declaredType);
    }

    /** A bind variable of {@code type} in {@code slot}, whose value the execution sets when it opens. */
    public int bind(int slot, int type, int flags) {
        return leaf("BIND", flags, type, slot, 0, 1);
    }

    /**
     * A call of the operation {@code name} over the last {@code argCount} {@link #argument arguments}, which declares
     * their types and then the {@link #immediate immediates} as its immediates.
     */
    public int call(CharSequence name, int flags, int type, int argCount) {
        final int from = pendingArgs.size() - argCount;
        assert from >= 0 : "a call of " + argCount + " arguments over " + pendingArgs.size();
        final int index = header(name, flags, type, argCount, argCount + callImms.size());
        for (int i = from, n = pendingArgs.size(); i < n; i++) {
            instructions.putShort((short) pendingArgs.getQuick(i));
        }
        for (int i = from, n = pendingTypes.size(); i < n; i++) {
            instructions.putLong(pendingTypes.getQuick(i));
        }
        for (int i = 0, n = callImms.size(); i < n; i++) {
            instructions.putLong(callImms.getQuick(i));
        }
        pendingArgs.setPos(from);
        pendingTypes.setPos(from);
        callImms.clear();
        return index;
    }

    @Override
    public void clear() {
        names.clear();
        nameIndex.clear();
        roots.clear();
        types.clear();
        pendingArgs.clear();
        pendingTypes.clear();
        callImms.clear();
        if (instructions != null) {
            instructions.clear();
            pool.clear();
            program.clear();
        }
    }

    @Override
    public void close() {
        instructions = Misc.free(instructions);
        pool = Misc.free(pool);
        program = Misc.free(program);
    }

    /** Input column {@code index} of the batch, a value of {@code type}. */
    public int column(int index, int type) {
        return leaf("COLUMN", 0, type, index, 0, 1);
    }

    /** A constant of a fixed-width {@code type} up to 8 bytes wide, whose little-endian bits {@code bits} holds. */
    public int constant(int type, long bits, int flags) {
        final int width = width(type);
        assert width > 0 && width <= 8 : ColumnType.nameOf(type);
        final long offset = pool.size();
        for (int i = 0; i < width; i++) {
            pool.putByte((byte) (bits >>> (i << 3)));
        }
        return leaf("CONSTANT", flags, type, offset, width, 2);
    }

    /** Adds an immediate of the next {@link #call}, after the declared types of its arguments. */
    public void immediate(long value) {
        callImms.add(value);
    }

    /** Finishes the program: its address, valid until the next {@link #clear}, of {@link #size()} bytes. */
    public long program() {
        assert pendingArgs.size() == 0 && callImms.size() == 0 : "a call is still open";
        program.clear();
        program.putInt(NativeExpressions.PROGRAM_MAGIC);
        program.putShort(NativeExpressions.PROGRAM_VERSION);
        program.putShort((short) names.size());
        program.putShort((short) types.size());
        program.putShort((short) roots.size());
        program.putInt(pool.size());
        assert program.size() == HEADER_SIZE;
        for (int i = 0, n = names.size(); i < n; i++) {
            final CharSequence name = names.getQuick(i);
            program.putByte((byte) name.length());
            for (int j = 0, m = name.length(); j < m; j++) {
                program.putByte((byte) name.charAt(j));
            }
        }
        program.put(instructions.ptr(), instructions.hi());
        for (int i = 0, n = roots.size(); i < n; i++) {
            program.putShort((short) roots.getQuick(i));
        }
        program.put(pool.ptr(), pool.hi());
        return program.ptr();
    }

    /** Makes {@code instruction} the next output of the program. */
    public void root(int instruction) {
        roots.add(instruction);
    }

    public int size() {
        return program.size();
    }

    /** The type of {@code instruction}. */
    public int typeOf(int instruction) {
        return types.getQuick(instruction);
    }

    /** Writes the fields every instruction starts with and returns the instruction's index. */
    private int header(CharSequence name, int flags, int type, int argCount, int immCount) {
        final int index = types.size();
        instructions.putShort((short) nameOf(name));
        instructions.putShort((short) flags);
        instructions.putInt(type);
        instructions.putShort((short) argCount);
        instructions.putShort((short) immCount);
        types.add(type);
        return index;
    }

    private int leaf(CharSequence name, int flags, int type, long first, long second, int immCount) {
        final int index = header(name, flags, type, 0, immCount);
        instructions.putLong(first);
        if (immCount > 1) {
            instructions.putLong(second);
        }
        return index;
    }

    private int nameOf(CharSequence name) {
        final int keyIndex = nameIndex.keyIndex(name);
        if (keyIndex < 0) {
            return nameIndex.valueAt(keyIndex);
        }
        final int index = names.size();
        // the names are the constants of ScalarLowering.Operation and the literals of this class: no copy
        names.add(name);
        nameIndex.putAt(keyIndex, name, index);
        return index;
    }
}
