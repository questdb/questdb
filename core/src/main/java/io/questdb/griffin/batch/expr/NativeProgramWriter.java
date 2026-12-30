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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.bytes.DirectByteSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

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
    /**
     * The most instructions of a program, and immediates of an instruction: the format counts them in 16 bits.
     */
    private static final int MAX_COUNT = 0xFFFF;
    /**
     * The length of the constant NULL of a type whose values vary in size.
     */
    private static final long NULL_LENGTH = -1;
    /**
     * The immediates of the next call after the declared types of its arguments.
     */
    private final LongList callImms = new LongList();
    private final IntList columns = new IntList();
    private final IntHashSet seenColumns = new IntHashSet();
    private final CharSequenceIntHashMap nameIndex = new CharSequenceIntHashMap();
    private final ObjList<CharSequence> names = new ObjList<>();
    /**
     * The arguments of the calls still open, and their declared types, in the order of the operations.
     */
    private final IntList pendingArgs = new IntList();
    private final IntList pendingTypes = new IntList();
    private final IntList offsets = new IntList();
    private final IntList roots = new IntList();
    private final IntList types = new IntList();
    private DirectByteSink instructions;
    private DirectByteSink pool;
    /**
     * Where the query has the expression whose instructions follow, see {@link #at}.
     */
    private int position;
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

    /**
     * The bytes of a fixed-width value of {@code type}, or of the one byte a bare NULL takes.
     */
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

    /**
     * Tells where the query has the expression whose instructions follow, which the errors of the instructions show, and
     * returns the position it replaces.
     */
    public int at(int position) {
        final int previous = this.position;
        this.position = position;
        return previous;
    }

    /**
     * A bind variable of {@code type} in {@code slot}, whose value the execution sets when it opens.
     */
    public int bind(int slot, int type, int flags) {
        return leaf("BIND", flags, type, slot, 0, 1);
    }

    /**
     * A list of values of {@code type} in {@code slot}, which the execution sets when it opens. Only an operation that
     * prepares its kernel from the list reads it, such as the set of an IN.
     */
    public int bindList(int slot, int type, int flags) {
        return leaf("BIND_LIST", flags, type, slot, 0, 1);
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

    /**
     * The value of the argument that the INT first argument numbers, of the last {@code argCount}
     * {@link #argument arguments}: 0 is the argument after it. Any other number is the last argument with
     * {@code hasElse}, and NULL without. Every argument but the first is evaluated on the rows that choose it alone.
     */
    public int choose(int flags, int type, int argCount, boolean hasElse) {
        final int from = pendingArgs.size() - argCount;
        assert from >= 0 && callImms.size() == 0 : "a choice of " + argCount + " arguments over " + pendingArgs.size();
        final int index = header("CHOOSE", flags, type, argCount, 1);
        for (int i = from, n = pendingArgs.size(); i < n; i++) {
            instructions.putShort((short) pendingArgs.getQuick(i));
        }
        instructions.putLong(hasElse ? 1 : 0);
        pendingArgs.setPos(from);
        pendingTypes.setPos(from);
        return index;
    }

    @Override
    public void clear() {
        names.clear();
        nameIndex.clear();
        roots.clear();
        offsets.clear();
        types.clear();
        pendingArgs.clear();
        pendingTypes.clear();
        callImms.clear();
        columns.clear();
        seenColumns.clear();
        position = 0;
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

    /**
     * Input column {@code index} of the batch, a value of {@code type}.
     */
    public int column(int index, int type) {
        if (seenColumns.add(index)) {
            columns.add(index);
        }
        return leaf("COLUMN", 0, type, index, 0, 1);
    }

    /**
     * A constant of a fixed-width {@code type} up to 8 bytes wide, whose little-endian bits {@code bits} holds.
     */
    public int constant(int type, long bits, int flags) {
        final int width = width(type);
        assert width > 0 && width <= 8 : ColumnType.nameOf(type);
        final long offset = pool.size();
        for (int i = 0; i < width; i++) {
            pool.putByte((byte) (bits >>> (i << 3)));
        }
        return leaf("CONSTANT", flags, type, offset, width, 2);
    }

    /**
     * A constant of a type 32 bytes wide, whose words the arguments hold in the order of its layout, or 16 bytes wide,
     * which has only the last two: a decimal starts with its most significant word, a LONG256, UUID or LONG128 with its
     * least significant one, and an INTERVAL with its start.
     */
    public int constant(int type, long word0, long word1, long word2, long word3, int flags) {
        final int width = width(type);
        assert width == 16 || width == 32 : ColumnType.nameOf(type);
        final long offset = pool.size();
        if (width == 32) {
            pool.putLong(word0);
            pool.putLong(word1);
        }
        pool.putLong(word2);
        pool.putLong(word3);
        return leaf("CONSTANT", flags, type, offset, width, 2);
    }

    /**
     * The input columns the program reads, each once, in the order of their first reads.
     */
    public IntList getColumns() {
        return columns;
    }

    /**
     * A list of the first {@code count} constants of {@code values}, each of {@code type}. Only an operation that
     * prepares its kernel from the list reads it, such as the set of an IN; it prepares once, with the program.
     */
    int constantList(int type, ColumnView values, int count) {
        final long offset = pool.size();
        switch (count == 0 ? ColumnView.LAYOUT_ABSENT : values.getLayout()) {
            case ColumnView.LAYOUT_ABSENT -> {
                assert count == 0 : ColumnType.nameOf(type);
            }
            case ColumnView.LAYOUT_FIXED ->
                    pool.put(values.getDataAddress(), values.getDataAddress() + (long) count * ColumnType.sizeOf(type));
            // the texts follow each other, each after its length
            case ColumnView.LAYOUT_STRING ->
                    pool.put(values.getDataAddress(), values.getDataAddress() + values.getDataSize());
            case ColumnView.LAYOUT_VARCHAR -> {
                final Utf8SplitString view = new Utf8SplitString();
                for (int i = 0; i < count; i++) {
                    final Utf8Sequence text = values.varchar(i, view);
                    pool.putInt(text == null ? (int) NULL_LENGTH : text.size());
                    for (int j = 0, m = text == null ? 0 : text.size(); j < m; j++) {
                        pool.putByte(text.byteAt(j));
                    }
                }
            }
            default -> throw new UnsupportedOperationException(ColumnType.nameOf(type));
        }
        final int index = header("CONSTANT_LIST", BoundExpression.CONSTANT, type, 0, 3);
        instructions.putLong(offset);
        instructions.putLong(pool.size() - offset);
        instructions.putLong(count);
        return index;
    }

    /**
     * Adds an immediate of the next {@link #call}, after the declared types of its arguments.
     */
    public void immediate(long value) {
        callImms.add(value);
    }

    /**
     * The value of {@code body}, which reads {@code value} through a {@link #ref reference} wherever it needs it. The
     * instructions of the body follow those of the value.
     */
    public int let(int value, int body, int flags) {
        final int index = header("LET", flags, typeOf(body), 2, 0);
        instructions.putShort((short) value);
        instructions.putShort((short) body);
        return index;
    }

    /**
     * The constant NULL of {@code type}, a type whose values vary in size.
     */
    public int nullOf(int type, int flags) {
        return leaf("CONSTANT", flags, type, 0, NULL_LENGTH, 2);
    }

    /**
     * Finishes the program: its address, valid until the next {@link #clear}, of {@link #size()} bytes.
     */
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

    /**
     * The value of the instruction {@code value}, which a {@link #let} around this one evaluates once.
     */
    public int ref(int value) {
        final int index = header("REF", 0, typeOf(value), 1, 0);
        instructions.putShort((short) value);
        return index;
    }

    /**
     * The value of {@code instruction} as a reader of {@code type} reads it: the value itself when it is of the type.
     */
    public int read(int instruction, int type) {
        if (typeOf(instruction) == type) {
            return instruction;
        }
        final int index = header("READ", 0, type, 1, 0);
        instructions.putShort((short) instruction);
        return index;
    }

    /**
     * Makes {@code instruction} the next output of the program.
     */
    public void root(int instruction) {
        root(instruction, false);
    }

    /**
     * Makes {@code instruction} the next output of the program; when {@code isCompact} is true, sets
     * {@link NativeExpressions#FLAG_COMPACT} so Rust may emit 64-bit compact decimals for this root.
     */
    public void root(int instruction, boolean isCompact) {
        if (roots.size() >= MAX_COUNT) {
            throw CairoException.nonCritical().put("expression is too large for the native expression engine [limit=")
                    .put(MAX_COUNT).put(']');
        }
        if (isCompact) {
            final long flagsAt = instructions.ptr() + offsets.getQuick(instruction) + Short.BYTES;
            Unsafe.putShort(flagsAt, (short) (Unsafe.getShort(flagsAt) | NativeExpressions.FLAG_COMPACT));
        }
        roots.add(instruction);
    }

    public int size() {
        return program.size();
    }

    /**
     * A constant STRING, or its NULL.
     */
    public int string(@Nullable CharSequence text, int flags) {
        if (text == null) {
            return nullOf(ColumnType.STRING, flags);
        }
        final long offset = pool.size();
        for (int i = 0, n = text.length(); i < n; i++) {
            pool.putShort((short) text.charAt(i));
        }
        return leaf("CONSTANT", flags, ColumnType.STRING, offset, pool.size() - offset, 2);
    }

    /**
     * The type of {@code instruction}.
     */
    public int typeOf(int instruction) {
        return types.getQuick(instruction);
    }

    /**
     * A constant VARCHAR, or its NULL.
     */
    public int varchar(@Nullable Utf8Sequence text, int flags) {
        if (text == null) {
            return nullOf(ColumnType.VARCHAR, flags);
        }
        final long offset = pool.size();
        for (int i = 0, n = text.size(); i < n; i++) {
            pool.putByte(text.byteAt(i));
        }
        return leaf("CONSTANT", flags, ColumnType.VARCHAR, offset, text.size(), 2);
    }

    /**
     * Writes the fields every instruction starts with and returns the instruction's index.
     */
    private int header(CharSequence name, int flags, int type, int argCount, int immCount) {
        final int index = types.size();
        if (index >= MAX_COUNT || argCount > MAX_COUNT || immCount > MAX_COUNT) {
            throw CairoException.nonCritical().put("expression is too large for the native expression engine [limit=")
                    .put(MAX_COUNT).put(']');
        }
        offsets.add(instructions.size());
        instructions.putShort((short) nameOf(name));
        instructions.putShort((short) flags);
        instructions.putInt(type);
        instructions.putInt(position);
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
