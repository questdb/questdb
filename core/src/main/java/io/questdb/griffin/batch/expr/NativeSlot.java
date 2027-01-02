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

import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.Supplier;

/**
 * What one slot of a program of the Rust expression engine holds: a value, or a list of values, that an execution fixes
 * as it opens, see {@code qdbr/src/kernel/expr/slots.rs}. The plan keeps the expressions the slot reads its values
 * from, none of which reads a row, and how; a {@link SlotValue} instantiates them and reads them once for each
 * execution. Slots that are equal hold the same values.
 */
final class NativeSlot {
    private static final Supplier<Reader> CHECKS = () -> (operands, context, values) -> 0;
    private static final Reader NOW = (operands, context, values) -> {
        values.appendLong(context.getNow(values.getType()));
        return 1;
    };
    private static final Reader VALUE = (operands, context, values) -> {
        values.append(operands.getQuick(0), null);
        return 1;
    };
    private final boolean isList;
    private final @Nullable Object meaning;
    private final ObjList<BoundExpression> operands;
    private final Supplier<Reader> readers;
    private final int type;

    /**
     * A slot that is equal to no other one.
     */
    NativeSlot(int type, boolean isList, ObjList<BoundExpression> operands, Supplier<Reader> readers) {
        this(type, isList, operands, null, readers);
    }

    /**
     * {@code readers} makes the reader of one execution, which may keep what it reads from while a wait suspends the
     * read. {@code meaning}: what the readers make of the operands, which those of an equal slot make of equal operands
     * too, or null for a slot that is equal to no other one.
     */
    private NativeSlot(int type, boolean isList, ObjList<BoundExpression> operands, @Nullable Object meaning, Supplier<Reader> readers) {
        this.type = type;
        this.isList = isList;
        this.operands = operands;
        this.meaning = meaning;
        this.readers = readers;
    }

    /**
     * The slot of the INTERVAL of the values of {@code timestampType} around the instant of {@code cursor}, a scalar
     * sub-query: from the first one not before it to the last one not after it, NULL without a row.
     */
    static NativeSlot bounds(BoundExpression cursor, int timestampType) {
        final int position = cursor.getPosition();
        return new NativeSlot(ColumnType.INTERVAL_RAW, false, listOf(cursor), timestampType,
                () -> NativeCursorReader.bounds(position, timestampType));
    }

    /**
     * A slot without a value, which no instruction reads: opening the function of {@code call} makes the checks that
     * fail the query before its first row.
     */
    static NativeSlot check(FunctionExpression call) {
        return new NativeSlot(ColumnType.LONG, true, listOf(call), CHECKS, CHECKS);
    }

    /**
     * The slot of the clock of the execution, a timestamp of {@code type}.
     */
    static NativeSlot now(int type) {
        return new NativeSlot(type, false, new ObjList<>(), NOW, () -> NOW);
    }

    /**
     * The slot of the value of {@code cursor}, a scalar sub-query, to compare with in {@code type}. {@code rounding}: how
     * a text becomes a timestamp; that of {@link Rounding#EXACT} is a list.
     */
    static NativeSlot scalar(BoundExpression cursor, int type, Rounding rounding) {
        final int position = cursor.getPosition();
        final boolean isList = rounding == Rounding.EXACT;
        return new NativeSlot(isList ? ColumnType.LONG : type, isList, listOf(cursor), new Scalar(type, rounding),
                () -> NativeCursorReader.scalar(position, type, rounding));
    }

    /**
     * The slot of the texts that {@code cursor}, the sub-query of an IN, returns in its first column.
     */
    static NativeSlot texts(BoundExpression cursor) {
        final int position = cursor.getPosition();
        return new NativeSlot(ColumnType.STRING, true, listOf(cursor), "texts", () -> NativeCursorReader.texts(position));
    }

    /**
     * The slot of the value of {@code expression}, in its type, or as text for a SYMBOL.
     */
    static NativeSlot value(BoundExpression expression) {
        final int type = expression.getDataType();
        if (expression instanceof CursorExpression cursor && ColumnType.isTimestamp(type) && cursor.getPlan().getOutput().getColumnType(0) == type) {
            // the timestamp that a comparison reads, whose sub-query the binder leaves without a type
            return scalar(new CursorExpression().of(cursor.getSubquery(), cursor.getPosition()), type, Rounding.NONE);
        }
        return new NativeSlot(ColumnType.isSymbol(type) ? ColumnType.STRING : type, false, listOf(expression), VALUE, () -> VALUE);
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof NativeSlot slot) || meaning == null || !meaning.equals(slot.meaning)
                || type != slot.type || isList != slot.isList || operands.size() != slot.operands.size()) {
            return false;
        }
        for (int i = 0, n = operands.size(); i < n; i++) {
            if (!hasSameValue(operands.getQuick(i), slot.operands.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    int getType() {
        return type;
    }

    @Override
    public int hashCode() {
        if (meaning == null) {
            return super.hashCode();
        }
        int hash = 31 * type + meaning.hashCode();
        for (int i = 0, n = operands.size(); i < n; i++) {
            hash = 31 * hash + LogicalPlans.hashOf(operands.getQuick(i));
        }
        return hash;
    }

    boolean isList() {
        return isList;
    }

    ObjList<BoundExpression> getOperands() {
        return operands;
    }

    boolean isCheck() {
        return readers == CHECKS;
    }

    boolean isValue() {
        return meaning == VALUE;
    }

    Reader newReader() {
        return readers.get();
    }

    /**
     * Whether the expressions have the same value in every execution.
     */
    private static boolean hasSameValue(BoundExpression expression, BoundExpression other) {
        if (expression == other) {
            return true;
        }
        if (expression instanceof CursorExpression cursor && other instanceof CursorExpression otherCursor) {
            return cursor.getSubquery() == otherCursor.getSubquery() && cursor.getSubquery().isStable() && cursor.getDataType() == otherCursor.getDataType();
        }
        return !expression.isVolatile() && LogicalPlans.isSameExpression(expression, other);
    }

    private static ObjList<BoundExpression> listOf(BoundExpression operand) {
        final ObjList<BoundExpression> operands = new ObjList<>(1);
        operands.add(operand);
        return operands;
    }

    @FunctionalInterface
    interface Reader {
        /**
         * Appends the values of the slot to {@code values} and returns their number. {@code operands} are the functions
         * of the slot's operands, which the execution has initialized. A read that a wait suspends runs again with the
         * values it appended, and the reader goes on from there.
         */
        int read(ObjList<Function> operands, SqlExecutionContext context, ColumnBuffer values) throws SqlException;

        /**
         * Reads the values of the slot into {@code target} and returns their number. The default opens
         * {@code target}'s buffer, delegates to {@link #read}, and publishes the buffer.
         */
        default int readInto(ObjList<Function> operands, SqlExecutionContext context, SlotValue target) throws SqlException {
            final ColumnBuffer values = target.openBuffer(context);
            final int count = read(operands, context, values);
            if (values != null) {
                target.publishBuffer();
            }
            return count;
        }

        /**
         * Ends the read, which may not have completed.
         */
        default @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }
    }

    /**
     * How the text that a scalar sub-query returns becomes a timestamp of lower precision to compare with.
     */
    enum Rounding {
        /**
         * The sub-query returns no text, or the comparison is not one of timestamps.
         */
        NONE,
        /**
         * To the last timestamp not after the text.
         */
        DOWN,
        /**
         * To the first timestamp not before the text.
         */
        UP,
        /**
         * Not at all: the slot holds no value for a text between two timestamps, which is equal to neither.
         */
        EXACT
    }

    /**
     * The value of a scalar sub-query as {@code type}.
     */
    private record Scalar(int type, Rounding rounding) {
    }
}
