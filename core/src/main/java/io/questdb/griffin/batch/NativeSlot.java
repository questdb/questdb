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
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.function.Supplier;

/**
 * What one slot of a program of the Rust expression engine holds: a value, or a list of values, that an execution fixes
 * as it opens, see {@code qdbr/src/kernel/expr/slots.rs}. The plan keeps the expressions the slot reads its values
 * from, none of which reads a row, and how; {@link NativeSlotValues} instantiates them and reads them once for
 * each execution, whatever the number of drivers.
 */
public final class NativeSlot {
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
    private final ObjList<BoundExpression> operands;
    private final Supplier<Reader> readers;
    private final int type;

    /**
     * {@code readers} makes the reader of one execution, which may keep what it reads from while a wait suspends the
     * read.
     */
    NativeSlot(int type, boolean isList, ObjList<BoundExpression> operands, Supplier<Reader> readers) {
        this.type = type;
        this.isList = isList;
        this.operands = operands;
        this.readers = readers;
    }

    /**
     * A slot without a value, which no instruction reads: opening the function of {@code call} makes the checks that
     * fail the query before its first row.
     */
    static NativeSlot check(FunctionExpression call) {
        final ObjList<BoundExpression> operands = new ObjList<>(1);
        operands.add(call);
        return new NativeSlot(ColumnType.LONG, true, operands, CHECKS);
    }

    /** The slot of the clock of the execution, a timestamp of {@code type}. */
    static NativeSlot now(int type) {
        return new NativeSlot(type, false, new ObjList<>(), () -> NOW);
    }

    /** The slot of the value of {@code expression}, in its type, or as text for a SYMBOL. */
    static NativeSlot value(BoundExpression expression) {
        final ObjList<BoundExpression> operands = new ObjList<>(1);
        operands.add(expression);
        final int type = expression.getDataType();
        return new NativeSlot(ColumnType.isSymbol(type) ? ColumnType.STRING : type, false, operands, () -> VALUE);
    }

    public int getType() {
        return type;
    }

    public boolean isList() {
        return isList;
    }

    /** The expression whose value the slot holds, or null when the slot computes something else from its operands. */
    @Nullable BoundExpression getValue() {
        return readers.get() == VALUE ? operands.getQuick(0) : null;
    }

    ObjList<BoundExpression> getOperands() {
        return operands;
    }

    boolean isCheck() {
        return readers == CHECKS;
    }

    boolean isNow() {
        return readers.get() == NOW;
    }

    Reader newReader() {
        return readers.get();
    }

    @FunctionalInterface
    interface Reader {
        /**
         * Appends the values of the slot to {@code values} and returns their number. {@code operands} are the functions
         * of the slot's operands, which the execution has initialized. A read that a wait suspends runs again with the
         * values it appended, and the reader goes on from there.
         */
        int read(ObjList<Function> operands, SqlExecutionContext context, ColumnBuffer values) throws SqlException;

        /** Ends the read, which may not have completed. */
        default @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }
    }
}
