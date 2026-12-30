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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What a program of the Rust expression engine reads besides the columns of its input and its constants. The lowering
 * collects it as it writes the program, and {@link NativeExecutionValues} provides it to each execution:
 * <ul>
 * <li>the {@link NativeSlot slots}, the values an execution fixes as it opens;
 * <li>the {@link ServerColumns server columns}, whose values Java computes, which the program reads as columns after those
 * of the input;
 * <li>the fields of the RECORD columns of the input, which the program reads as columns after the server columns;
 * <li>whether the program draws random values, from the sequence of the execution.
 * </ul>
 * The locals serve the lowering alone: a call that reads one of its arguments more than once evaluates it once, see
 * {@link NativeProgramWriter#let}, and reads it through a column expression that names the value.
 */
public final class NativeBindings {
    /**
     * The column ids of the locals, from here down, where no plan numbers a column.
     */
    private static final int LOCAL_COLUMN_ID = Integer.MAX_VALUE;
    private final IntList fieldColumns = new IntList();
    private final IntList fieldIndexes = new IntList();
    private final IntList locals = new IntList();
    private final ObjList<SymbolLookup> lookups = new ObjList<>();
    private final ObjList<BoundExpression> serverExpressions = new ObjList<>();
    private final ObjIntHashMap<NativeSlot> slotNumbers = new ObjIntHashMap<>();
    private final ObjList<NativeSlot> slots = new ObjList<>();
    private boolean isRandom;

    /**
     * The number of fields of RECORD columns the program reads.
     */
    public int getFieldCount() {
        return fieldColumns.size();
    }

    public boolean isRandom() {
        return isRandom;
    }

    /**
     * Takes from {@code expressions}, before their lowering, those that Java computes: the ones that call a function of
     * the server, and beside them the ones that draw random values, as the draws of a row and its calls keep their order.
     */
    void findServerExpressions(ObjList<BoundExpression> expressions, @Nullable SqlExecutionContext context) throws SqlException {
        boolean hasServerCalls = false;
        for (int i = 0, n = expressions.size(); i < n && !hasServerCalls; i++) {
            hasServerCalls = NativeExecutionLowering.callsServer(expressions.getQuick(i), context);
        }
        for (int i = 0, n = expressions.size(); i < n && hasServerCalls; i++) {
            final BoundExpression expression = expressions.getQuick(i);
            if ((expression.getFunctionFlags() & BoundExpression.RANDOM) != 0 || NativeExecutionLowering.callsServer(expression, context)) {
                NativeExpressionLowering.checkBatchRoutes(expression);
                serverExpressions.add(expression);
            }
        }
    }

    /**
     * The number of the INT field {@code field} of the RECORD column {@code column} of the input, which the program
     * reads as the column of that number after the server columns.
     */
    int field(int column, int field) {
        for (int i = 0, n = fieldColumns.size(); i < n; i++) {
            if (fieldColumns.getQuick(i) == column && fieldIndexes.getQuick(i) == field) {
                return i;
            }
        }
        fieldColumns.add(column);
        fieldIndexes.add(field);
        return fieldColumns.size() - 1;
    }

    public int getFieldColumn(int number) {
        return fieldColumns.getQuick(number);
    }

    int getFieldIndex(int number) {
        return fieldIndexes.getQuick(number);
    }

    /**
     * The instruction whose value {@code column} names, or -1 for a column of the input.
     */
    int getLocal(ColumnExpression column) {
        final int number = LOCAL_COLUMN_ID - column.getColumnId();
        return number < locals.size() ? locals.getQuick(number) : -1;
    }

    /**
     * The comparisons of SYMBOL columns with values whose keys the dictionaries tell.
     */
    ObjList<SymbolLookup> getLookups() {
        return lookups;
    }

    /**
     * The expressions of the server columns, by their number.
     */
    ObjList<BoundExpression> getServerExpressions() {
        return serverExpressions;
    }

    ObjList<NativeSlot> getSlots() {
        return slots;
    }

    /**
     * An expression that names the value of {@code instruction}, of {@code type}, which a LET evaluates before.
     */
    ColumnExpression local(int instruction, int type, int position) {
        locals.add(instruction);
        return new ColumnExpression().of(LOCAL_COLUMN_ID - locals.size() + 1, type, position);
    }

    /**
     * Whether Java computes values for the program, which call functions of the server.
     */
    public boolean hasServerColumns() {
        return serverExpressions.size() > 0;
    }

    /**
     * Adds {@code lookup} and returns the name by which the program reads its keys.
     */
    long lookUp(SymbolLookup lookup) {
        lookups.add(lookup);
        return lookup.id();
    }

    void markRandom() {
        isRandom = true;
    }

    /**
     * The number of {@code slot}, one for all slots that are equal.
     */
    int slot(NativeSlot slot) {
        final int index = slotNumbers.keyIndex(slot);
        if (index < 0) {
            return slotNumbers.valueAt(index);
        }
        slotNumbers.putAt(index, slot, slots.size());
        slots.add(slot);
        return slots.size() - 1;
    }
}
