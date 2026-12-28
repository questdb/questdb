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

package io.questdb.griffin.batch.plan;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import org.jetbrains.annotations.Nullable;

/**
 * The output metadata of the plan's nodes, which a node lays out from the logical plan as the planner constructs it,
 * see invariant I4 of {@code physical-plan.md}, and the check that each build of the node agrees with it.
 */
public final class PlanMetadata {

    private PlanMetadata() {
    }

    /**
     * The metadata of column {@code name} of {@code type} that a node computes as column {@code index} of
     * {@code output}: a computed column has no index and no static symbol table, and a RECORD the fields its schema
     * holds, as the function of a column of RECORDs reports them.
     */
    public static TableColumnMetadata computedColumn(String name, int type, OutputSchema output, int index) {
        return new TableColumnMetadata(name, type, IndexType.NONE, 0, false, computedFields(type, output, index));
    }

    /**
     * The fields of a value of {@code type} that a node computes as column {@code index} of {@code output}: those its
     * schema holds for a RECORD, as the function of a column of RECORDs reports them, and none for any other type.
     */
    public static @Nullable RecordMetadata computedFields(int type, OutputSchema output, int index) {
        final OutputSchema fields = ColumnType.tagOf(type) == ColumnType.RECORD ? output.getMetadata(index) : null;
        return fields != null ? FunctionInstantiator.recordMetadata(fields) : null;
    }

    /**
     * Whether column {@code index} of {@code declared} declares the fields that a value of {@code function}, which a
     * build made to compute the column, reports, if any.
     */
    public static boolean hasFieldsOf(RecordMetadata declared, int index, Function function) {
        final RecordMetadata fields = function.getMetadata();
        final RecordMetadata declaredFields = declared.getMetadata(index);
        return fields == null || declaredFields != null && isLaidOutAs(declaredFields, fields);
    }

    /**
     * Whether {@code function}, which a build made to compute column {@code index} of {@code declared}, reports what
     * the column declares: its static symbol table, and the fields of a value that has them. An assertion checks it at
     * each instantiation.
     */
    static boolean isComputedAs(RecordMetadata declared, int index, Function function) {
        final boolean isStatic = function instanceof SymbolFunction symbol && symbol.isSymbolTableStatic();
        return isStatic == declared.isSymbolTableStatic(index) && hasFieldsOf(declared, index, function);
    }

    /**
     * Whether {@code built}, the metadata a build lays out, has the columns {@code declared}, the node's, declares: the
     * same names, types, static symbol tables and designated timestamp, and the fields of each RECORD the build knows.
     * An assertion checks it at each instantiation.
     */
    static boolean isLaidOutAs(RecordMetadata declared, RecordMetadata built) {
        final int count = declared.getColumnCount();
        if (built.getColumnCount() != count || built.getTimestampIndex() != declared.getTimestampIndex()) {
            return false;
        }
        for (int i = 0; i < count; i++) {
            if (!Chars.equals(declared.getColumnName(i), built.getColumnName(i)) || declared.getColumnType(i) != built.getColumnType(i)
                    || declared.isSymbolTableStatic(i) != built.isSymbolTableStatic(i)) {
                return false;
            }
            final RecordMetadata fields = built.getMetadata(i);
            final RecordMetadata declaredFields = declared.getMetadata(i);
            if (fields != null && (declaredFields == null || !isLaidOutAs(declaredFields, fields))) {
                return false;
            }
        }
        return true;
    }
}
