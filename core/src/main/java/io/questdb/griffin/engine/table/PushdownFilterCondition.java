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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

/**
 * A condition of Parquet row group pruning via bloom filters, min/max statistics and null counts: an operation that
 * compares a column with values. {@code ParquetPushdownPlanning} derives the conditions,
 * {@code PushdownFilterConditionBuilder} builds them and {@link ParquetRowGroupFilter} prunes by them.
 * <p>
 * Not pooled: conditions are passed to RecordCursorFactory and live for the duration of query execution.
 */
public class PushdownFilterCondition implements QuietCloseable {
    // Operation types for pushdown filter conditions.
    // Keep in sync with FILTER_OP_* constants in parquet_read/mod.rs.
    // Range semantics (LT/LE/GT/GE): skip row group if
    //   LT: min >= val, LE: min > val, GT: max <= val, GE: max < val.
    // BETWEEN: auto-swaps bounds, skip if max_stat < min(a,b) || min_stat > max(a,b).
    public static final int OP_BETWEEN = 7;
    public static final int OP_EQ = 0;
    public static final int OP_GE = 4;
    public static final int OP_GT = 3;
    public static final int OP_IS_NOT_NULL = 6;
    public static final int OP_IS_NULL = 5;
    public static final int OP_LE = 2;
    public static final int OP_LT = 1;
    // Not an op the native side knows about: it marks a condition that cannot be pushed down.
    public static final int OP_UNSUPPORTED = -1;
    private final CharSequence columnName;
    private final int columnType;
    // Stable writer index (column id) of the filtered column. The Parquet file stores
    // this id per column, so native-table row-group pruning resolves the Parquet column
    // by id rather than by name -- a rename leaves the frozen Parquet name stale, which
    // would otherwise resolve to the wrong column (or a name collision) and skip rows.
    private final int columnWriterIndex;
    private final int operationType;
    private final TemporalReading temporalReading;
    private final ObjList<Function> valueFunctions = new ObjList<>();
    // Set when the condition stands for a negated range comparison: NULL rows satisfy it as well, so it prunes
    // only row groups without NULLs.
    private boolean isNullMatching;
    // Set when value serialization declined this condition AND every one of its values is a
    // compile-time constant, so re-running it cannot reach a different answer.
    // ParquetRowGroupFilter.prepareFilterList runs once per parquet partition and re-raised the
    // same ImplicitCastException every time - a string bound on a TIMESTAMP column arrives as a
    // StrConstant whose getLong() throws - which over thousands of partitions is thousands of
    // exceptions for one permanent answer. A bind variable is a RUNTIME constant, not a
    // constant, so a value that can be re-bound is never cached.
    private boolean isSerializationDeclined;

    public PushdownFilterCondition(CharSequence columnName, int columnWriterIndex, int columnType) {
        this(columnName, columnWriterIndex, columnType, OP_EQ);
    }

    public PushdownFilterCondition(CharSequence columnName, int columnWriterIndex, int columnType, int operationType) {
        this(columnName, columnWriterIndex, columnType, operationType, TemporalReading.EXACT);
    }

    /**
     * @param temporalReading how the comparison reads a value finer than a TIMESTAMP or DATE column, which the
     *                        pruner rounds to the column's precision so, see {@link #getTemporalReading}
     */
    public PushdownFilterCondition(CharSequence columnName, int columnWriterIndex, int columnType, int operationType, TemporalReading temporalReading) {
        this.columnName = Chars.toString(columnName);
        this.columnWriterIndex = columnWriterIndex;
        this.columnType = columnType;
        this.operationType = operationType;
        this.temporalReading = temporalReading;
    }

    /**
     * Whether a DECIMAL value of {@code valueType} has the storage tag and scale of a DECIMAL column of
     * {@code columnType}, so the pruner reads it against the column's statistics as it is.
     */
    public static boolean isSameDecimalStorage(int columnType, int valueType) {
        return ColumnType.tagOf(columnType) == ColumnType.tagOf(valueType)
                && ColumnType.getDecimalScale(columnType) == ColumnType.getDecimalScale(valueType);
    }

    public void addValueFunction(Function valueFunction) {
        valueFunctions.add(valueFunction);
    }

    @Override
    public void close() {
        Misc.freeObjListAndClear(valueFunctions);
    }

    public CharSequence getColumnName() {
        return columnName;
    }

    public int getColumnType() {
        return columnType;
    }

    public int getColumnWriterIndex() {
        return columnWriterIndex;
    }

    public int getOperationType() {
        return operationType;
    }

    /**
     * How the comparison reads a value that spells an instant finer than the TIMESTAMP or DATE column, as its
     * factory declares it for the value, see {@link io.questdb.griffin.FunctionFactory#getTemporalReading}: the
     * pruner rounds such a value to the column's precision as the reading says, so it keeps every row group with a
     * row the comparison keeps.
     */
    public TemporalReading getTemporalReading() {
        return temporalReading;
    }

    public ObjList<Function> getValueFunctions() {
        return valueFunctions;
    }

    /**
     * Reports whether every value is a compile-time constant, i.e. whether an outcome computed
     * from the values holds for the life of the condition. A bind variable is a runtime
     * constant and answers false.
     */
    public boolean hasConstantValuesOnly() {
        for (int i = 0, n = valueFunctions.size(); i < n; i++) {
            if (!valueFunctions.getQuick(i).isConstant()) {
                return false;
            }
        }
        return true;
    }

    public void init(SqlExecutionContext executionContext) throws SqlException {
        for (int i = 0, n = valueFunctions.size(); i < n; i++) {
            valueFunctions.getQuick(i).init(null, executionContext);
        }
    }

    public boolean isNullMatching() {
        return isNullMatching;
    }

    public boolean isSerializationDeclined() {
        return isSerializationDeclined;
    }

    public void setNullMatching() {
        isNullMatching = true;
    }

    public void setSerializationDeclined() {
        isSerializationDeclined = true;
    }
}
