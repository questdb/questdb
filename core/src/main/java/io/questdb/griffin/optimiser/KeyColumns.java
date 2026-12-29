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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.Decimals;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

/**
 * Computes the sides of an equality as columns that a join can key on, for the passes that key joins on expressions.
 * <p>
 * An input may compute a side for rows that no pair needs, so the side has one value for a row and cannot fail. Where a
 * step of the join NULL-extends the input, the side must be NULL over a row of NULLs, as the column of a NULL-extended
 * row is; {@code coalesce(b.y, 0)} is not. The keys of the two sides must match exactly where {@code =} holds, see
 * {@link #keyType}: those of a DOUBLE do not, which {@code =} compares within a tolerance.
 */
final class KeyColumns implements Mutable {
    static final int NO_SOURCE = -1;
    private static final String COLUMN_NAME = "key";
    private final CharacterStore characterStore;
    private final OptimiserContext context;
    private final NullRowEvaluator nullRowEvaluator;
    // the projections over the inputs of joins that compute keys
    private final ObjList<ProjectPlan> projections = new ObjList<>();
    private final UniqueColumnNames takenNames;

    KeyColumns(OptimiserContext context, NullRowEvaluator nullRowEvaluator, CharacterStore characterStore, UniqueColumnNames takenNames) {
        this.context = context;
        this.nullRowEvaluator = nullRowEvaluator;
        this.characterStore = characterStore;
        this.takenNames = takenNames;
    }

    @Override
    public void clear() {
        projections.clear();
    }

    /**
     * Whether the side is a column of {@code output} that has the type, read as it is.
     */
    static boolean isColumn(BoundExpression side, OutputSchema output, int type) {
        return side.getDataType() == type && side instanceof ColumnExpression column
                && output.getColumnType(output.getColumnIndexById(column.getColumnId())) == type;
    }

    /**
     * Whether an input may compute the side for rows that no pair needs.
     */
    static boolean isComputable(BoundExpression side) {
        return SqlExecutionRequirements.isComputedAhead(side) && !side.isVolatile() && !Fallibility.mayFailOnColumnValue(side);
    }

    /**
     * Whether the conjunct is an equality of the server that may become a key, whatever it compares.
     */
    static boolean isEquality(BoundExpression conjunct) {
        return conjunct instanceof FunctionExpression call && "=".equals(call.getIntrinsicName()) && !call.isPolicyPredicate();
    }

    /**
     * Whether both sides have the same floating-point type (both FLOAT or both DOUBLE), where a join key compares raw
     * bits and must normalize {@code -0.0} to {@code +0.0} via {@code + 0.0} before hashing.
     */
    static boolean isFloatPair(int leftType, int rightType) {
        return leftType == rightType && LogicalPlans.isFloatingPoint(leftType);
    }

    static boolean isPlainColumn(BoundExpression side) {
        return side instanceof ColumnExpression column && !column.isCast();
    }

    /**
     * Whether the conjunct equates a plain floating-point column of the step's input with a plain column of the rows
     * before the step of the same floating-point type, so a filtering step can normalize {@code -0.0} to {@code +0.0}.
     */
    static boolean isNormalizedFloatStepKey(BoundExpression conjunct, OutputSchema output) {
        if (!isEquality(conjunct) || LogicalPlans.hasOuterColumn(conjunct)) {
            return false;
        }
        final FunctionExpression call = (FunctionExpression) conjunct;
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        if (!isPlainColumn(left) || !isPlainColumn(right) || !isFloatPair(left.getDataType(), right.getDataType())) {
            return false;
        }
        final int leftReads = LogicalPlans.columnReads(left, output);
        final int rightReads = LogicalPlans.columnReads(right, output);
        return leftReads == LogicalPlans.READS_OUTPUT_COLUMN && rightReads == LogicalPlans.READS_OTHER_COLUMN
                || leftReads == LogicalPlans.READS_OTHER_COLUMN && rightReads == LogicalPlans.READS_OUTPUT_COLUMN;
    }

    /**
     * Whether the conjunct equates a value of the input of a step, whose columns {@code output} has, with a value of the
     * rows before the step, so that the step can key on the two, see {@link StepKeyProjection}.
     */
    static boolean isStepKey(BoundExpression conjunct, OutputSchema output) {
        if (!isEquality(conjunct) || LogicalPlans.hasOuterColumn(conjunct)) {
            return false;
        }
        final FunctionExpression call = (FunctionExpression) conjunct;
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        final int leftReads = LogicalPlans.columnReads(left, output);
        final int rightReads = LogicalPlans.columnReads(right, output);
        return (leftReads == LogicalPlans.READS_OUTPUT_COLUMN && rightReads == LogicalPlans.READS_OTHER_COLUMN
                || leftReads == LogicalPlans.READS_OTHER_COLUMN && rightReads == LogicalPlans.READS_OUTPUT_COLUMN)
                && keyType(left.getDataType(), right.getDataType()) > -1
                && (isPlainColumn(left) || isComputable(left)) && (isPlainColumn(right) || isComputable(right));
    }

    /**
     * The type as which a value of {@code type} keys on one of {@code otherType}, so that their keys match exactly where
     * {@code =} holds, -1 for none: its own type where the columns of the two types do, see
     * {@link LogicalPlans#isKeyEqualityType}, but for DOUBLE and FLOAT; the wider one of two integers; and a DECIMAL that
     * holds the values of both for a DECIMAL and another one or an integer.
     */
    static int keyType(int type, int otherType) {
        if (LogicalPlans.isExactKeyType(type, otherType)) {
            return type;
        }
        if (LogicalPlans.isInteger(type) && LogicalPlans.isInteger(otherType)) {
            return Math.max(type, otherType);
        }
        final boolean isExact = (LogicalPlans.isInteger(type) || ColumnType.isDecimal(type)) && (LogicalPlans.isInteger(otherType) || ColumnType.isDecimal(otherType));
        return isExact ? commonDecimal(type, otherType) : -1;
    }

    /**
     * The DECIMAL type that holds every value of the two types, each a DECIMAL or an integer, -1 for none.
     */
    private static int commonDecimal(int type, int other) {
        final int size = DecimalUtil.getTypePrecisionScale(type);
        final int otherSize = DecimalUtil.getTypePrecisionScale(other);
        final int typeScale = Numbers.decodeHighShort(size);
        final int otherScale = Numbers.decodeHighShort(otherSize);
        final int scale = Math.max(typeScale, otherScale);
        final int precision = scale + Math.max(Numbers.decodeLowShort(size) - typeScale, Numbers.decodeLowShort(otherSize) - otherScale);
        return precision <= Decimals.MAX_PRECISION ? ColumnType.getDecimalType(precision, scale) : -1;
    }

    /**
     * Whether the condition reads rows of the input {@code source} that its own step or a RIGHT, FULL or SPLICE step
     * NULL-extends, whatever their order. The ON clause of {@code step} reads the rows before that step does.
     */
    private static boolean isNullExtended(JoinPlan join, int source, int step) {
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 1, n = inputs.size(); i < n; i++) {
            final JoinKind type = inputs.getQuick(i).getJoinType();
            if (i != step && (i == source ? type.isSlaveNulling() : type.isMasterNulling())) {
                return true;
            }
        }
        return false;
    }

    /**
     * The column of the input of the join that holds the side as {@code type}, which the input computes unless it has one,
     * see {@link #hasColumn}.
     */
    int columnOf(JoinPlan join, JoinInput input, BoundExpression side, int type) throws SqlException {
        if (isColumn(side, input.getSourceOutput(), type)) {
            return ((ColumnExpression) side).getColumnId();
        }
        final ProjectPlan projection;
        if (input.getInput() instanceof ProjectPlan project && projections.indexOf(project) > -1) {
            projection = project;
        } else {
            projection = context.firstColumns(input.getInput(), input.getSourceOutput().getColumnCount());
            projections.add(projection);
            input.setInput(projection);
        }
        final OutputSchema output = projection.getOutput();
        final int columnCount = output.getColumnCount();
        final int columnId = project(projection, side, type);
        if (output.getColumnCount() > columnCount) {
            join.getOutput().add(columnId, output.getColumnName(columnCount), output.getColumnType(columnCount), null, false, input.getBindingAlias());
        }
        return columnId;
    }

    /**
     * Whether the input {@code source} of the join holds the side as {@code type} or may compute it for a condition that
     * the ON clause of the input {@code step} states, {@link #NO_SOURCE} for one over the joined rows. The slave of a
     * temporal step stays the table that the step searches. A sub-query that reads the row of the inputs before it may
     * have a row where its rows without them have none, a count of 0, so that a step that NULL-extends it computes no
     * value of it.
     */
    boolean hasColumn(JoinPlan join, int source, BoundExpression side, int type, int step) {
        final JoinInput input = join.getInputs().getQuick(source);
        if (isColumn(side, input.getSourceOutput(), type)) {
            return true;
        }
        final JoinKind kind = input.getJoinType();
        return input.getInput() != null && !kind.isTemporal() && !(input.isDependent() && kind.isNulling()) && isComputable(side)
                && (!isNullExtended(join, source, step) || nullRowEvaluator.overNullRow(side) instanceof ConstantExpression constant && constant.isNull());
    }

    /**
     * Whether {@link #hasColumn} permits projecting a normalized {@code + 0.0} / {@code + 0.0f} key for a plain
     * floating-point column on {@code source}. Addition of {@code +0.0} is pure and null-propagating.
     */
    boolean hasNormalizedFloatColumn(JoinPlan join, int source, int step) {
        final JoinInput input = join.getInputs().getQuick(source);
        final JoinKind kind = input.getJoinType();
        return input.getInput() != null && !kind.isTemporal() && !(input.isDependent() && kind.isNulling());
    }

    /**
     * The column of {@code input} that holds {@code side + 0.0} (or {@code + 0.0f} for FLOAT), normalizing
     * {@code -0.0} to {@code +0.0} so bit-wise join hashing matches SQL equality on signed zeros.
     */
    int normalizedFloatColumnOf(JoinPlan join, JoinInput input, BoundExpression side, int type) throws SqlException {
        if (side instanceof ColumnExpression col && context.isNormalizedFloatKey(col.getColumnId())
                && isColumn(side, input.getSourceOutput(), type)) {
            return col.getColumnId();
        }
        final ProjectPlan projection;
        if (input.getInput() instanceof ProjectPlan project && projections.indexOf(project) > -1) {
            projection = project;
        } else {
            projection = context.firstColumns(input.getInput(), input.getSourceOutput().getColumnCount());
            projections.add(projection);
            input.setInput(projection);
        }
        final OutputSchema output = projection.getOutput();
        final int columnCount = output.getColumnCount();
        final int columnId = projectNormalizedFloat(projection, side, type);
        if (output.getColumnCount() > columnCount) {
            join.getOutput().add(columnId, output.getColumnName(columnCount), output.getColumnType(columnCount), null, false, input.getBindingAlias());
        }
        return columnId;
    }

    /**
     * Projects {@code value + 0.0} (DOUBLE) or {@code value + 0.0f} (FLOAT) onto {@code projection}, marking the
     * resulting column as a normalized float key in {@link OptimiserContext}.
     */
    int projectNormalizedFloat(ProjectPlan projection, BoundExpression value, int type) throws SqlException {
        final OutputSchema input = projection.getChild().getOutput();
        final ConstantExpression zero = ColumnType.tagOf(type) == ColumnType.FLOAT
                ? context.floatZero(value.getPosition())
                : context.doubleZero(value.getPosition());
        final BoundExpression normalized = context.bindCall("+", value.getPosition(), value, zero, input);
        final int columnId = project(projection, normalized, type);
        context.markNormalizedFloatKey(columnId);
        return columnId;
    }

    /**
     * The column in which the projection computes the value as {@code type}, a new one unless it has one already. It
     * computes a SYMBOL as its text, which takes no dictionary.
     */
    int project(ProjectPlan projection, BoundExpression value, int type) throws SqlException {
        if (ColumnType.isSymbol(type)) {
            type = ColumnType.VARCHAR;
        }
        final OutputSchema input = projection.getChild().getOutput();
        if (value.getDataType() != type) {
            value = context.bindCast(value, type, value.getPosition(), input);
        }
        final OutputSchema output = projection.getOutput();
        final ObjList<BoundExpression> expressions = projection.getExpressions();
        for (int i = input.getColumnCount(), n = expressions.size(); i < n; i++) {
            if (LogicalPlans.isSameExpression(expressions.getQuick(i), value)) {
                return output.getColumnId(i);
            }
        }
        final int columnId = context.newColumnId();
        final CharSequence name = takenNames.of(output).take(COLUMN_NAME, characterStore);
        takenNames.clear();
        expressions.add(value);
        output.add(columnId, name, type, false);
        return columnId;
    }
}
