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

package io.questdb.griffin.plan.logical;

import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.griffin.OperatorExpression;
import io.questdb.griffin.OperatorRegistry;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.function.IntPredicate;

/**
 * Renders a bound logical plan as an indented tree. Each node prints its operator and the
 * attributes that decide its semantics; expressions refer to columns by name. Sub-query plans
 * print after the main tree as numbered sections, each with its own column namespace.
 */
public final class LogicalPlanPrinter {
    private final IntObjHashMap<CharSequence> columnNames = new IntObjHashMap<>();
    private final IntObjHashMap<CharSequence> columnQualifiers = new IntObjHashMap<>();
    // the hidden columns that an input of a join computes, which the text of a join key spells out
    private final IntObjHashMap<BoundExpression> computedKeys = new IntObjHashMap<>();
    private final ObjList<QueryModel> ownSubqueryNumbers = new ObjList<>();
    private final StringSink sink = new StringSink();
    private final ObjList<LogicalPlan> subqueries = new ObjList<>();
    private boolean isSqlForm;
    // the sub-queries the text methods have numbered, by the parsed sub-query each binds, each at its number less one
    private ObjList<QueryModel> subqueryNumbers = ownSubqueryNumbers;

    public CharSequence print(LogicalPlan root) {
        isSqlForm = false;
        sink.clear();
        subqueries.clear();
        printTree(root);
        for (int i = 0; i < subqueries.size(); i++) {
            sink.put("Subquery #").put(i + 1).put(":\n");
            printTree(subqueries.getQuick(i));
        }
        return sink;
    }

    public CharSequence aggregatesText(GroupingPlan plan) {
        sink.clear();
        aggregates(plan, false);
        return sink;
    }

    /**
     * The columns of {@code schema}, each followed by {@code ::TYPE}, its type in {@code to}, where {@code isCast}
     * accepts its index.
     */
    public CharSequence castText(OutputSchema schema, ColumnTypes to, IntPredicate isCast) {
        sink.clear();
        sink.put('[');
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            column(schema.getColumnId(i));
            if (isCast.test(i)) {
                sink.put("::").put(ColumnType.nameOf(to.getColumnType(i)));
            }
        }
        sink.put(']');
        return sink;
    }

    /**
     * The conjunction of {@code conjuncts} as SQL writes it, with a conjunct that binds looser than AND in parentheses.
     */
    public CharSequence conjunctionText(ObjList<BoundExpression> conjuncts) {
        sink.clear();
        final int precedence = OperatorExpression.getRegistry().getOperatorDefinition("and").precedence;
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (i > 0) {
                sink.put(" AND ");
            }
            sqlOperand(conjuncts.getQuick(i), precedence, false);
        }
        return sink;
    }

    public CharSequence expressionText(BoundExpression expression) {
        sink.clear();
        expression(expression);
        return sink;
    }

    public CharSequence windowJoinRange(WindowJoinStep step) {
        sink.clear();
        sink.put("between ");
        windowJoinBound(step.getLo(), step.getLoExpression(), -step.getLoSign(), step.getLoTimeUnit(), true);
        sink.put(" and ");
        windowJoinBound(step.getHi(), step.getHiExpression(), step.getHiSign(), step.getHiTimeUnit(), false);
        return sink;
    }

    public CharSequence windowJoinValues(WindowJoinStep step, OutputSchema output) {
        sink.clear();
        sink.put('[');
        for (int i = 0, n = step.getAggregates().size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            named(step.getAggregates().getQuick(i), output, output.getColumnIndexById(step.getAggregateColumnIds().getQuick(i)), false);
        }
        sink.put(']');
        return sink;
    }

    private void windowJoinBound(long value, BoundExpression expression, int sign, char unit, boolean isLower) {
        if (expression == null) {
            frameBound(isLower ? -value : value, unit);
            return;
        }
        expression(expression);
        if (unit != 0) {
            sink.put(unit);
        }
        sink.put(sign < 0 ? " preceding" : " following");
    }

    public CharSequence expressionsText(ObjList<? extends BoundExpression> expressions) {
        sink.clear();
        expressions(expressions);
        return sink;
    }

    public CharSequence frameText(WindowSpec spec) {
        sink.clear();
        frame(spec);
        return sink;
    }

    public CharSequence groupingKeysText(GroupingPlan plan) {
        sink.clear();
        groupingKeys(plan, false);
        return sink;
    }

    /**
     * The equalities of the join keys, master column first, joined by {@code AND}.
     */
    public CharSequence joinKeysText(ObjList<JoinKey> keys) {
        sink.clear();
        for (int i = 0, n = keys.size(); i < n; i++) {
            joinKey(i, keys.getQuick(i).getMasterColumnId(), keys.getQuick(i).getSlaveColumnId());
        }
        return sink;
    }

    /**
     * The equalities of the keys of a WINDOW JOIN step in the same way, see {@link WindowJoinStep#getMasterKeyColumnIds}.
     */
    public CharSequence joinKeysText(WindowJoinStep step) {
        sink.clear();
        for (int i = 0, n = step.getMasterKeyColumnIds().size(); i < n; i++) {
            joinKey(i, step.getMasterKeyColumnIds().getQuick(i), step.getSlaveKeyColumnIds().getQuick(i));
        }
        return sink;
    }

    /**
     * Registers the column names of the plan under {@code root} for the text methods, whose text is valid until the
     * next call. The text methods print expressions as SQL writes them and leave out an alias that only repeats the
     * name of its function, and cite a sub-query by its number, see {@link #subqueryNumber}, which they number as
     * {@code enclosing} does, the printer of the plan that reads {@code root} as a sub-query, or anew when null.
     */
    public void of(LogicalPlan root, @Nullable LogicalPlanPrinter enclosing) {
        isSqlForm = true;
        sink.clear();
        subqueries.clear();
        columnNames.clear();
        columnQualifiers.clear();
        computedKeys.clear();
        if (enclosing != null) {
            subqueryNumbers = enclosing.subqueryNumbers;
        } else {
            ownSubqueryNumbers.clear();
            subqueryNumbers = ownSubqueryNumbers;
        }
        registerNames(root);
    }

    public CharSequence outputNamesText(OutputSchema output) {
        sink.clear();
        outputNames(output);
        return sink;
    }

    public CharSequence partitionKeysText(WindowSpec spec) {
        return expressionsText(spec.getPartitionBy());
    }

    public CharSequence projectionText(ProjectPlan project) {
        sink.clear();
        projection(project, false);
        return sink;
    }

    public CharSequence sortKeysText(SortPlan sort) {
        sink.clear();
        sortKeys(sort);
        return sink;
    }

    /**
     * The number of {@code subquery} in the text methods: the sub-queries of a statement number in the order their
     * number is first asked for, and the sub-queries that bind one sub-query of the SQL text share its number, see
     * {@link Subquery#getSource}.
     */
    public int subqueryNumber(Subquery subquery) {
        final int index = subqueryNumbers.indexOf(subquery.getSource());
        if (index >= 0) {
            return index + 1;
        }
        subqueryNumbers.add(subquery.getSource());
        return subqueryNumbers.size();
    }

    /**
     * The function at {@code index} of the window, with IGNORE NULLS when its window ignores them, and its alias.
     */
    public CharSequence windowFunctionText(WindowPlan window, int index) {
        sink.clear();
        final FunctionExpression function = window.getFunctions().getQuick(index);
        function(function);
        if (window.getSpecs().getQuick(index).isIgnoreNulls()) {
            sink.put(" ignore nulls");
        }
        final OutputSchema output = window.getOutput();
        final CharSequence name = output.getColumnName(output.getColumnIndexById(window.getFunctionColumnIds().getQuick(index)));
        if (!Chars.equals(name, function.getName())) {
            sink.put(" AS ").put(name);
        }
        return sink;
    }

    public CharSequence windowOrderText(WindowSpec spec) {
        sink.clear();
        windowOrder(spec);
        return sink;
    }

    private static boolean isOperator(CharSequence name) {
        return !name.isEmpty() && !Character.isLetterOrDigit(name.charAt(0)) && name.charAt(0) != '_';
    }

    private static boolean isCast(FunctionExpression function) {
        return function.getArgumentCount() == 2 && Chars.equals(function.getName(), "cast") && function.argumentAt(1) instanceof TypeExpression;
    }

    private static boolean isComparison(int precedence) {
        final OperatorRegistry registry = OperatorExpression.getRegistry();
        return precedence >= registry.getOperatorDefinition("in").precedence && precedence <= registry.getOperatorDefinition("=").precedence;
    }

    private static boolean isNegatablePredicate(BoundExpression expression) {
        return expression instanceof FunctionExpression function && isPredicate(function);
    }

    private static boolean isNullTest(FunctionExpression function) {
        return function.getArgumentCount() == 2
                && (Chars.equals(function.getName(), "=") || Chars.equals(function.getName(), "!="))
                && function.argumentAt(1) instanceof ConstantExpression constant
                && ColumnType.tagOf(constant.getDataType()) == ColumnType.NULL;
    }

    private static boolean isPolicyText(FunctionExpression function) {
        return function.getOverload().getImplementation() instanceof PolicyTextFunctionFactory;
    }

    private static boolean isPredicate(FunctionExpression function) {
        final String name = function.getName();
        final int count = function.getArgumentCount();
        return Chars.equals(name, "in") && count >= 2
                || Chars.equals(name, "between") && count == 3
                || (Chars.equals(name, "like") || Chars.equals(name, "ilike")) && count == 2;
    }

    /**
     * The precedence of the expression's SQL form in the SQL parser's operator registry, larger binding looser, or 0
     * when it prints as a call or a value, which never needs parentheses.
     */
    private static int sqlPrecedence(BoundExpression expression) {
        if (!(expression instanceof FunctionExpression function)) {
            return 0;
        }
        if (isPolicyText(function)) {
            return sqlPrecedence(function.argumentAt(0));
        }
        final OperatorRegistry registry = OperatorExpression.getRegistry();
        final String name = function.getName();
        final int count = function.getArgumentCount();
        if (isCast(function)) {
            return registry.getOperatorDefinition("::").precedence;
        }
        if (count == 1 && (Chars.equals(name, "-") || Chars.equals(name, "~"))) {
            return registry.unaryMinus.precedence;
        }
        if (isNullTest(function)) {
            return registry.getOperatorDefinition("=").precedence;
        }
        if (count == 1 && Chars.equals(name, "not")) {
            return isNegatablePredicate(function.argumentAt(0))
                    ? sqlPrecedence(function.argumentAt(0)) : registry.getOperatorDefinition("not").precedence;
        }
        if (isPredicate(function) || count == 2 && (isOperator(name) || Chars.equals(name, "or"))
                || count >= 2 && Chars.equals(name, "and")) {
            final OperatorExpression operator = registry.getOperatorDefinition(name);
            return operator != null ? operator.precedence : 0;
        }
        return 0;
    }

    private void aggregates(GroupingPlan plan, boolean isDefaultAliasPrinted) {
        final int keyCount = plan.getGroupingExpressions().size();
        sink.put('[');
        for (int i = 0, n = plan.getAggregates().size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            named(plan.getAggregates().getQuick(i), plan.getOutput(), keyCount + i, isDefaultAliasPrinted);
        }
        sink.put(']');
    }

    private void attribute(int depth, String name) {
        indent(depth + 1);
        sink.put(name).put(": ");
    }

    private void column(int columnId) {
        final CharSequence name = columnNames.get(columnId);
        if (name == null) {
            sink.put('#').put(columnId);
            return;
        }
        final CharSequence qualifier = columnQualifiers.get(columnId);
        if (qualifier != null) {
            sink.put(qualifier).put('.');
        }
        sink.put(name);
    }

    private void columnList(IntList columnIds) {
        sink.put('[');
        for (int i = 0, n = columnIds.size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            column(columnIds.getQuick(i));
        }
        sink.put(']');
    }

    /**
     * Prints a constant; a NULL of text, INT or CHAR prints as legacy's plan prints it, not as a value.
     */
    private void constant(ConstantExpression constant) {
        final int type = constant.getDataType();
        switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL -> sink.put("null");
            case ColumnType.BOOLEAN -> sink.put(constant.getLongValue() != 0);
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.LONG, ColumnType.DATE ->
                    sink.put(constant.getLongValue());
            case ColumnType.INT -> sink.put((int) constant.getLongValue());
            case ColumnType.CHAR -> {
                final char value = (char) constant.getLongValue();
                if (value == 0) {
                    sink.put("'\\u0000'");
                } else {
                    sink.put('\'').put(value).put('\'');
                }
            }
            case ColumnType.FLOAT -> sink.put(constant.getFloatValue());
            case ColumnType.DOUBLE -> sink.put(constant.getDoubleValue());
            case ColumnType.ARRAY_STRING -> sink.put('\'').put(constant.getStringArrayValue().text()).put('\'');
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR -> {
                final CharSequence value = constant.getText();
                if (value == null) {
                    sink.put(ColumnType.tagOf(type) == ColumnType.SYMBOL ? "null::symbol" : "null");
                } else {
                    sink.put('\'').put(value).put('\'');
                }
            }
            case ColumnType.TIMESTAMP -> {
                if (constant.getTimestampText() != null) {
                    sink.put('\'').put(constant.getTimestampText()).put('\'');
                } else {
                    sink.put(constant.getLongValue());
                }
                sink.put("::").put(ColumnType.nameOf(type));
            }
            default -> sink.put(ColumnType.nameOf(type)).put(" constant");
        }
    }

    private void expression(BoundExpression expression) {
        switch (expression) {
            case null -> sink.put("null");
            case ColumnExpression column -> column(column.getColumnId());
            case ConstantExpression constant -> constant(constant);
            case BindVariableExpression bind -> sink.put(bind.getName());
            case CursorExpression cursor -> {
                if (isSqlForm) {
                    sink.put("(subquery #").put(subqueryNumber(cursor.getSubquery())).put(')');
                } else {
                    subqueries.add(cursor.getPlan());
                    sink.put("(subquery #").put(subqueries.size()).put(')');
                }
            }
            case FunctionExpression function -> function(function);
            case OuterColumnExpression outer -> {
                sink.put("outer(");
                column(outer.getColumnId());
                sink.put(')');
            }
            case TypeExpression type -> sink.put(ColumnType.nameOf(type.getDataType()));
        }
    }

    private void expressions(ObjList<? extends BoundExpression> expressions) {
        sink.put('[');
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            expression(expressions.getQuick(i));
        }
        sink.put(']');
    }

    private void frame(WindowSpec spec) {
        switch (spec.getFramingMode()) {
            case WindowExpression.FRAMING_ROWS -> sink.put("rows");
            case WindowExpression.FRAMING_GROUPS -> sink.put("groups");
            default -> sink.put("range");
        }
        sink.put(" between ");
        if (spec.isPeerRange() || spec.getFramingMode() == WindowExpression.FRAMING_GROUPS || spec.isBatchExtendedFrame()) {
            frameBound(spec, true);
            sink.put(" and ");
            frameBound(spec, false);
        } else {
            frameBound(spec.getRowsLo(), spec.getRowsLoExprTimeUnit());
            sink.put(" and ");
            frameBound(spec.getRowsHi(), spec.getRowsHiExprTimeUnit());
        }
        switch (spec.getExclusionKind()) {
            case WindowExpression.EXCLUDE_CURRENT_ROW -> sink.put(" exclude current row");
            case WindowExpression.EXCLUDE_GROUP -> sink.put(" exclude group");
            case WindowExpression.EXCLUDE_TIES -> sink.put(" exclude ties");
            default -> {
            }
        }
    }

    private void frameBound(WindowSpec spec, boolean isLower) {
        final byte kind = isLower ? spec.getLoBoundKind() : spec.getHiBoundKind();
        switch (kind) {
            case WindowSpec.BOUND_UNBOUNDED_PRECEDING -> sink.put("unbounded preceding");
            case WindowSpec.BOUND_UNBOUNDED_FOLLOWING -> sink.put("unbounded following");
            case WindowSpec.BOUND_CURRENT_ROW -> sink.put("current row");
            case WindowSpec.BOUND_PRECEDING, WindowSpec.BOUND_FOLLOWING -> {
                if (spec.isPeerRange()) {
                    final long l0 = isLower ? spec.getRangeLoL0() : spec.getRangeHiL0();
                    final long l1 = isLower ? spec.getRangeLoL1() : spec.getRangeHiL1();
                    final long l2 = isLower ? spec.getRangeLoL2() : spec.getRangeHiL2();
                    final long l3 = isLower ? spec.getRangeLoL3() : spec.getRangeHiL3();
                    appendRangeMagnitude(spec.getRangeOrderType(), l0, l1, l2, l3);
                } else {
                    final long value = isLower ? spec.getRowsLo() : spec.getRowsHi();
                    final long mag = value == Long.MIN_VALUE ? Long.MAX_VALUE : Math.abs(value);
                    sink.put(mag);
                }
                sink.put(kind == WindowSpec.BOUND_PRECEDING ? " preceding" : " following");
            }
            default -> throw new AssertionError("unexpected bound kind: " + kind);
        }
    }

    private void appendRangeMagnitude(int orderType, long l0, long l1, long l2, long l3) {
        switch (ColumnType.tagOf(orderType)) {
            case ColumnType.FLOAT, ColumnType.DOUBLE -> sink.put(Double.longBitsToDouble(l0));
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 ->
                    appendNonNegativeLongDecimal(l0, ColumnType.getDecimalScale(orderType));
            case ColumnType.DECIMAL128 -> appendUnsignedDecimal(ColumnType.getDecimalScale(orderType), l0, l1, 0, 0);
            case ColumnType.DECIMAL256 -> appendUnsignedDecimal(ColumnType.getDecimalScale(orderType), l0, l1, l2, l3);
            default -> sink.put(l0);
        }
    }

    private void appendNonNegativeLongDecimal(long magnitude, int scale) {
        if (scale == 0) {
            sink.put(magnitude);
            return;
        }
        sink.put(BigDecimal.valueOf(magnitude, scale).toPlainString());
    }

    private void appendUnsignedDecimal(int scale, long l0, long l1, long l2, long l3) {
        final byte[] bytes = new byte[32];
        putBigEndianLong(bytes, 0, l3);
        putBigEndianLong(bytes, 8, l2);
        putBigEndianLong(bytes, 16, l1);
        putBigEndianLong(bytes, 24, l0);
        sink.put(new BigDecimal(new BigInteger(1, bytes), scale).toPlainString());
    }

    private static void putBigEndianLong(byte[] dst, int offset, long value) {
        dst[offset] = (byte) (value >>> 56);
        dst[offset + 1] = (byte) (value >>> 48);
        dst[offset + 2] = (byte) (value >>> 40);
        dst[offset + 3] = (byte) (value >>> 32);
        dst[offset + 4] = (byte) (value >>> 24);
        dst[offset + 5] = (byte) (value >>> 16);
        dst[offset + 6] = (byte) (value >>> 8);
        dst[offset + 7] = (byte) value;
    }

    private void frameBound(long value, char timeUnit) {
        if (value == Long.MIN_VALUE) {
            sink.put("unbounded preceding");
            return;
        }
        if (value == Long.MAX_VALUE) {
            sink.put("unbounded following");
            return;
        }
        if (value == 0) {
            sink.put("current row");
            return;
        }
        sink.put(Math.abs(value));
        if (timeUnit != 0) {
            sink.put(timeUnit);
        }
        sink.put(value < 0 ? " preceding" : " following");
    }

    private void function(FunctionExpression function) {
        if (isSqlForm) {
            sqlFunction(function);
            return;
        }
        final String name = function.getName();
        final int count = function.getArgumentCount();
        if (isOperator(name) && count == 2) {
            operand(function.argumentAt(0));
            sink.put(' ').put(name).put(' ');
            operand(function.argumentAt(1));
            return;
        }
        if (isOperator(name) && count == 1) {
            sink.put(name);
            operand(function.argumentAt(0));
            return;
        }
        call(function);
    }

    private void call(FunctionExpression function) {
        final FilteredAggregateFactory filter = function.getOverload().getFactory() instanceof FilteredAggregateFactory f ? f : null;
        sink.put(filter == null ? function.getName() : filter.getAggregateName()).put('(');
        final int count = function.getArgumentCount() - (filter == null ? 0 : 1);
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            expression(function.argumentAt(i));
        }
        sink.put(')');
        if (filter != null) {
            sink.put(" filter (where ");
            expression(function.argumentAt(count));
            sink.put(')');
        }
    }

    private void groupingKeys(GroupingPlan plan, boolean isDefaultAliasPrinted) {
        sink.put('[');
        for (int i = 0, n = plan.getGroupingExpressions().size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            named(plan.getGroupingExpressions().getQuick(i), plan.getOutput(), i, isDefaultAliasPrinted);
        }
        sink.put(']');
    }

    private void indent(int depth) {
        for (int i = 0; i < depth; i++) {
            sink.put("  ");
        }
    }

    private void joinKindName(JoinKind kind) {
        switch (kind) {
            case INNER -> sink.put("INNER");
            case LEFT_OUTER -> sink.put("LEFT");
            case RIGHT_OUTER -> sink.put("RIGHT");
            case FULL_OUTER -> sink.put("FULL");
            case CROSS -> sink.put("CROSS");
            case ASOF -> sink.put("ASOF");
            case LT -> sink.put("LT");
            case SPLICE -> sink.put("SPLICE");
            case UNNEST -> sink.put("UNNEST");
            case OUTER_CROSS -> sink.put("OUTER CROSS");
            case OUTER_LEFT -> sink.put("OUTER LEFT");
            case SEMI -> sink.put("SEMI");
            case ANTI -> sink.put("ANTI");
        }
    }

    private void joinKey(int index, int masterColumnId, int slaveColumnId) {
        if (index > 0) {
            sink.put(" AND ");
        }
        joinKeySide(masterColumnId, false);
        sink.put(" = ");
        joinKeySide(slaveColumnId, true);
    }

    private void joinKeySide(int columnId, boolean isRight) {
        final BoundExpression value = computedKeys.get(columnId);
        if (value == null) {
            column(columnId);
        } else {
            sqlOperand(value, OperatorExpression.getRegistry().getOperatorDefinition("=").precedence, isRight);
        }
    }

    private void keyPairs(ObjList<JoinKey> keys) {
        sink.put('[');
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            column(keys.getQuick(i).getSlaveColumnId());
            sink.put(" = ");
            column(keys.getQuick(i).getMasterColumnId());
        }
        sink.put(']');
    }

    private void named(BoundExpression expression, OutputSchema output, int index, boolean isDefaultAliasPrinted) {
        expression(expression);
        final CharSequence name = output.getColumnName(index);
        final CharSequence sourceName = switch (expression) {
            case ColumnExpression column -> columnNames.get(column.getColumnId());
            case FunctionExpression function when !isDefaultAliasPrinted -> function.getName();
            default -> null;
        };
        if (sourceName == null || !Chars.equals(name, sourceName)) {
            sink.put(" AS ").put(name);
        }
    }

    private void names(ObjList<CharSequence> names) {
        sink.put('[');
        for (int i = 0, n = names.size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            sink.put(names.getQuick(i));
        }
        sink.put(']');
    }

    private void operand(BoundExpression expression) {
        final boolean isNested = expression instanceof FunctionExpression function
                && isOperator(function.getName()) && function.getArgumentCount() > 1;
        if (isNested) {
            sink.put('(');
        }
        expression(expression);
        if (isNested) {
            sink.put(')');
        }
    }

    private void outputNames(OutputSchema output) {
        sink.put('[');
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            sink.put(output.getColumnName(i));
        }
        sink.put(']');
    }

    private void print(LogicalPlan plan, int depth) {
        indent(depth);
        switch (plan) {
            case ScanPlan scan -> printScan(scan, depth);
            case FunctionSourcePlan _ -> {
                sink.put("FunctionSource\n");
                attribute(depth, "columns");
                outputNames(plan.getOutput());
                sink.put('\n');
            }
            case FilterPlan filter -> {
                sink.put("Filter\n");
                attribute(depth, "predicate");
                expression(filter.getPredicate());
                sink.put('\n');
            }
            case ProjectPlan project -> {
                sink.put("Project\n");
                attribute(depth, "columns");
                projection(project, true);
                sink.put('\n');
            }
            case AggregatePlan aggregate -> {
                sink.put("Aggregate\n");
                printGrouping(aggregate, depth);
                if (aggregate.hasGroupingSets()) {
                    attribute(depth, "groupingSets");
                    sink.put(aggregate.getGroupingSets()).put('\n');
                }
            }
            case SampleByPlan sample -> {
                sink.put("SampleBy\n");
                attribute(depth, "period");
                sink.put(sample.getPeriodToken()).put('\n');
                printGrouping(sample, depth);
            }
            case DistinctPlan _ -> sink.put("Distinct\n");
            case DomainReadPlan _ -> {
                sink.put("DomainRead\n");
                attribute(depth, "columns");
                outputNames(plan.getOutput());
                sink.put('\n');
            }
            case SharedReadPlan _ -> {
                sink.put("SharedRead\n");
                attribute(depth, "columns");
                outputNames(plan.getOutput());
                sink.put('\n');
            }
            case SourceReadPlan read -> {
                sink.put("SourceRead\n");
                attribute(depth, "columns");
                outputNames(plan.getOutput());
                sink.put('\n');
                final CharSequence alias = read.getSource().getBindingAlias();
                if (alias != null) {
                    attribute(depth, "source");
                    sink.put(alias).put('\n');
                }
            }
            case FillPlan fill -> printFill(fill, depth);
            case WindowPlan window -> printWindow(window, depth);
            case JoinPlan join -> {
                printJoin(join, depth);
                return;
            }
            case WindowJoinPlan windowJoin -> {
                printWindowJoin(windowJoin, depth);
                return;
            }
            case HorizonJoinPlan horizon -> {
                printHorizonJoin(horizon, depth);
                return;
            }
            case LatestByPlan latest -> {
                sink.put("LatestBy\n");
                attribute(depth, "keys");
                columnList(latest.getKeyColumnIds());
                sink.put('\n');
                attribute(depth, "timestamp");
                column(latest.getTimestampColumnId());
                sink.put('\n');
            }
            case GuardedReadPlan read -> {
                sink.put("GuardedRead\n");
                attribute(depth, "guard");
                expression(read.getGuard());
                sink.put('\n');
            }
            case SetOperationPlan operation -> {
                setOperationName(operation.getOperation());
                sink.put('\n');
            }
            case SortPlan sort -> {
                sink.put("Sort\n");
                attribute(depth, "keys");
                sortKeys(sort);
                sink.put('\n');
            }
            case LimitPlan limit -> {
                sink.put("Limit\n");
                attribute(depth, "lo");
                expression(limit.getLo());
                sink.put('\n');
                if (limit.getHi() != null) {
                    attribute(depth, "hi");
                    expression(limit.getHi());
                    sink.put('\n');
                }
            }
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            print(plan.inputAt(i), depth + 1);
        }
    }

    private void printFill(FillPlan fill, int depth) {
        sink.put("Fill\n");
        attribute(depth, "values");
        names(fill.getTokens());
        sink.put('\n');
        if (fill.getFrom() != null) {
            attribute(depth, "from");
            expression(fill.getFrom());
            sink.put('\n');
        }
        if (fill.getTo() != null) {
            attribute(depth, "to");
            expression(fill.getTo());
            sink.put('\n');
        }
    }

    private void printGrouping(GroupingPlan aggregate, int depth) {
        attribute(depth, "keys");
        groupingKeys(aggregate, true);
        sink.put('\n');
        attribute(depth, "values");
        aggregates(aggregate, true);
        sink.put('\n');
    }

    private void printHorizonJoin(HorizonJoinPlan horizon, int depth) {
        sink.put("HorizonJoin\n");
        attribute(depth, "offsets");
        names(horizon.getOffsets());
        sink.put('\n');
        print(horizon.getMaster(), depth + 1);
        for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
            final HorizonJoinSlave slave = horizon.getSlaves().getQuick(i);
            attribute(depth, "keys");
            keyPairs(slave.getKeys());
            sink.put('\n');
            print(slave.getInput(), depth + 1);
        }
    }

    private void printJoin(JoinPlan join, int depth) {
        sink.put("Join\n");
        final ObjList<JoinInput> inputs = join.getOrderedInputs().size() > 0 ? join.getOrderedInputs() : join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            indent(depth + 1);
            if (i == 0) {
                sink.put("Master");
            } else {
                if (input.isDependent()) {
                    sink.put("DEPENDENT ");
                }
                joinKindName(input.getJoinType());
            }
            if (input.getBindingAlias() != null) {
                sink.put(' ').put(input.getBindingAlias());
            }
            sink.put('\n');
            if (input.isKeyed()) {
                attribute(depth + 1, "keys");
                keyPairs(input.getKeys());
                sink.put('\n');
            }
            if (input.getOnResidual() != null) {
                attribute(depth + 1, "on");
                expression(input.getOnResidual());
                sink.put('\n');
            }
            if (input.getPostJoinFilter() != null) {
                attribute(depth + 1, "filter");
                expression(input.getPostJoinFilter());
                sink.put('\n');
            }
            if (input.getUnnest() != null) {
                attribute(depth + 1, "expressions");
                expressions(input.getUnnest().getExpressions());
                sink.put('\n');
            } else if (input.getInput() != null) {
                print(input.getInput(), depth + 2);
            }
        }
    }

    private void printScan(ScanPlan scan, int depth) {
        sink.put("Scan\n");
        attribute(depth, "table");
        sink.put(scan.getTableToken().getTableName()).put('\n');
        if (scan.getViewRead() != null) {
            attribute(depth, "view");
            sink.put(scan.getViewRead().getName()).put('\n');
        }
        attribute(depth, "columns");
        outputNames(scan.getOutput());
        sink.put('\n');
    }

    private void printTree(LogicalPlan root) {
        columnNames.clear();
        columnQualifiers.clear();
        registerNames(root);
        print(root, 0);
    }

    private void printWindow(WindowPlan window, int depth) {
        sink.put("Window\n");
        attribute(depth, "functions");
        sink.put('[');
        for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            final WindowSpec spec = window.getSpecs().getQuick(i);
            function(window.getFunctions().getQuick(i));
            sink.put(" over (partition by ");
            expressions(spec.getPartitionBy());
            sink.put(" order by ");
            windowOrder(spec);
            sink.put(' ');
            frame(spec);
            sink.put(") AS ");
            column(window.getFunctionColumnIds().getQuick(i));
        }
        sink.put("]\n");
    }

    private void printWindowJoin(WindowJoinPlan windowJoin, int depth) {
        sink.put("WindowJoin\n");
        print(windowJoin.getMaster(), depth + 1);
        for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
            final WindowJoinStep step = windowJoin.getSteps().getQuick(i);
            attribute(depth, "window");
            sink.put('[').put(step.getLo()).put(", ").put(step.getHi()).put(']');
            if (step.isIncludePrevailing()) {
                sink.put(" include prevailing");
            }
            sink.put('\n');
            if (step.getFilter() != null) {
                attribute(depth, "on");
                expression(step.getFilter());
                sink.put('\n');
            }
            attribute(depth, "values");
            expressions(step.getAggregates());
            sink.put('\n');
            print(step.getSlave(), depth + 1);
        }
    }

    private void projection(ProjectPlan project, boolean isDefaultAliasPrinted) {
        sink.put('[');
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            named(project.getExpressions().getQuick(i), project.getOutput(), i, isDefaultAliasPrinted);
        }
        sink.put(']');
    }

    private void register(OutputSchema output) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final CharSequence qualifier = output.getColumnQualifier(i);
            final CharSequence name = output.getColumnName(i);
            columnNames.put(output.getColumnId(i), name);
            columnQualifiers.put(output.getColumnId(i), qualifier);
        }
    }

    private void register(OutputSchema output, @Nullable CharSequence qualifier) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            columnNames.put(output.getColumnId(i), output.getColumnName(i));
            columnQualifiers.put(output.getColumnId(i), qualifier);
        }
    }

    private void registerComputedKeys(ProjectPlan project, CharSequence qualifier) {
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final BoundExpression value = project.getExpressions().getQuick(i);
            if (!output.isVisible(i) && (!(value instanceof ColumnExpression column) || computedKeys.get(column.getColumnId()) != null)) {
                computedKeys.put(output.getColumnId(i), value);
                if (qualifier != null) {
                    register(project.getChild().getOutput(), qualifier);
                }
            }
        }
    }

    private void registerNames(LogicalPlan plan) {
        if (plan instanceof JoinPlan join) {
            final ObjList<JoinInput> inputs = join.getInputs();
            for (int i = 0, n = inputs.size(); i < n; i++) {
                final JoinInput input = inputs.getQuick(i);
                if (input.getInput() != null) {
                    registerNames(input.getInput());
                    if (isSqlForm && input.getInput() instanceof ProjectPlan project) {
                        registerComputedKeys(project, input.getBindingAlias());
                    }
                    // a step reads columns that no output has after it
                    register(input.getInput().getOutput(), input.getBindingAlias());
                    registerPrunedNativeTimestamp(input.getInput(), input.getBindingAlias());
                }
                if (input.getUnnest() != null) {
                    register(input.getUnnest().getOutput());
                }
            }
            register(plan.getOutput());
            return;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            registerNames(plan.inputAt(i));
        }
        if (isSqlForm && plan instanceof HorizonJoinPlan horizon) {
            for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
                // the join reads columns that its output does not have
                final HorizonJoinSlave slave = horizon.getSlaves().getQuick(i);
                register(slave.getInput().getOutput(), slave.getAlias());
            }
            register(plan.getOutput());
            return;
        }
        if (plan instanceof WindowJoinPlan windowJoin) {
            final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
            for (int i = 0, n = steps.size(); i < n; i++) {
                registerNames(steps.getQuick(i).getSlave());
            }
        }
        if (plan instanceof ScanPlan scan && scan.getNativeTimestampColumnId() >= 0 && scan.getNativeTimestampColumnName() != null
                && columnNames.get(scan.getNativeTimestampColumnId()) == null) {
            columnNames.put(scan.getNativeTimestampColumnId(), scan.getNativeTimestampColumnName());
        }
        final OutputSchema output = plan.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (columnNames.get(output.getColumnId(i)) == null) {
                columnNames.put(output.getColumnId(i), output.getColumnName(i));
            }
        }
    }

    private void registerPrunedNativeTimestamp(LogicalPlan plan, @Nullable CharSequence qualifier) {
        LogicalPlan current = plan;
        while (current instanceof ForwardingPlan forwarding) {
            current = forwarding.getChild();
        }
        if (current instanceof ScanPlan scan && scan.getNativeTimestampColumnId() >= 0 && scan.getNativeTimestampColumnName() != null) {
            columnNames.put(scan.getNativeTimestampColumnId(), scan.getNativeTimestampColumnName());
            columnQualifiers.put(scan.getNativeTimestampColumnId(), qualifier);
        }
    }

    private void setOperationName(SetOperationKind operation) {
        switch (operation) {
            case UNION -> sink.put("Union");
            case UNION_ALL -> sink.put("Union All");
            case EXCEPT -> sink.put("Except");
            case EXCEPT_ALL -> sink.put("Except All");
            case INTERSECT -> sink.put("Intersect");
            case INTERSECT_ALL -> sink.put("Intersect All");
        }
    }

    private void sortKeys(SortPlan sort) {
        sink.put('[');
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            column(sort.getColumnIds().getQuick(i));
            if (sort.getDirections().getQuick(i) == SortDirection.DESCENDING) {
                sink.put(" desc");
            }
            final NullPlacement placement = sort.getNullPlacement(i);
            if (placement != null) {
                sink.put(placement == NullPlacement.FIRST ? " nulls first" : " nulls last");
            }
        }
        sink.put(']');
    }

    /**
     * Prints the call as SQL writes it, with the parentheses the SQL parser's operator precedence requires.
     */
    private void sqlFunction(FunctionExpression function) {
        if (isPolicyText(function)) {
            expression(function.argumentAt(0));
            return;
        }
        final int precedence = sqlPrecedence(function);
        if (precedence == 0) {
            call(function);
            return;
        }
        final String name = function.getName();
        if (isCast(function)) {
            sqlOperand(function.argumentAt(0), precedence, false);
            sink.put("::");
            expression(function.argumentAt(1));
        } else if (isNullTest(function)) {
            sqlOperand(function.argumentAt(0), precedence, false);
            sink.put(Chars.equals(name, "=") ? " IS NULL" : " IS NOT NULL");
        } else if (Chars.equals(name, "not")) {
            final BoundExpression argument = function.argumentAt(0);
            if (isNegatablePredicate(argument)) {
                sqlPredicate((FunctionExpression) argument, precedence, true);
            } else {
                sink.put("NOT ");
                sqlOperand(argument, precedence, false);
            }
        } else if (isPredicate(function)) {
            sqlPredicate(function, precedence, false);
        } else if (function.getArgumentCount() == 1) {
            sink.put(name);
            sqlOperand(function.argumentAt(0), precedence, false);
        } else {
            final boolean isLogical = Chars.equals(name, "and") || Chars.equals(name, "or");
            final String separator = isLogical ? (Chars.equals(name, "and") ? " AND " : " OR ") : null;
            for (int i = 0, n = function.getArgumentCount(); i < n; i++) {
                if (i > 0) {
                    if (separator != null) {
                        sink.put(separator);
                    } else {
                        sink.put(' ').put(name).put(' ');
                    }
                }
                sqlOperand(function.argumentAt(i), precedence, i > 0 && !isLogical);
            }
        }
    }

    /**
     * Prints the operand, in parentheses when it binds looser than its operator, as loose as it on the right of an
     * operator that does not group from both sides, or when both compare: SQL does not chain comparisons.
     */
    private void sqlOperand(BoundExpression operand, int precedence, boolean isRight) {
        final int operandPrecedence = sqlPrecedence(operand);
        final boolean isNested = operandPrecedence > precedence || isRight && operandPrecedence == precedence
                || isComparison(operandPrecedence) && isComparison(precedence);
        if (isNested) {
            sink.put('(');
        }
        expression(operand);
        if (isNested) {
            sink.put(')');
        }
    }

    private void sqlPredicate(FunctionExpression predicate, int precedence, boolean isNegated) {
        final String name = predicate.getName();
        sqlOperand(predicate.argumentAt(0), precedence, false);
        sink.put(isNegated ? " NOT " : " ");
        switch (name) {
            case "in" -> {
                sink.put("IN ");
                final boolean isSubquery = predicate.argumentAt(1) instanceof CursorExpression;
                if (!isSubquery) {
                    sink.put('(');
                }
                for (int i = 1, n = predicate.getArgumentCount(); i < n; i++) {
                    if (i > 1) {
                        sink.put(", ");
                    }
                    expression(predicate.argumentAt(i));
                }
                if (!isSubquery) {
                    sink.put(')');
                }
            }
            case "between" -> {
                sink.put("BETWEEN ");
                sqlOperand(predicate.argumentAt(1), precedence, true);
                sink.put(" AND ");
                sqlOperand(predicate.argumentAt(2), precedence, true);
            }
            default -> {
                sink.put(Chars.equals(name, "like") ? "LIKE " : "ILIKE ");
                sqlOperand(predicate.argumentAt(1), precedence, true);
            }
        }
    }

    private void windowOrder(WindowSpec spec) {
        sink.put('[');
        for (int i = 0, n = spec.getOrderByColumnIds().size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            column(spec.getOrderByColumnIds().getQuick(i));
            if (spec.getOrderByDirections().getQuick(i) == SortDirection.DESCENDING) {
                sink.put(" desc");
            }
            final NullPlacement placement = spec.getOrderByNullPlacement(i);
            if (placement != null) {
                sink.put(placement == NullPlacement.FIRST ? " nulls first" : " nulls last");
            }
        }
        sink.put(']');
    }
}
