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

package io.questdb.griffin;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.griffin.engine.functions.cast.CastLongToStrFunctionFactory;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.table.ListedSymbolKeyFunction;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Trimmable;

/**
 * Symbol key intrinsics of one native scan occurrence: the included and excluded key sets of a
 * single column, combined across conjuncts.
 */
public final class SymbolKeyExtractor implements Mutable {
    private static final ExpressionVisitor WITHIN_CALLS = expression -> expression instanceof FunctionExpression call
            && "within".equals(call.getName()) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final KeySet excluded = new KeySet();
    private final ObjList<BoundExpression> excludedConjuncts;
    private final KeySet included = new KeySet();
    private final ObjList<BoundExpression> includedConjuncts;
    private final ObjHashSet<BoundExpression> intrinsics = new ObjHashSet<>();
    private final KeySet merged = new KeySet();
    private final KeySet pending = new KeySet();
    private final BoundExpressionRewriter.ConjunctTest residualConjuncts = conjunct -> !this.intrinsics.contains(conjunct);
    private int columnId = -1;
    private boolean hasKey;
    private boolean isFalse;
    private CursorExpression subquery;

    /**
     * Records the conjuncts of each extraction in the given temporary lists.
     */
    public SymbolKeyExtractor(ObjList<BoundExpression> includedConjuncts, ObjList<BoundExpression> excludedConjuncts) {
        this.includedConjuncts = includedConjuncts;
        this.excludedConjuncts = excludedConjuncts;
    }

    /**
     * The caller owns the returned key function; bind values remain deferred until cursor open.
     */
    public static Function instantiateValue(BoundExpression value, OutputSchema input, RecordMetadata metadata,
                                            FunctionInstantiator instantiator, SqlExecutionContext executionContext) throws SqlException {
        if (value instanceof ConstantExpression constant && ColumnType.tagOf(constant.getDataType()) != ColumnType.STRING) {
            return switch (ColumnType.tagOf(constant.getDataType())) {
                case ColumnType.CHAR ->
                        constant.getLongValue() == 0 ? StrConstant.NULL : StrConstant.fromValue(constant.getChars());
                default -> StrConstant.fromValue(constant.getSymbolKeyText());
            };
        }
        final Function parameter = instantiator.instantiate(value, input, metadata, executionContext);
        final Function function = isIntegerKey(ColumnType.tagOf(parameter.getType())) ? new CastLongToStrFunctionFactory.Func(parameter) : parameter;
        try {
            function.init(null, executionContext);
            return function;
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
    }

    /**
     * Restricts the key of a scan of one key to the values of each list of constants that the residual tests the key
     * column against, see {@link ListedSymbolKeyFunction}. The returned function owns the key.
     */
    public static Function restrictKey(Function key, BoundExpression residual, int columnId) {
        if (!(residual instanceof FunctionExpression call)) {
            return key;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                key = restrictKey(key, call.argumentAt(i), columnId);
            }
            return key;
        }
        if (!isIn(call) || !LogicalPlans.isKeyColumn(call.argumentAt(0), columnId)) {
            return key;
        }
        final CharSequenceHashSet values = new CharSequenceHashSet();
        for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression value = call.argumentAt(i);
            if (!isKeyConstant(value)) {
                return key;
            }
            final int code = charCodeOf(value);
            values.add(code < 0 ? textOf(value) : Character.toString(code));
        }
        return new ListedSymbolKeyFunction(key, values);
    }

    /**
     * A constant that {@code =} compares with a SYMBOL by its text.
     */
    public static boolean isKeyConstant(BoundExpression value) {
        return value instanceof ConstantExpression && isKeyValue(value);
    }

    /**
     * A constant or bind variable that {@code =} compares with a SYMBOL by its text.
     */
    public static boolean isKeyValue(BoundExpression value) {
        final int type = ColumnType.tagOf(value.getDataType());
        if (value instanceof ConstantExpression) {
            return switch (type) {
                case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.CHAR, ColumnType.NULL -> true;
                default -> isIntegerKey(type);
            };
        }
        return value instanceof BindVariableExpression parameter && parameter.isDirectReference()
                && (type == ColumnType.STRING || type == ColumnType.VARCHAR || isIntegerKey(type));
    }

    @Override
    public void clear() {
        columnId = -1;
        hasKey = false;
        isFalse = false;
        subquery = null;
        included.clear();
        excluded.clear();
        pending.clear();
        merged.clear();
        conjuncts.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        includedConjuncts.clear();
        excludedConjuncts.clear();
        intrinsics.clear();
    }

    public BoundExpression extract(BoundExpression predicate, int candidateColumnId, BoundExpressionRewriter rewriter) throws SqlException {
        clear();
        columnId = candidateColumnId;
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        final boolean isKeyOrRewritable = columnId >= 0 && predicate != null && predicate.walk(WITHIN_CALLS);
        return extractKeys(isKeyOrRewritable ? keyEqualityOrsToIn(predicate, rewriter) : predicate, rewriter);
    }

    public BoundExpression extractIndexed(BoundExpression predicate, OutputSchema input, IntList indexes,
                                          TableAccessInfo table, BoundExpressionRewriter rewriter) throws SqlException {
        clear();
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        for (int i = conjuncts.size() - 1; i > -1; i--) {
            selectColumn(conjuncts.getQuick(i), input, indexes, table);
        }
        return extractKeys(predicate, rewriter);
    }

    public int getColumnId() {
        return hasKey ? columnId : -1;
    }

    public ObjList<BoundExpression> getExcludedConjuncts() {
        return excludedConjuncts;
    }

    public ObjList<BoundExpression> getExcludedValues() {
        return excluded.values();
    }

    public CursorExpression getSubquery() {
        return isFalse ? null : subquery;
    }

    public ObjList<BoundExpression> getValues() {
        return included.values();
    }

    public boolean hasKey() {
        return hasKey && !isFalse && (included.size() > 0 || excluded.size() > 0);
    }

    public boolean isFalse() {
        return isFalse;
    }

    /**
     * The code of a one-character constant, CHAR, STRING or VARCHAR, so that every spelling compares equal; -1 otherwise.
     */
    private static int charCodeOf(BoundExpression value) {
        final ConstantExpression constant = (ConstantExpression) value;
        if (ColumnType.tagOf(constant.getDataType()) == ColumnType.CHAR) {
            return constant.getLongValue() == 0 ? -1 : (int) constant.getLongValue();
        }
        final CharSequence text = constant.getSymbolKeyText();
        return text != null && text.length() == 1 ? text.charAt(0) : -1;
    }

    private static boolean isBind(BoundExpression value) {
        return value instanceof BindVariableExpression;
    }

    private static boolean isEquality(BoundExpression conjunct) {
        return conjunct instanceof FunctionExpression call && isEquals(call);
    }

    private static boolean isEquals(FunctionExpression call) {
        return call.getArgumentCount() == 2 && "=".equals(call.getName());
    }

    private static boolean isIn(FunctionExpression call) {
        return "in".equals(call.getName()) && call.getArgumentCount() > 1;
    }

    private static boolean isIntegerKey(int type) {
        return switch (type) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    private static boolean isKeyOperand(BoundExpression expression) {
        return expression instanceof ColumnExpression column
                && column.isDirectReference() && ColumnType.isSymbol(column.getDataType());
    }

    private static boolean isKeySubquery(FunctionExpression call) {
        return isIn(call) && call.getArgumentCount() == 2 && call.argumentAt(1) instanceof CursorExpression cursor
                && !cursor.isBoolean() && cursor.getPlan().getOutput().getColumnCount() == 1
                && switch (ColumnType.tagOf(cursor.getPlan().getOutput().getColumnType(0))) {
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR -> true;
            default -> false;
        };
    }

    /**
     * A key value the IN function accepts in its list: any key value but an integer bind variable.
     */
    private static boolean isListKeyValue(BoundExpression value) {
        return isKeyValue(value) && !(isBind(value) && isIntegerKey(ColumnType.tagOf(value.getDataType())));
    }

    private static boolean isNot(FunctionExpression call) {
        return "not".equals(call.getName()) && call.getArgumentCount() == 1
                && call.argumentAt(0) instanceof FunctionExpression inner && isIn(inner);
    }

    private static boolean isNotEquals(FunctionExpression call) {
        final String name = call.getName();
        return call.getArgumentCount() == 2 && ("!=".equals(name) || "<>".equals(name));
    }

    private static ColumnExpression selectorColumn(FunctionExpression call) {
        if (isEquals(call) || isNotEquals(call)) {
            for (int i = 0; i < 2; i++) {
                if (isKeyOperand(call.argumentAt(i)) && isKeyValue(call.argumentAt(1 - i))) {
                    return (ColumnExpression) call.argumentAt(i);
                }
            }
            return null;
        }
        final FunctionExpression list = isNot(call) ? (FunctionExpression) call.argumentAt(0) : isIn(call) ? call : null;
        if (list == null || !isKeyOperand(list.argumentAt(0))) {
            return null;
        }
        if (list == call && isKeySubquery(call)) {
            return (ColumnExpression) call.argumentAt(0);
        }
        for (int i = 1, n = list.getArgumentCount(); i < n; i++) {
            if (!isListKeyValue(list.argumentAt(i))) {
                return null;
            }
        }
        return (ColumnExpression) list.argumentAt(0);
    }

    // the text of a key constant, see ConstantExpression.getSymbolKeyText()
    private static CharSequence textOf(BoundExpression value) {
        return ((ConstantExpression) value).getSymbolKeyText();
    }

    private void addExcluded(FunctionExpression call, BoundExpression value) {
        excluded.add(value);
        markExcluded(call);
    }

    private void analyze(BoundExpression conjunct) {
        if (!(conjunct instanceof FunctionExpression call) || subquery != null) {
            return;
        }
        if (isKeySubquery(call)) {
            // one key reads no more rows than the keys of the sub-query, which stays in the filter
            if (included.size() != 1 && LogicalPlans.isKeyColumn(call.argumentAt(0), columnId)) {
                startKey();
                subquery = (CursorExpression) call.argumentAt(1);
                mark(call);
            }
            return;
        }
        if (isEquals(call) || isNotEquals(call)) {
            for (int i = 0; i < 2; i++) {
                if (LogicalPlans.isKeyColumn(call.argumentAt(i), columnId)) {
                    final BoundExpression value = call.argumentAt(1 - i);
                    if (isKeyValue(value)) {
                        if (isEquals(call)) {
                            analyzeEquals(call, value);
                        } else {
                            analyzeNotEquals(call, value);
                        }
                    }
                    return;
                }
            }
        } else if (isIn(call)) {
            if (LogicalPlans.isKeyColumn(call.argumentAt(0), columnId)) {
                analyzeIn(call);
            }
        } else if (isNot(call)) {
            final FunctionExpression inner = (FunctionExpression) call.argumentAt(0);
            if (LogicalPlans.isKeyColumn(inner.argumentAt(0), columnId)) {
                analyzeNotIn(call, inner);
            }
        }
    }

    private void analyzeEquals(FunctionExpression call, BoundExpression value) {
        if (!hasKey) {
            startKey();
            included.add(value);
            markIncluded(call);
            return;
        }
        // only equalities come before an equality, so the key is a single value
        if (!included.isKnown || isBind(value)) {
            return;
        }
        if (included.contains(value)) {
            markIncluded(call);
        } else {
            included.clear();
            mark(call);
            isFalse = true;
        }
    }

    private void analyzeIn(FunctionExpression call) {
        final boolean isNewKey = !hasKey;
        if (!isNewKey && !included.isKnown) {
            return;
        }
        if (hasRejectedValue(call, !isNewKey && included.size() > 0)) {
            return;
        }
        collectPending(call);
        if (isNewKey) {
            startKey();
            included.addAll(pending);
            markIncluded(call);
            return;
        }
        if (included.size() == 0) {
            included.addAll(pending);
        } else if (!pending.isKnown) {
            return;
        }
        final boolean isKnown = included.isKnown && pending.isKnown;
        merged.clear();
        final ObjList<BoundExpression> pendingValues = pending.values();
        for (int i = 0, n = pendingValues.size(); i < n; i++) {
            final BoundExpression value = pendingValues.getQuick(i);
            if (included.contains(value)) {
                merged.add(value);
            }
        }
        included.clear();
        included.addAll(merged);
        included.isKnown = isKnown;
        if (included.size() == 0) {
            isFalse = true;
        }
        if (excluded.size() > 0 && (!included.isKnown || !excluded.isKnown)) {
            excluded.clear();
            revert(excludedConjuncts);
        }
        markIncluded(call);
    }

    private void analyzeNotEquals(FunctionExpression call, BoundExpression value) {
        if (!hasKey) {
            startKey();
            addExcluded(call, value);
            return;
        }
        if (excluded.contains(value)) {
            markExcluded(call);
        } else if (!isBind(value) && included.isKnown && included.remove(value)) {
            removeIncludedConjuncts(value);
            if (included.size() == 0) {
                isFalse = true;
            }
            markExcluded(call);
        } else {
            addExcluded(call, value);
        }
    }

    private void analyzeNotIn(FunctionExpression notCall, FunctionExpression inCall) {
        if (hasRejectedValue(inCall, false)) {
            return;
        }
        collectPending(inCall);
        if (!hasKey) {
            startKey();
            excluded.addAll(pending);
            markExcluded(notCall);
            return;
        }
        if (excluded.size() == 0) {
            excluded.addAll(pending);
        }
        final boolean isKnown = excluded.isKnown && pending.isKnown;
        excluded.addAll(pending);
        excluded.isKnown = isKnown;
        markExcluded(notCall);
    }

    private void applyExclusions() {
        if (!hasKey || included.size() == 0 || excludedConjuncts.size() == 0) {
            return;
        }
        if (included.isKnown && excluded.isKnown) {
            for (int i = 0, n = excludedConjuncts.size(); i < n && !isFalse; i++) {
                final FunctionExpression conjunct = (FunctionExpression) excludedConjuncts.getQuick(i);
                final FunctionExpression call = isNot(conjunct) ? (FunctionExpression) conjunct.argumentAt(0) : conjunct;
                if (call.getArgumentCount() == 2) {
                    final BoundExpression value = LogicalPlans.isKeyColumn(call.argumentAt(0), columnId) ? call.argumentAt(1) : call.argumentAt(0);
                    excludeIncluded(value);
                } else {
                    for (int k = 1, m = call.getArgumentCount(); k < m && !isFalse; k++) {
                        excludeIncluded(call.argumentAt(k));
                    }
                }
                mark(conjunct);
            }
        }
        if (included.size() > 0 && excluded.size() > 0) {
            if (!included.isKnown || !excluded.isKnown) {
                revert(excludedConjuncts);
            }
            excluded.clear();
        }
    }

    private void collectPending(FunctionExpression call) {
        pending.clear();
        for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression value = call.argumentAt(i);
            pending.add(value);
        }
    }

    private void excludeIncluded(BoundExpression value) {
        if (included.remove(value) && included.size() == 0) {
            isFalse = true;
        }
    }

    /**
     * Extracts the keys from the {@link #conjuncts} of the predicate and returns the conjuncts the keys do not implement.
     * The equalities are the first key candidates, from the last to the first: a scan of one key reads no more rows than
     * one of a list, and once a list is the key, an equality with a bind variable does not narrow it.
     */
    private BoundExpression extractKeys(BoundExpression predicate, BoundExpressionRewriter rewriter) throws SqlException {
        if (columnId < 0) {
            return predicate;
        }
        for (int i = conjuncts.size() - 1; i > -1; i--) {
            if (isEquality(conjuncts.getQuick(i))) {
                analyze(conjuncts.getQuick(i));
            }
        }
        for (int i = conjuncts.size() - 1; i > -1; i--) {
            if (!isEquality(conjuncts.getQuick(i))) {
                analyze(conjuncts.getQuick(i));
            }
        }
        applyExclusions();
        return intrinsics.size() == 0 ? predicate : rewriter.retainConjuncts(predicate, residualConjuncts);
    }

    private boolean hasRejectedValue(FunctionExpression call, boolean isBindRejected) {
        for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression value = call.argumentAt(i);
            if (!isListKeyValue(value) || isBindRejected && isBind(value)) {
                return true;
            }
        }
        return false;
    }

    private boolean isSameKey(BoundExpression left, BoundExpression right) {
        if (isBind(left) || isBind(right)) {
            return isBind(left) && isBind(right)
                    && Chars.equals(((BindVariableExpression) left).getName(), ((BindVariableExpression) right).getName());
        }
        final int code = charCodeOf(left);
        if (code != charCodeOf(right)) {
            return false;
        }
        if (code >= 0) {
            return true;
        }
        final CharSequence leftText = textOf(left);
        final CharSequence rightText = textOf(right);
        return leftText == null ? rightText == null : rightText != null && Chars.equals(leftText, rightText);
    }

    /**
     * Puts an IN in place of each of the {@link #conjuncts} that is an OR of equalities of the key and returns the
     * predicate over them.
     */
    private BoundExpression keyEqualityOrsToIn(BoundExpression predicate, BoundExpressionRewriter rewriter) throws SqlException {
        boolean isChanged = false;
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (conjuncts.getQuick(i) instanceof FunctionExpression call && call.isOr() && LogicalPlans.isKeyEqualityOr(call, columnId)) {
                final FunctionExpression in = rewriter.keyEqualityOrToIn(call, columnId);
                if (in != null) {
                    conjuncts.setQuick(i, in);
                    isChanged = true;
                }
            }
        }
        if (!isChanged) {
            return predicate;
        }
        return predicate instanceof FunctionExpression call && call.isAnd() ? rewriter.replaceConjuncts(call, conjuncts) : conjuncts.getQuick(0);
    }

    private void mark(BoundExpression conjunct) {
        intrinsics.add(conjunct);
    }

    private void markExcluded(BoundExpression conjunct) {
        mark(conjunct);
        excludedConjuncts.add(conjunct);
    }

    private void markIncluded(BoundExpression conjunct) {
        mark(conjunct);
        includedConjuncts.add(conjunct);
    }

    private void removeIncludedConjuncts(BoundExpression key) {
        for (int i = includedConjuncts.size() - 1; i > -1; i--) {
            if (includedConjuncts.getQuick(i) instanceof FunctionExpression call && call.getArgumentCount() == 2) {
                final BoundExpression value = LogicalPlans.isKeyColumn(call.argumentAt(0), columnId) ? call.argumentAt(1) : call.argumentAt(0);
                if (isKeyValue(value) && !isBind(value) && isSameKey(value, key)) {
                    includedConjuncts.remove(i);
                }
            }
        }
    }

    private void revert(ObjList<BoundExpression> conjuncts) {
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            intrinsics.remove(conjuncts.getQuick(i));
        }
        conjuncts.clear();
    }

    private void selectColumn(BoundExpression conjunct, OutputSchema input, IntList indexes, TableAccessInfo table) {
        if (conjunct instanceof FunctionExpression call) {
            final ColumnExpression column = selectorColumn(call);
            if (column != null && table.isIndexed(indexes.getQuick(input.getColumnIndexById(column.getColumnId())))) {
                if (columnId < 0) {
                    columnId = column.getColumnId();
                } else if (column.getColumnId() != columnId) {
                    final int candidate = indexes.getQuick(input.getColumnIndexById(column.getColumnId()));
                    final int selected = indexes.getQuick(input.getColumnIndexById(columnId));
                    final int count = table.getSymbolCount(candidate);
                    final int selectedCount = table.getSymbolCount(selected);
                    if (count > selectedCount || count == selectedCount && table.getSymbolCapacity(candidate) > table.getSymbolCapacity(selected)) {
                        columnId = column.getColumnId();
                    }
                }
            }
        }
    }

    private void startKey() {
        hasKey = true;
        included.clear();
        excluded.clear();
        revert(includedConjuncts);
        revert(excludedConjuncts);
    }

    /**
     * Key values in the order they were added, each key once. A removal stays pending until the values are read, which
     * drops every pending removal in one pass; {@link #contains} and {@link #size} already leave out the values pending
     * removal.
     */
    private final class KeySet {
        private final Keys keys = new Keys();
        private final Keys removedKeys = new Keys();
        private final ObjList<BoundExpression> values = new ObjList<>();
        private boolean isKnown = true;
        private int removedCount;

        void add(BoundExpression value) {
            compact();
            if (keys.add(value)) {
                values.add(value);
                isKnown &= !isBind(value);
            }
        }

        void addAll(KeySet that) {
            final ObjList<BoundExpression> thatValues = that.values();
            for (int i = 0, n = thatValues.size(); i < n; i++) {
                add(thatValues.getQuick(i));
            }
        }

        void clear() {
            keys.clear();
            removedKeys.clear();
            values.clear();
            removedCount = 0;
            isKnown = true;
        }

        boolean contains(BoundExpression value) {
            return keys.contains(value) && (removedCount == 0 || !removedKeys.contains(value));
        }

        /**
         * Removes the value, if held, once the values are read next; returns whether it was held.
         */
        boolean remove(BoundExpression value) {
            if (!contains(value)) {
                return false;
            }
            removedKeys.add(value);
            removedCount++;
            return true;
        }

        int size() {
            return values.size() - removedCount;
        }

        /**
         * The values, without the values pending removal, in the order they were added.
         */
        ObjList<BoundExpression> values() {
            compact();
            return values;
        }

        private void compact() {
            if (removedCount == 0) {
                return;
            }
            keys.clear();
            int kept = 0;
            for (int i = 0, n = values.size(); i < n; i++) {
                final BoundExpression value = values.getQuick(i);
                if (!removedKeys.contains(value)) {
                    keys.add(value);
                    values.setQuick(kept++, value);
                }
            }
            values.setPos(kept);
            removedKeys.clear();
            removedCount = 0;
        }
    }

    /**
     * Distinct keys, each spelling of a key once: bind variables by name, one-character constants by character code and
     * other constants by text.
     */
    private final class Keys {
        private final CharSequenceHashSet binds = new CharSequenceHashSet();
        private final IntHashSet chars = new IntHashSet();
        private final CharSequenceHashSet constants = new CharSequenceHashSet();

        /**
         * Adds the text without copying it: a bind variable's name, or the text of a constant, which the constant
         * holds or formats into a sink it owns, lives as long as the plan.
         */
        private static boolean addText(CharSequenceHashSet set, CharSequence text) {
            if (text == null) {
                return set.addNull();
            }
            final int index = set.keyIndex(text);
            if (index < 0) {
                return false;
            }
            set.addAtWithBorrowed(index, text);
            return true;
        }

        boolean add(BoundExpression value) {
            if (value instanceof BindVariableExpression parameter) {
                return addText(binds, parameter.getName());
            }
            final int code = charCodeOf(value);
            return code >= 0 ? chars.add(code) : addText(constants, textOf(value));
        }

        void clear() {
            binds.clear();
            chars.clear();
            constants.clear();
        }

        boolean contains(BoundExpression value) {
            if (value instanceof BindVariableExpression parameter) {
                return binds.contains(parameter.getName());
            }
            final int code = charCodeOf(value);
            return code >= 0 ? chars.contains(code) : constants.contains(textOf(value));
        }
    }
}
