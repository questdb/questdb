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

package io.questdb.griffin.bind;

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Rewrites {@code and_offset} predicates and binds their projected timestamp offsets and
 * native-timestamp BETWEEN lower-bound subqueries without allocating per call.
 */
final class ProjectedOffsetRewriter {

    private ProjectedOffsetRewriter() {
    }

    /**
     * Reads the timestamp column the literal names through the dateadd calls of the and_offset predicates around it,
     * innermost first, see {@link FunctionBinder.ExpressionFrame#projectedOffsetColumns}.
     */
    static void bindProjectedOffsets(ExpressionNode node, FunctionBinder binder, FunctionBinder.ExpressionFrame frame) throws SqlException {
        final ObjList<ExpressionNode> columns = frame.projectedOffsetColumns;
        final int position = node.position;
        for (int i = columns.size() - 1; i > -1; i--) {
            if (columns.getQuick(i) == node) {
                binder.pushProjectedOffset(position, frame.projectedOffsetStrides.getQuick(i), frame.projectedOffsetUnits.getQuick(i));
            }
        }
    }

    /**
     * Timestamp interval analysis binds a sub-query BETWEEN bound pair low bound first.
     */
    static void bindTimestampBetweenLowerBound(
            ExpressionNode node,
            FunctionBinder binder,
            FunctionBinder.ExpressionFrame frame,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ExpressionNode lo = findTimestampBetweenLowerBound(node, frame.input, frame.inputAlias, frame.nativeTimestampIds);
        // a correlated sub-query binds as the column of its join step, see FunctionBinder#addValueSubquery
        if (lo != null && binder.valueSubqueryColumnId(lo) < 0) {
            frame.boundLowerBound = binder.bindSubquery(lo, executionContext);
            frame.boundLowerBoundNode = lo;
        }
    }

    /**
     * The sub-query low bound of the first conjunct that compares a native timestamp column BETWEEN two sub-queries,
     * conjuncts left to right, or null. The native timestamps are the columns of {@code nativeTimestampIds}, or the
     * timestamp of {@code input} for null.
     */
    static @Nullable ExpressionNode findTimestampBetweenLowerBound(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            @Nullable IntHashSet nativeTimestampIds
    ) {
        if (node.isAnd()) {
            final ExpressionNode lo = findTimestampBetweenLowerBound(node.lhs, input, inputAlias, nativeTimestampIds);
            return lo != null ? lo : findTimestampBetweenLowerBound(node.rhs, input, inputAlias, nativeTimestampIds);
        }
        final ExpressionNode conjunct = unwrapNot(node);
        if (conjunct.paramCount == 3 && SqlKeywords.isBetweenKeyword(conjunct.token)
                && conjunct.args.getQuick(0).type == ExpressionNode.QUERY
                && conjunct.args.getQuick(1).type == ExpressionNode.QUERY
                && conjunct.args.getQuick(2).type == ExpressionNode.LITERAL) {
            final int column = FunctionBinder.findColumn(conjunct.args.getQuick(2), input, inputAlias);
            if (column >= 0 && (nativeTimestampIds != null ? nativeTimestampIds.contains(input.getColumnId(column)) : column == input.getTimestampIndex())) {
                return conjunct.args.getQuick(1);
            }
        }
        return null;
    }

    /**
     * Rewrites a well-formed and_offset(predicate, unit, offset) into the predicate, whose timestamp column references
     * bind as dateadd(unit, -offset, timestamp), see {@link FunctionBinder.ExpressionFrame#projectedOffsetColumns},
     * which interval extraction inverts as a projected offset. Any other and_offset stays unknown to the function parser.
     */
    static void rewriteAndOffsets(ExpressionNode node, FunctionBinder.ExpressionFrame frame) {
        if (node == null) {
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            rewriteAndOffsets(node.operandAt(i), frame);
        }
        if (node.type != ExpressionNode.FUNCTION || node.args.size() != 3 || !Chars.equalsIgnoreCase(node.token, "and_offset")) {
            return;
        }
        final ExpressionNode predicate = node.args.getQuick(2);
        final int timestampIndex = frame.input.getTimestampIndex();
        final ExpressionNode unit = node.args.getQuick(1);
        final int unitLength = unit.token == null ? 0 : unit.token.length();
        if (timestampIndex < 0 || !referencesColumn(predicate, timestampIndex, frame.input, frame.inputAlias)
                || unit.type != ExpressionNode.CONSTANT
                || unitLength != 1 && (unitLength != 3 || unit.token.charAt(0) != '\'' || unit.token.charAt(2) != '\'')) {
            return;
        }
        final int offset;
        try {
            offset = Numbers.parseInt(node.args.getQuick(0).token);
        } catch (NumericException e) {
            return;
        }
        if (offset == Numbers.INT_NULL) {
            return;
        }
        markTimestampColumns(predicate, unit.token, -offset, timestampIndex, frame);
        node.copyFrom(predicate);
    }

    /**
     * Records each column reference of the node's operands, at any depth, that names the timestamp column as read
     * through dateadd(unit, stride, timestamp), see {@link FunctionBinder.ExpressionFrame#projectedOffsetColumns}.
     */
    private static void markTimestampColumns(
            ExpressionNode node,
            CharSequence unit,
            int stride,
            int timestampIndex,
            FunctionBinder.ExpressionFrame frame
    ) {
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            final ExpressionNode operand = node.operandAt(i);
            if (operand == null) {
                continue;
            }
            if (operand.type != ExpressionNode.LITERAL) {
                markTimestampColumns(operand, unit, stride, timestampIndex, frame);
            } else if (FunctionBinder.findColumn(operand, frame.input, frame.inputAlias) == timestampIndex) {
                frame.projectedOffsetColumns.add(operand);
                frame.projectedOffsetUnits.add(unit);
                frame.projectedOffsetStrides.add(stride);
            }
        }
    }

    private static boolean referencesColumn(ExpressionNode node, int index, OutputSchema input, CharSequence inputAlias) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return FunctionBinder.findColumn(node, input, inputAlias) == index;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (referencesColumn(node.operandAt(i), index, input, inputAlias)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the operand of a unary NOT, otherwise the node itself.
     */
    private static ExpressionNode unwrapNot(ExpressionNode node) {
        return node.paramCount == 1 && SqlKeywords.isNotKeyword(node.token) ? node.rhs : node;
    }
}
