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

package io.questdb.griffin.engine.ops;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MapWriter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.SymbolMapWriter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.DateExpressionEvaluator;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.ByteList;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.bytes.DirectByteSink;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.nanotime.Nanos;
import io.questdb.std.str.SingleCharCharSequence;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;
import java.util.Comparator;

/**
 * A compile-time restricted DELETE predicate. Constant-side functions are retained and sampled
 * by {@link #bind}, without the table writer to validate the operation and again when the operation
 * owns it; only the bounded postfix program of the latter is journalled and evaluated by the Delta reader.
 *
 * <p>The wire program is a stream of little-endian unsigned 16-bit units. An opcode determines
 * how many following units belong to its instruction. Operand units reserve their top three bits
 * for the operand kind and use the low 13 bits as a column or literal-table index. Separate
 * 32-bit and 64-bit literal pools keep physically narrow values compact without changing the
 * evaluator's normalized {@code long}/{@code double} execution types. Each comparison references
 * either a column and a constant operand or two compatible columns. Consequently, stack-only
 * boolean operations occupy two bytes and comparisons occupy six bytes.</p>
 */
public final class DeletePredicatePlan implements QuietCloseable {
    public static final int MAX_ENCODED_BYTES = 16 * 1024;
    public static final byte VERSION = 1;
    private static final int COLUMN_BYTES = 8;
    private static final byte FLAG_LITERAL_BYTES = 0x01;
    private static final int HEADER_BYTES = 16;
    private static final int LITERAL32_BYTES = 4;
    private static final int LITERAL64_BYTES = 8;
    private static final int MAX_COLUMNS = 256;
    private static final int MAX_LITERALS = 1024;
    private static final int MAX_OPERATIONS = 512;
    private static final int MAX_STACK_DEPTH = 128;
    // Internal bind-plan descriptors. These are not persisted.
    private static final int PLAN_OPERAND_COLUMN = 1;
    private static final int PLAN_OPERAND_FUNCTION = 2;
    // Persisted u16 operand references. Tags select columns or one of the aligned literal pools.
    private static final int WIRE_OPERAND_INDEX_MASK = 0x1fff;
    private static final int WIRE_OPERAND_LITERAL32 = 0x2000;
    private static final int WIRE_OPERAND_LITERAL64 = 0x4000;
    private static final int PROGRAM_UNIT_BYTES = 2;
    private static final byte CMP_EQ = 0;
    private static final byte CMP_NE = 1;
    private static final byte CMP_LT = 2;
    private static final byte CMP_LE = 3;
    private static final byte CMP_GT = 4;
    private static final byte CMP_GE = 5;
    private static final int OP_TRUE = 0x00;
    private static final int OP_FALSE = 0x01;
    private static final int OP_AND = 0x02;
    private static final int OP_OR = 0x03;
    private static final int OP_NOT = 0x04;
    private static final int OP_EQ_I64 = 0x10;
    private static final int OP_NE_I64 = 0x11;
    private static final int OP_LT_I64 = 0x12;
    private static final int OP_LE_I64 = 0x13;
    private static final int OP_GT_I64 = 0x14;
    private static final int OP_GE_I64 = 0x15;
    private static final int OP_EQ_F64 = 0x16;
    private static final int OP_NE_F64 = 0x17;
    private static final int OP_LT_F64 = 0x18;
    private static final int OP_LE_F64 = 0x19;
    private static final int OP_GT_F64 = 0x1a;
    private static final int OP_GE_F64 = 0x1b;
    private static final int OP_IN_I64 = 0x20;
    private static final int OP_IN_F64 = 0x21;
    private static final int OP_SYMBOL_IN = 0x22;
    private static final int OP_IS_NULL = 0x23;
    private static final int OP_IS_NOT_NULL = 0x24;
    private static final int OP_TIMESTAMP_RANGE = 0x25;
    private static final int OP_EQ_VARCHAR = 0x30;
    private static final int OP_NE_VARCHAR = 0x31;
    private static final int OP_LT_VARCHAR = 0x32;
    private static final int OP_LE_VARCHAR = 0x33;
    private static final int OP_GT_VARCHAR = 0x34;
    private static final int OP_GE_VARCHAR = 0x35;
    private static final int OP_IN_VARCHAR = 0x36;
    private static final int PLAN_CELLS = 4;
    private static final int PLAN_COMPARE = 1;
    private static final int PLAN_IN = 2;
    private static final int PLAN_TIMESTAMP_RANGE = 3;
    private static final int PLAN_WIRE_OP = 4;
    private static final int PLAN_BETWEEN = 5;
    private static final int PLAN_TICK_EXPR = 6;
    private final ObjList<Column> columns;
    private final IntList functionPositions;
    private final ObjList<Function> functions;
    private final LongList inOperands;
    private final LongList operations;
    private final ObjList<CharSequence> predicateColumnNames;

    private DeletePredicatePlan(
            LongList operations,
            ObjList<Column> columns,
            ObjList<Function> functions,
            IntList functionPositions,
            LongList inOperands,
            ObjList<CharSequence> predicateColumnNames
    ) {
        this.operations = operations;
        this.columns = columns;
        this.functions = functions;
        this.functionPositions = functionPositions;
        this.inOperands = inOperands;
        this.predicateColumnNames = predicateColumnNames;
    }

    public static DeletePredicatePlan compile(
            FunctionParser functionParser,
            ExpressionNode predicate,
            TableRecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final Builder builder = new Builder(functionParser, metadata, executionContext);
        try {
            builder.compile(predicate);
            if (builder.columns.size() == 0) {
                throw SqlException.$(predicate.position, "DELETE predicate must reference at least one column");
            }
            builder.columns.sort(Comparator.comparingInt(column -> column.columnId));
            final ObjList<CharSequence> columnNames = new ObjList<>(builder.columns.size());
            for (int i = 0, n = builder.columns.size(); i < n; i++) {
                final Column column = builder.columns.getQuick(i);
                column.ordinal = i;
                columnNames.add(column.name);
            }
            builder.resolveColumnOrdinals();
            return new DeletePredicatePlan(
                    builder.operations,
                    builder.columns,
                    builder.functions,
                    builder.functionPositions,
                    builder.inOperands,
                    columnNames
            );
        } catch (Throwable th) {
            builder.close(th);
            throw th;
        }
    }

    /**
     * Samples runtime constants once and appends the final predicate bytes directly to {@code sink}.
     * The returned size identifies the appended suffix; no intermediate encoded byte array exists.
     * If the predicate is always false, the caller must discard the partially written suffix.
     *
     * @param writer resolves SYMBOL constants to keys; null only validates the predicate, whose bytes
     *               are then not usable
     */
    public BoundPredicate bind(@Nullable TableWriter writer, SqlExecutionContext executionContext, DirectByteSink sink) {
        final int encodedStart = sink.size();
        final Encoder encoder = new Encoder(columns, sink);
        final BoundValue value = new BoundValue();
        final BoundValue upperValue = new BoundValue();
        for (int i = 0, n = operations.size(); i < n; i += PLAN_CELLS) {
            final int kind = (int) operations.getQuick(i);
            final long arg0 = operations.getQuick(i + 2);
            final long arg1 = operations.getQuick(i + 3);
            switch (kind) {
                case PLAN_COMPARE -> bindCompare(
                        writer,
                        executionContext,
                        encoder,
                        value,
                        (byte) operations.getQuick(i + 1),
                        arg0,
                        arg1
                );
                case PLAN_BETWEEN -> bindBetween(
                        executionContext,
                        encoder,
                        value,
                        upperValue,
                        columns.getQuick(operandIndex(operations.getQuick(i + 1))),
                        operandIndex(arg0),
                        operandIndex(arg1)
                );
                case PLAN_IN -> bindIn(
                        writer,
                        executionContext,
                        encoder,
                        value,
                        columns.getQuick(operandIndex(operations.getQuick(i + 1))),
                        (int) arg0,
                        (int) arg1
                );
                case PLAN_TIMESTAMP_RANGE -> emitIntervalRange(
                        encoder,
                        columns.getQuick(operandIndex(operations.getQuick(i + 1))),
                        arg0,
                        arg1
                );
                case PLAN_TICK_EXPR -> bindCompiledTick(
                        executionContext,
                        encoder,
                        columns.getQuick(operandIndex(operations.getQuick(i + 1))),
                        operandIndex(arg0)
                );
                case PLAN_WIRE_OP -> encoder.op((int) arg0);
                default -> throw bindError(0, "invalid DELETE bind-plan operation [kind=" + kind + ']');
            }
        }
        final long timestampLo = encoder.hullLo();
        final long timestampHi = encoder.hullHi();
        if (timestampLo > timestampHi) {
            return BoundPredicate.FALSE;
        }
        final int encodedBytes = encoder.finish();
        assert sink.size() - encodedStart == encodedBytes;
        assert encodedBytes <= MAX_ENCODED_BYTES;
        return new BoundPredicate(false, timestampLo, timestampHi, encodedBytes);
    }

    @Override
    public void close() {
        Throwable failure = null;
        for (int i = 0, n = functions.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, functions.getQuick(i));
        }
        functions.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    public ObjList<CharSequence> getPredicateColumnNames() {
        return predicateColumnNames;
    }

    public static final class BoundPredicate {
        private static final BoundPredicate FALSE = new BoundPredicate(true, 1, 0, 0);
        private final boolean alwaysFalse;
        private final int encodedSize;
        private final long timestampHi;
        private final long timestampLo;

        private BoundPredicate(boolean alwaysFalse, long timestampLo, long timestampHi, int encodedSize) {
            this.alwaysFalse = alwaysFalse;
            this.timestampLo = timestampLo;
            this.timestampHi = timestampHi;
            this.encodedSize = encodedSize;
        }

        public int getEncodedSize() {
            return encodedSize;
        }

        public long getTimestampHi() {
            return timestampHi;
        }

        public long getTimestampLo() {
            return timestampLo;
        }

        public boolean isAlwaysFalse() {
            return alwaysFalse;
        }
    }

    /** One mutable bind slot reused for every constant in the plan. */
    private static final class BoundValue {
        private final ComparedInstant instant = new ComparedInstant();
        private long ceilI64;
        private double f64;
        private boolean floating;
        private long floorI64;
        private long i64;
        private boolean isNull;
        private boolean literal32;
        private boolean temporal;
        private CharSequence text;
    }

    private static final class Builder {
        private final ObjList<CharSequence> authColumn = new ObjList<>(1);
        private final ObjList<Column> columns = new ObjList<>();
        private final ComparedInstant compileInstant = new ComparedInstant();
        private final SqlExecutionContext executionContext;
        private final IntList functionPositions = new IntList();
        private final FunctionParser functionParser;
        private final ObjList<Function> functions = new ObjList<>();
        private final LongList inOperands = new LongList();
        private final GenericRecordMetadata noColumns = new GenericRecordMetadata();
        // Four primitive cells per postfix operation. Variable-width IN candidates live in the
        // second flat list, addressed by start/count, so compilation allocates no node objects.
        private final LongList operations = new LongList();
        private final TableRecordMetadata metadata;

        private Builder(
                FunctionParser functionParser,
                TableRecordMetadata metadata,
                SqlExecutionContext executionContext
        ) {
            this.functionParser = functionParser;
            this.metadata = metadata;
            this.executionContext = executionContext;
        }

        private void close(Throwable owner) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                Misc.free(functions.getQuick(i), owner);
            }
            functions.clear();
        }

        private void compile(ExpressionNode node) throws SqlException {
            compile(node, false);
        }

        private void compile(ExpressionNode node, boolean negated) throws SqlException {
            if (node == null || node.token == null) {
                throw SqlException.$(node == null ? 0 : node.position, "DELETE predicate expression expected");
            }
            if (SqlKeywords.isAndKeyword(node.token) && node.paramCount == 2) {
                compile(node.lhs, negated);
                compile(node.rhs, negated);
                appendWireOp(negated ? OP_OR : OP_AND);
                return;
            }
            if (SqlKeywords.isOrKeyword(node.token) && node.paramCount == 2) {
                compile(node.lhs, negated);
                compile(node.rhs, negated);
                appendWireOp(negated ? OP_AND : OP_OR);
                return;
            }
            if (SqlKeywords.isNotKeyword(node.token)) {
                if (node.paramCount == 1) {
                    compile(node.rhs, !negated);
                    return;
                }
            }
            if (SqlKeywords.isInKeyword(node.token)) {
                compileIn(node);
                if (negated) {
                    appendWireOp(OP_NOT);
                }
                return;
            }
            if (SqlKeywords.isBetweenKeyword(node.token)) {
                compileBetween(node, negated);
                return;
            }
            final byte comparison = comparison(node.token);
            if (comparison >= 0 && node.paramCount == 2) {
                final long left = compileOperand(node.lhs);
                final long right = compileOperand(node.rhs);
                if (negated && comparison > CMP_NE) {
                    // Ordered comparisons return false when an operand is NULL, so NOT (x >= c)
                    // is true for NULL rows and must emit OP_NOT rather than flipping to x < c.
                    appendCompare(left, comparison, right, node.position);
                    appendWireOp(OP_NOT);
                } else {
                    appendCompare(left, negated ? negateEquality(comparison) : comparison, right, node.position);
                }
                return;
            }
            throw SqlException.$(node.position, "unsupported DELETE predicate expression [token=")
                    .put(node.token)
                    .put(']');
        }

        private void compileBetween(ExpressionNode node, boolean negated) throws SqlException {
            if (node.paramCount != 3 || node.args.size() != 3) {
                throw SqlException.$(node.position, "invalid DELETE BETWEEN expression");
            }
            final Column column = requireColumn(node.args.getQuick(2), node.position);
            final int tag = ColumnType.tagOf(column.columnType);
            if (tag == ColumnType.SYMBOL || tag == ColumnType.BOOLEAN) {
                throw SqlException.$(node.position, "ordered ")
                        .put(ColumnType.nameOf(tag))
                        .put(" predicates are not supported by DELETE");
            }
            if (tag == ColumnType.VARCHAR) {
                throw SqlException.$(node.position, "BETWEEN predicates on VARCHAR columns are not supported by DELETE");
            }
            final int lowerIndex = compileValue(node.args.getQuick(1));
            final int upperIndex = compileValue(node.args.getQuick(0));
            // SELECT reads the bounds of a DATE column as TIMESTAMP, and INT BETWEEN as LONG.
            // BYTE and SHORT also bind untyped parameters as LONG so NULL stays distinct from 0
            // without introducing DOUBLE bounds.
            final int boundType = switch (tag) {
                case ColumnType.DATE -> ColumnType.TIMESTAMP;
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT -> ColumnType.LONG;
                default -> orderedBindType(column.columnType);
            };
            assignUndefinedType(lowerIndex, boundType);
            assignUndefinedType(upperIndex, boundType);
            refuse(lowerIndex, betweenRefusal(column.columnType, functions.getQuick(lowerIndex)));
            refuse(upperIndex, betweenRefusal(column.columnType, functions.getQuick(upperIndex)));
            appendPlan(
                    PLAN_BETWEEN,
                    columnOperand(column.columnId),
                    functionOperand(lowerIndex),
                    functionOperand(upperIndex)
            );
            // BETWEEN is a concrete boolean function in QuestDB, so NOT complements its guarded
            // result: a NULL column value makes BETWEEN false and NOT BETWEEN true.
            if (negated) {
                appendWireOp(OP_NOT);
            }
        }

        private void compileIn(ExpressionNode node) throws SqlException {
            final Column column;
            final int firstOperand = inOperands.size();
            if (node.paramCount == 2) {
                column = requireColumn(node.lhs, node.position);
                if (ColumnType.tagOf(column.columnType) == ColumnType.BOOLEAN) {
                    throw SqlException.$(node.position, "IN predicates on BOOLEAN columns are not supported by DELETE, use = or !=");
                }
                final int fnIndex = compileValue(node.rhs);
                final boolean intervalColumn = ColumnType.isTimestamp(column.columnType)
                        || column.columnType == ColumnType.DATE;
                // SELECT gives an untyped variable that is the only value of a SYMBOL or VARCHAR list the type VARCHAR[].
                assignUndefinedType(fnIndex, column.columnType == ColumnType.SYMBOL
                        || column.columnType == ColumnType.VARCHAR
                        ? ColumnType.encodeArrayTypeWithWeakDims(ColumnType.VARCHAR, false)
                        : inBindType(column.columnType));
                refuse(fnIndex, inRefusal(column.columnType, functions.getQuick(fnIndex), true));
                final long operand = functionOperand(fnIndex);
                inOperands.add(operand);
                if (intervalColumn
                        && functions.getQuick(fnIndex).isConstant()
                        && ColumnType.isVarcharOrString(functions.getQuick(fnIndex).getType())) {
                    inOperands.setPos(firstOperand);
                    compileTimestampInterval(column, fnIndex, node.rhs.position);
                    return;
                }
            } else if (node.paramCount > 2 && node.args.size() == node.paramCount) {
                column = requireColumn(node.args.getLast(), node.position);
                if (ColumnType.tagOf(column.columnType) == ColumnType.BOOLEAN) {
                    throw SqlException.$(node.position, "IN predicates on BOOLEAN columns are not supported by DELETE, use = or !=");
                }
                for (int i = 0, n = node.args.size() - 1; i < n; i++) {
                    final int fnIndex = compileValue(node.args.getQuick(i));
                    assignUndefinedType(fnIndex, inBindType(column.columnType));
                    refuse(fnIndex, inRefusal(column.columnType, functions.getQuick(fnIndex), false));
                    inOperands.add(functionOperand(fnIndex));
                }
            } else {
                throw SqlException.$(node.position, "invalid DELETE IN expression");
            }
            final int operandCount = inOperands.size() - firstOperand;
            appendPlan(PLAN_IN, columnOperand(column.columnId), firstOperand, operandCount);
        }

        private void compileTimestampInterval(Column column, int functionIndex, int position) throws SqlException {
            final Function function = functions.getQuick(functionIndex);
            function.init(null, executionContext);
            final CharSequence value = readText(function, ColumnType.tagOf(function.getType()), position);
            final String text = value == null ? null : Chars.toString(value);
            if (text == null) {
                appendCompare(
                        columnOperand(column.columnId),
                        CMP_EQ,
                        functionOperand(functionIndex),
                        position
                );
                return;
            }
            if (DateExpressionEvaluator.containsDateVariable(text, 0, text.length())) {
                final CompiledTickExpression compiled;
                try {
                    compiled = compileTickExpr(column.columnType, text, position, executionContext);
                } catch (SqlException | CairoException | TickIntervalRangeException e) {
                    throw SqlException.$(position, "invalid DELETE timestamp interval [value=").put(text).put(']');
                }
                // Replace the text function with the compiled tick IR so bind() evaluates it
                // identically to SELECT against each execution's clock.
                Misc.free(function);
                functions.setQuick(functionIndex, compiled);
                appendPlan(PLAN_TICK_EXPR, columnOperand(column.columnId), functionOperand(functionIndex), 0);
                return;
            }
            final LongList intervals = new LongList();
            try {
                parseIntervalRanges(column.columnType, text, position, executionContext, compileInstant, intervals);
            } catch (SqlException | CairoException e) {
                throw SqlException.$(position, "invalid DELETE timestamp interval [value=").put(text).put(']');
            }
            if ((intervals.size() & 1) != 0) {
                throw SqlException.$(position, "DELETE timestamp interval did not resolve to ranges");
            }
            // The interval is now represented entirely by literal ranges; do not retain its
            // compile-time Function in the long-lived plan.
            functions.set(functionIndex, Misc.free(function));
            functions.setPos(functionIndex);
            functionPositions.setPos(functionIndex);
            if (intervals.size() == 0) {
                appendWireOp(OP_FALSE);
                return;
            }
            appendPlan(
                    PLAN_TIMESTAMP_RANGE,
                    columnOperand(column.columnId),
                    intervals.getQuick(0),
                    intervals.getQuick(1)
            );
            for (int i = 2, n = intervals.size(); i < n; i += 2) {
                appendPlan(
                        PLAN_TIMESTAMP_RANGE,
                        columnOperand(column.columnId),
                        intervals.getQuick(i),
                        intervals.getQuick(i + 1)
                );
                appendWireOp(OP_OR);
            }
        }

        private void assignUndefinedType(int functionIndex, int targetBindType) throws SqlException {
            final Function function = functions.getQuick(functionIndex);
            if (ColumnType.isUndefined(function.getType())) {
                final int bindType = switch (ColumnType.tagOf(targetBindType)) {
                    // SELECT compares FLOAT as DOUBLE, so 1.1 does not equal the FLOAT 1.1.
                    case ColumnType.FLOAT -> ColumnType.DOUBLE;
                    case ColumnType.SYMBOL -> ColumnType.STRING;
                    default -> targetBindType;
                };
                function.assignType(bindType, executionContext.getBindVariableService());
            }
        }

        private long compileOperand(ExpressionNode node) throws SqlException {
            final Column column = resolveColumn(node);
            return column != null ? columnOperand(column.columnId) : functionOperand(compileValue(node));
        }

        private int compileValue(ExpressionNode node) throws SqlException {
            rejectColumnDependency(node);
            final Function function = functionParser.parseFunction(node, noColumns, executionContext);
            if (function == null || !(function.isConstant()
                    || function.isRuntimeConstant() && function.isStableWithinExecution())) {
                Misc.free(function);
                throw SqlException.$(node.position, "DELETE constant expression is not stable within one execution");
            }
            final int functionIndex = functions.size();
            functions.add(function);
            functionPositions.add(node.position);
            return functionIndex;
        }

        private void appendCompare(long left, byte comparison, long right, int position) throws SqlException {
            final Column leftColumn = operandColumn(left);
            final Column rightColumn = operandColumn(right);
            if (leftColumn == null && rightColumn == null) {
                throw SqlException.$(position, "DELETE comparison must reference a column");
            }
            if (leftColumn != null && rightColumn != null) {
                if (leftColumn.columnType == ColumnType.BOOLEAN
                        && rightColumn.columnType == ColumnType.BOOLEAN
                        && comparison > CMP_NE) {
                    throw SqlException.$(position, "ordered BOOLEAN predicates are not supported by DELETE");
                }
                if (classifyColumnPair(leftColumn.columnType, rightColumn.columnType, comparison) == null) {
                    throw SqlException.$(position, "DELETE predicate columns are not comparable [left=")
                            .put(leftColumn.name)
                            .put(", leftType=").put(ColumnType.nameOf(leftColumn.columnType))
                            .put(", right=").put(rightColumn.name)
                            .put(", rightType=").put(ColumnType.nameOf(rightColumn.columnType))
                            .put(']');
                }
                appendPlan(PLAN_COMPARE, comparison, left, right);
                return;
            }
            final Column column = leftColumn != null ? leftColumn : rightColumn;
            final int tag = ColumnType.tagOf(column.columnType);
            if ((tag == ColumnType.SYMBOL || tag == ColumnType.BOOLEAN) && comparison > CMP_NE) {
                throw SqlException.$(position, "ordered ")
                        .put(ColumnType.nameOf(tag))
                        .put(" predicates are not supported by DELETE");
            }
            final int functionIndex = operandIndex(leftColumn != null ? right : left);
            assignUndefinedType(functionIndex, comparison > CMP_NE ? orderedBindType(column.columnType) : column.columnType);
            refuse(functionIndex, compareRefusal(column, comparison, functions.getQuick(functionIndex)));
            appendPlan(PLAN_COMPARE, comparison, left, right);
        }

        private void appendPlan(int kind, long arg0, long arg1, long arg2) {
            operations.add(kind, arg0, arg1, arg2);
        }

        private void appendWireOp(int opcode) {
            appendPlan(PLAN_WIRE_OP, 0, opcode, 0);
        }

        /** Replaces stable writer column ids with ordinals in the sorted wire column table. */
        private void resolveColumnOrdinals() {
            for (int i = 0, n = operations.size(); i < n; i += PLAN_CELLS) {
                final int kind = (int) operations.getQuick(i);
                switch (kind) {
                    case PLAN_COMPARE -> {
                        operations.setQuick(i + 2, resolveColumnOperand(operations.getQuick(i + 2)));
                        operations.setQuick(i + 3, resolveColumnOperand(operations.getQuick(i + 3)));
                    }
                    case PLAN_BETWEEN, PLAN_TICK_EXPR, PLAN_TIMESTAMP_RANGE ->
                            operations.setQuick(i + 1, resolveColumnOperand(operations.getQuick(i + 1)));
                    case PLAN_IN -> {
                        operations.setQuick(i + 1, resolveColumnOperand(operations.getQuick(i + 1)));
                        final int firstOperand = (int) operations.getQuick(i + 2);
                        final int operandCount = (int) operations.getQuick(i + 3);
                        for (int operand = 0; operand < operandCount; operand++) {
                            final int index = firstOperand + operand;
                            inOperands.setQuick(index, resolveColumnOperand(inOperands.getQuick(index)));
                        }
                    }
                    case PLAN_WIRE_OP -> {
                    }
                    default -> throw new IllegalStateException("invalid DELETE bind-plan operation " + kind);
                }
            }
        }

        private Column operandColumn(long operand) {
            if (operandKind(operand) != PLAN_OPERAND_COLUMN) {
                return null;
            }
            final int columnId = operandIndex(operand);
            for (int i = 0, n = columns.size(); i < n; i++) {
                final Column column = columns.getQuick(i);
                if (column.columnId == columnId) {
                    return column;
                }
            }
            throw new IllegalStateException("missing DELETE predicate column " + columnId);
        }

        private long resolveColumnOperand(long operand) {
            final Column column = operandColumn(operand);
            return column == null ? operand : columnOperand(column.ordinal);
        }

        private void refuse(int functionIndex, @Nullable String refusal) throws SqlException {
            if (refusal != null) {
                throw SqlException.$(functionPositions.getQuick(functionIndex), refusal);
            }
        }

        private Column requireColumn(ExpressionNode node, int position) throws SqlException {
            final Column column = resolveColumn(node);
            if (column == null) {
                throw SqlException.$(position, "DELETE predicate column expected");
            }
            return column;
        }

        private void rejectColumnDependency(ExpressionNode node) throws SqlException {
            if (node == null || node.type == ExpressionNode.QUERY) {
                throw SqlException.$(
                        node == null ? 0 : node.position,
                        "subqueries are not supported in DELETE predicates"
                );
            }
            if (node.type == ExpressionNode.LITERAL) {
                throw SqlException.$(node.position, "DELETE constant expression cannot reference a column");
            }
            if (node.paramCount == 1) {
                rejectColumnDependency(node.rhs);
            } else if (node.paramCount == 2) {
                rejectColumnDependency(node.lhs);
                rejectColumnDependency(node.rhs);
            } else if (node.paramCount > 2) {
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    rejectColumnDependency(node.args.getQuick(i));
                }
            }
        }

        private Column resolveColumn(ExpressionNode node) throws SqlException {
            if (node == null || node.type != ExpressionNode.LITERAL || node.paramCount != 0) {
                return null;
            }
            final CharSequence name = node.token;
            int columnIndex = metadata.getColumnIndexQuiet(name);
            if (columnIndex < 0) {
                final int dot = Chars.indexOfLastUnquoted(name, '.');
                if (dot > -1) {
                    int qualStart = 0;
                    int qualEnd = dot;
                    if (qualEnd - qualStart >= 2 && name.charAt(qualStart) == '"' && name.charAt(qualEnd - 1) == '"') {
                        qualStart++;
                        qualEnd--;
                    }
                    if (!Chars.equalsIgnoreCase(metadata.getTableToken().getTableName(), name, qualStart, qualEnd)) {
                        throw SqlException.$(node.position, "Invalid table name or alias");
                    }
                    int colStart = dot + 1;
                    int colEnd = name.length();
                    if (colEnd - colStart >= 2 && name.charAt(colStart) == '"' && name.charAt(colEnd - 1) == '"') {
                        colStart++;
                        colEnd--;
                    }
                    columnIndex = metadata.getColumnIndexQuiet(name, colStart, colEnd);
                }
            }
            if (columnIndex < 0) {
                throw SqlException.invalidColumn(node.position, name);
            }
            for (int i = 0, n = columns.size(); i < n; i++) {
                final Column column = columns.getQuick(i);
                if (column.columnIndex == columnIndex) {
                    return column;
                }
            }
            final CharSequence columnName = metadata.getColumnName(columnIndex);
            authColumn.clear();
            authColumn.add(columnName);
            executionContext.getSecurityContext().authorizeSelect(metadata.getTableToken(), authColumn);
            final int type = metadata.getColumnType(columnIndex);
            if (!isSupported(type)) {
                throw SqlException.$(node.position, "unsupported DELETE predicate column type [column=")
                        .put(columnName).put(", type=").put(ColumnType.nameOf(type)).put(']');
            }
            final TableColumnMetadata columnMetadata = metadata.getColumnMetadata(columnIndex);
            final int writerIndex = columnMetadata.getWriterIndex();
            final Column column = new Column(
                    columnIndex,
                    writerIndex >= 0 ? writerIndex : columnIndex,
                    columnMetadata.getOriginalWriterIndex(),
                    type,
                    Chars.toString(columnName),
                    columnIndex == metadata.getTimestampIndex()
            );
            columns.add(column);
            return column;
        }
    }

    private static final class Column {
        private final int columnId;
        private final int columnIndex;
        private final int columnType;
        private final boolean designatedTimestamp;
        private final String name;
        private final int writerIndex;
        private int ordinal;

        private Column(
                int columnIndex,
                int writerIndex,
                int columnId,
                int columnType,
                String name,
                boolean designatedTimestamp
        ) {
            this.columnIndex = columnIndex;
            this.writerIndex = writerIndex;
            this.columnId = columnId;
            this.columnType = columnType;
            this.name = name;
            this.designatedTimestamp = designatedTimestamp;
        }
    }

    /**
     * Streams the wire header, column table, and postfix operations into the caller's final sink.
     * Literal values alone remain in two flat lists until {@link #finish()}, because the wire
     * format places its width-specific literal pools after the last operation.
     */
    private static final class Encoder {
        private final LongList hulls = new LongList();
        private final IntList literals32 = new IntList();
        private final LongList literals64 = new LongList();
        private final int encodedStart;
        private final DirectByteSink sink;
        private ByteList candidateBytes;
        private double[] f64Scratch;
        private int[] intScratch;
        private ByteList literalBytes;
        private long[] longScratch;
        private int operationCount;
        private int programUnitCount;
        private int stackDepth;
        private CharSequenceHashSet symbolScratch;
        private int unencodedSymbolCount;
        private ByteList uniqueBytes;

        private Encoder(ObjList<Column> columns, DirectByteSink sink) {
            if (columns.size() > MAX_COLUMNS) {
                throw bindError(0, "DELETE predicate column limit exceeded [actual=" + columns.size()
                        + ", maximum=" + MAX_COLUMNS + ']');
            }
            this.sink = sink;
            this.encodedStart = sink.size();
            sink.putByte(VERSION)
                    .putByte((byte) 0)
                    .putShort((short) columns.size())
                    .putInt(0) // operation count, patched by finish()
                    .putShort((short) 0) // 32-bit literal count, patched by finish()
                    .putShort((short) 0) // 64-bit literal count, patched by finish()
                    .putInt(0); // program unit count, patched by finish()
            for (int i = 0, n = columns.size(); i < n; i++) {
                final Column column = columns.getQuick(i);
                sink.putInt(column.columnId).putInt(column.columnType);
            }
        }

        private void columnOp(int opcode, Column column) {
            pushLeaf(Long.MIN_VALUE, Long.MAX_VALUE, opcode, columnRef(column));
        }

        private void compareColumns(Column left, byte comparison, Column right, ColumnCompareDomain domain) {
            final int opcode = switch (domain) {
                case I64 -> i64ComparisonOpcode(comparison);
                case F64 -> f64ComparisonOpcode(comparison);
                case VARCHAR -> varcharComparisonOpcode(comparison);
            };
            pushLeaf(
                    Long.MIN_VALUE,
                    Long.MAX_VALUE,
                    opcode,
                    columnRef(left),
                    columnRef(right)
            );
        }

        private void compareVarchar(Column column, byte comparison, ByteList utf8) {
            ensureLiteral64Capacity(1, utf8.size());
            final int literal = appendUtf8Descriptor(utf8, 0, utf8.size());
            pushLeaf(Long.MIN_VALUE, Long.MAX_VALUE, varcharComparisonOpcode(comparison), columnRef(column), literal);
        }

        private void compareF64(Column column, byte comparison, double value, boolean literal32) {
            if (comparison > CMP_NE && !Double.isFinite(value)) {
                throw bindError(0, "ordered DELETE comparison has a non-finite bound");
            }
            final double normalized = Double.isFinite(value) ? value : Double.NaN;
            final int literal = literal32
                    ? appendLiteral32(Float.floatToRawIntBits((float) normalized))
                    : appendLiteral64(Double.doubleToRawLongBits(normalized));
            pushLeaf(
                    Long.MIN_VALUE,
                    Long.MAX_VALUE,
                    f64ComparisonOpcode(comparison),
                    columnRef(column),
                    literal
            );
        }

        private void compareI64(Column column, byte comparison, long value, boolean literal32) {
            long hullLo = Long.MIN_VALUE;
            long hullHi = Long.MAX_VALUE;
            if (column.designatedTimestamp) {
                switch (comparison) {
                    case CMP_EQ -> hullLo = hullHi = value;
                    case CMP_LT -> {
                        if (value == Long.MIN_VALUE) {
                            hullLo = 1;
                            hullHi = 0;
                        } else {
                            hullHi = value - 1;
                        }
                    }
                    case CMP_LE -> hullHi = value;
                    case CMP_GT -> {
                        if (value == Long.MAX_VALUE) {
                            hullLo = 1;
                            hullHi = 0;
                        } else {
                            hullLo = value + 1;
                        }
                    }
                    case CMP_GE -> hullLo = value;
                    default -> {
                    }
                }
            }
            final int literal = literal32 ? appendLiteral32((int) value) : appendLiteral64(value);
            pushLeaf(hullLo, hullHi, i64ComparisonOpcode(comparison), columnRef(column), literal);
        }

        private static int f64ComparisonOpcode(byte comparison) {
            return switch (comparison) {
                case CMP_EQ -> OP_EQ_F64;
                case CMP_NE -> OP_NE_F64;
                case CMP_LT -> OP_LT_F64;
                case CMP_LE -> OP_LE_F64;
                case CMP_GT -> OP_GT_F64;
                case CMP_GE -> OP_GE_F64;
                default -> throw bindError(0, "invalid DELETE floating comparison [comparison=" + comparison + ']');
            };
        }

        private static int i64ComparisonOpcode(byte comparison) {
            return switch (comparison) {
                case CMP_EQ -> OP_EQ_I64;
                case CMP_NE -> OP_NE_I64;
                case CMP_LT -> OP_LT_I64;
                case CMP_LE -> OP_LE_I64;
                case CMP_GT -> OP_GT_I64;
                case CMP_GE -> OP_GE_I64;
                default -> throw bindError(0, "invalid DELETE integer comparison [comparison=" + comparison + ']');
            };
        }

        private static int varcharComparisonOpcode(byte comparison) {
            return switch (comparison) {
                case CMP_EQ -> OP_EQ_VARCHAR;
                case CMP_NE -> OP_NE_VARCHAR;
                case CMP_LT -> OP_LT_VARCHAR;
                case CMP_LE -> OP_LE_VARCHAR;
                case CMP_GT -> OP_GT_VARCHAR;
                case CMP_GE -> OP_GE_VARCHAR;
                default -> throw bindError(0, "invalid DELETE VARCHAR comparison [comparison=" + comparison + ']');
            };
        }

        private int finish() {
            if (operationCount == 0) {
                throw bindError(0, "empty DELETE predicate program");
            }
            if (stackDepth != 1) {
                throw bindError(0, "invalid DELETE predicate stack depth [depth=" + stackDepth + ']');
            }
            while (((sink.size() - encodedStart) & 7) != 0) {
                sink.putByte((byte) 0);
            }
            final int tailBytes = literalByteCount();
            final int encodedBytes = sink.size() - encodedStart
                    + literals64.size() * LITERAL64_BYTES
                    + literals32.size() * LITERAL32_BYTES
                    + tailBytes;
            if (encodedBytes > MAX_ENCODED_BYTES) {
                throw bindError(0, "DELETE predicate exceeds the 16 KiB encoded limit [actual="
                        + encodedBytes + ", maximum=" + MAX_ENCODED_BYTES + ']');
            }
            // The 64-bit pool comes first so both tables are naturally aligned without an
            // inter-table padding word. Optional UTF-8 literal bytes follow without padding.
            for (int i = 0, n = literals64.size(); i < n; i++) {
                sink.putLong(literals64.getQuick(i));
            }
            for (int i = 0, n = literals32.size(); i < n; i++) {
                sink.putInt(literals32.getQuick(i));
            }
            for (int i = 0; i < tailBytes; i++) {
                sink.putByte(literalBytes.getQuick(i));
            }
            final long header = sink.ptr() + encodedStart;
            Unsafe.putByte(header + 1, tailBytes > 0 ? FLAG_LITERAL_BYTES : (byte) 0);
            Unsafe.putInt(header + 4, operationCount);
            Unsafe.putShort(header + 8, (short) literals32.size());
            Unsafe.putShort(header + 10, (short) literals64.size());
            Unsafe.putInt(header + 12, programUnitCount);
            return encodedBytes;
        }

        private ByteList candidateBytes() {
            if (candidateBytes == null) {
                candidateBytes = new ByteList(64);
            }
            candidateBytes.clear();
            return candidateBytes;
        }

        private ByteList uniqueBytes() {
            if (uniqueBytes == null) {
                uniqueBytes = new ByteList(128);
            }
            uniqueBytes.clear();
            return uniqueBytes;
        }

        private int literalByteCount() {
            return literalBytes == null ? 0 : literalBytes.size();
        }

        private int appendUtf8Descriptor(ByteList src, int srcOffset, int len) {
            final int tailOffset = literalByteCount();
            if (len > 0) {
                if (literalBytes == null) {
                    literalBytes = new ByteList(len);
                }
                for (int i = 0; i < len; i++) {
                    literalBytes.add(src.getQuick(srcOffset + i));
                }
            }
            final int index = literals64.size();
            literals64.add(((long) len << 32) | (tailOffset & 0xffffffffL));
            return literal64Ref(index);
        }

        private void inVarchar(Column column, ByteList bytes, long[] sortedSpans, int count) {
            ensureLiteral64Capacity(count, bytes.size());
            final int firstLiteral = literal64Ref(literals64.size());
            for (int i = 0; i < count; i++) {
                final long span = sortedSpans[i];
                appendUtf8Descriptor(bytes, (int) span, (int) (span >>> 32));
            }
            pushLeaf(Long.MIN_VALUE, Long.MAX_VALUE, OP_IN_VARCHAR, columnRef(column), firstLiteral, count);
        }

        private long hullHi() {
            validateHull();
            return hulls.getQuick(1);
        }

        private long hullLo() {
            validateHull();
            return hulls.getQuick(0);
        }

        private double[] f64Scratch(int size) {
            if (f64Scratch == null || f64Scratch.length < size) {
                f64Scratch = new double[size];
            }
            return f64Scratch;
        }

        private int[] intScratch(int size) {
            if (intScratch == null || intScratch.length < size) {
                intScratch = new int[size];
            }
            return intScratch;
        }

        private long[] longScratch(int size) {
            if (longScratch == null || longScratch.length < size) {
                longScratch = new long[size];
            }
            return longScratch;
        }

        private CharSequenceHashSet symbolScratch() {
            if (symbolScratch == null) {
                symbolScratch = new CharSequenceHashSet();
            }
            symbolScratch.clear();
            return symbolScratch;
        }

        private void validateHull() {
            if (stackDepth != 1 || hulls.size() != 2) {
                throw bindError(0, "invalid DELETE predicate hull stack [depth=" + stackDepth
                        + ", cells=" + hulls.size() + ']');
            }
        }

        private void inF64(Column column, double[] values, int count, boolean literal32) {
            final int firstLiteral;
            if (literal32) {
                ensureLiteral32Capacity(count);
                final int start = literals32.size();
                for (int i = 0; i < count; i++) {
                    literals32.add(Float.floatToRawIntBits((float) values[i]));
                }
                firstLiteral = literal32Ref(start);
            } else {
                ensureLiteral64Capacity(count, 0);
                final int start = literals64.size();
                for (int i = 0; i < count; i++) {
                    literals64.add(Double.doubleToRawLongBits(values[i]));
                }
                firstLiteral = literal64Ref(start);
            }
            pushLeaf(Long.MIN_VALUE, Long.MAX_VALUE, OP_IN_F64, columnRef(column), firstLiteral, count);
        }

        private void inI64(Column column, long[] values, int count, boolean literal32) {
            final int firstLiteral;
            if (literal32) {
                ensureLiteral32Capacity(count);
                final int start = literals32.size();
                for (int i = 0; i < count; i++) {
                    literals32.add((int) values[i]);
                }
                firstLiteral = literal32Ref(start);
            } else {
                ensureLiteral64Capacity(count, 0);
                final int start = literals64.size();
                for (int i = 0; i < count; i++) {
                    literals64.add(values[i]);
                }
                firstLiteral = literal64Ref(start);
            }
            final long hullLo = column.designatedTimestamp ? values[0] : Long.MIN_VALUE;
            final long hullHi = column.designatedTimestamp ? values[count - 1] : Long.MAX_VALUE;
            pushLeaf(hullLo, hullHi, OP_IN_I64, columnRef(column), firstLiteral, count);
        }

        private void inSymbol(Column column, int[] values, int count, int symbolCount) {
            // Symbols that the table does not know share one key. The limit counts them as written, so that
            // it does not depend on the table and validation, which has none, refuses the same lists.
            ensureLiteral32Capacity(symbolCount);
            unencodedSymbolCount += symbolCount - count;
            final int start = literals32.size();
            for (int i = 0; i < count; i++) {
                literals32.add(values[i]);
            }
            pushLeaf(
                    Long.MIN_VALUE,
                    Long.MAX_VALUE,
                    OP_SYMBOL_IN,
                    columnRef(column),
                    literal32Ref(start),
                    count
            );
        }

        private void timestampRange(Column column, long lo, long hi) {
            if (lo > hi) {
                throw bindError(0, "invalid DELETE timestamp range [lo=" + lo + ", hi=" + hi + ']');
            }
            ensureLiteral64Capacity(2, 0);
            final int loRef = appendLiteral64(lo);
            final int hiRef = appendLiteral64(hi);
            // Partition pruning uses the designated timestamp's units and values. An interval
            // on any other timestamp column constrains that column only.
            pushLeaf(
                    column.designatedTimestamp ? lo : Long.MIN_VALUE,
                    column.designatedTimestamp ? hi : Long.MAX_VALUE,
                    OP_TIMESTAMP_RANGE,
                    columnRef(column),
                    loRef,
                    hiRef
            );
        }

        private void op(int opcode) {
            switch (opcode) {
                case OP_TRUE -> pushLeaf(Long.MIN_VALUE, Long.MAX_VALUE, opcode);
                case OP_FALSE -> pushLeaf(1, 0, opcode);
                case OP_NOT -> {
                    requireStack(1);
                    appendOperation(opcode);
                    final int size = hulls.size();
                    hulls.set(size - 2, Long.MIN_VALUE);
                    hulls.set(size - 1, Long.MAX_VALUE);
                }
                case OP_AND, OP_OR -> {
                    requireStack(2);
                    appendOperation(opcode);
                    final int size = hulls.size();
                    final long leftLo = hulls.getQuick(size - 4);
                    final long leftHi = hulls.getQuick(size - 3);
                    final long rightLo = hulls.getQuick(size - 2);
                    final long rightHi = hulls.getQuick(size - 1);
                    final long resultLo;
                    final long resultHi;
                    if (opcode == OP_AND) {
                        resultLo = Math.max(leftLo, rightLo);
                        resultHi = Math.min(leftHi, rightHi);
                    } else if (leftLo > leftHi) {
                        resultLo = rightLo;
                        resultHi = rightHi;
                    } else if (rightLo > rightHi) {
                        resultLo = leftLo;
                        resultHi = leftHi;
                    } else {
                        resultLo = Math.min(leftLo, rightLo);
                        resultHi = Math.max(leftHi, rightHi);
                    }
                    hulls.set(size - 4, resultLo);
                    hulls.set(size - 3, resultHi);
                    hulls.setPos(size - 2);
                    stackDepth--;
                }
                default -> throw bindError(0, "invalid DELETE predicate operation [opcode=" + opcode + ']');
            }
        }

        private void appendOperation(int... units) {
            if (operationCount == MAX_OPERATIONS) {
                throw bindError(0, "DELETE predicate operation limit exceeded [maximum="
                        + MAX_OPERATIONS + ']');
            }
            for (int unit : units) {
                appendUnit(unit);
            }
            operationCount++;
        }

        private void appendUnit(int unit) {
            if ((unit & ~0xffff) != 0) {
                throw bindError(0, "DELETE predicate program unit is out of range [value=" + unit + ']');
            }
            ensureEncodedCapacity(1, 0, 0, 0);
            sink.putShort((short) unit);
            programUnitCount++;
        }

        private int appendLiteral32(int value) {
            ensureLiteral32Capacity(1);
            final int index = literals32.size();
            literals32.add(value);
            return literal32Ref(index);
        }

        private int appendLiteral64(long value) {
            ensureLiteral64Capacity(1, 0);
            final int index = literals64.size();
            literals64.add(value);
            return literal64Ref(index);
        }

        private static int columnRef(Column column) {
            if (column.ordinal < 0 || column.ordinal > WIRE_OPERAND_INDEX_MASK) {
                throw bindError(0, "DELETE predicate column operand is out of range [column="
                        + column.ordinal + ']');
            }
            return column.ordinal;
        }

        private static int literal32Ref(int index) {
            if (index < 0 || index > WIRE_OPERAND_INDEX_MASK) {
                throw bindError(0, "DELETE predicate 32-bit literal operand is out of range [literal="
                        + index + ']');
            }
            return WIRE_OPERAND_LITERAL32 | index;
        }

        private static int literal64Ref(int index) {
            if (index < 0 || index > WIRE_OPERAND_INDEX_MASK) {
                throw bindError(0, "DELETE predicate 64-bit literal operand is out of range [literal="
                        + index + ']');
            }
            return WIRE_OPERAND_LITERAL64 | index;
        }

        private void ensureLiteral32Capacity(int count) {
            if (count <= 0 || count > MAX_LITERALS - literalCount()) {
                throw bindError(0, "DELETE predicate literal limit exceeded [actual="
                        + ((long) literalCount() + count) + ", maximum=" + MAX_LITERALS + ']');
            }
            ensureEncodedCapacity(0, count, 0, 0);
        }

        private void ensureLiteral64Capacity(int count, int additionalLiteralBytes) {
            if (count <= 0 || count > MAX_LITERALS - literalCount()) {
                throw bindError(0, "DELETE predicate literal limit exceeded [actual="
                        + ((long) literalCount() + count) + ", maximum=" + MAX_LITERALS + ']');
            }
            ensureEncodedCapacity(0, 0, count, additionalLiteralBytes);
        }

        private int literalCount() {
            return literals32.size() + literals64.size() + unencodedSymbolCount;
        }

        /** Rejects an oversized program before the resizable sink can grow past the wire limit. */
        private void ensureEncodedCapacity(
                int additionalProgramUnits,
                int additionalLiterals32,
                int additionalLiterals64,
                int additionalLiteralBytes
        ) {
            final long programEnd = sink.size() - encodedStart
                    + (long) additionalProgramUnits * PROGRAM_UNIT_BYTES;
            final long encodedBytes = ((programEnd + 7) & ~7L)
                    + ((long) literals64.size() + additionalLiterals64) * LITERAL64_BYTES
                    + ((long) literals32.size() + additionalLiterals32) * LITERAL32_BYTES
                    + literalByteCount()
                    + additionalLiteralBytes;
            if (encodedBytes > MAX_ENCODED_BYTES) {
                throw bindError(0, "DELETE predicate exceeds the 16 KiB encoded limit [actual="
                        + encodedBytes + ", maximum=" + MAX_ENCODED_BYTES + ']');
            }
        }

        private void pushLeaf(long hullLo, long hullHi, int... units) {
            if (stackDepth == MAX_STACK_DEPTH) {
                throw bindError(0, "DELETE predicate stack limit exceeded [maximum="
                        + MAX_STACK_DEPTH + ']');
            }
            appendOperation(units);
            hulls.add(hullLo, hullHi);
            stackDepth++;
        }

        private void requireStack(int required) {
            if (stackDepth < required) {
                throw bindError(0, "DELETE predicate stack underflow [actual=" + stackDepth
                        + ", required=" + required + ']');
            }
        }
    }

    private void refuse(int functionIndex, @Nullable String refusal) {
        if (refusal != null) {
            throw bindError(functionPositions.getQuick(functionIndex), refusal);
        }
    }

    private void initFunction(int functionIndex, SqlExecutionContext executionContext) {
        final Function function = functions.getQuick(functionIndex);
        try {
            function.init(null, executionContext);
        } catch (SqlException e) {
            throw bindError(e.getPosition(), e.getFlyweightMessage());
        }
    }

    private void bindBetween(
            SqlExecutionContext executionContext,
            Encoder encoder,
            BoundValue lower,
            BoundValue upper,
            Column column,
            int lowerIndex,
            int upperIndex
    ) {
        initFunction(lowerIndex, executionContext);
        initFunction(upperIndex, executionContext);
        final int tag = ColumnType.tagOf(column.columnType);
        refuse(lowerIndex, betweenRefusal(column.columnType, functions.getQuick(lowerIndex)));
        refuse(upperIndex, betweenRefusal(column.columnType, functions.getQuick(upperIndex)));
        bindValue(lowerIndex, column.columnType, lower);
        bindValue(upperIndex, column.columnType, upper);
        if (lower.isNull) {
            throw bindError(functionPositions.getQuick(lowerIndex), "ordered DELETE comparison has a NULL bound");
        }
        if (upper.isNull) {
            throw bindError(functionPositions.getQuick(upperIndex), "ordered DELETE comparison has a NULL bound");
        }
        final boolean columnIsTemporal = tag == ColumnType.TIMESTAMP || tag == ColumnType.DATE;
        if (columnIsTemporal) {
            final long loA = lower.temporal ? lower.ceilI64 : lower.i64;
            final long hiA = lower.temporal ? lower.floorI64 : lower.i64;
            final long loB = upper.temporal ? upper.ceilI64 : upper.i64;
            final long hiB = upper.temporal ? upper.floorI64 : upper.i64;
            final long lo = Math.min(loA, loB);
            final long hi = Math.max(hiA, hiB);
            if (lo > hi) {
                encoder.op(OP_FALSE);
                return;
            }
            emitIntervalRange(encoder, column, lo, hi);
            return;
        }
        final BoundValue min;
        final BoundValue max;
        if (compareBoundValues(lower, upper) <= 0) {
            min = lower;
            max = upper;
        } else {
            min = upper;
            max = lower;
        }
        emitOrderedBound(encoder, column, CMP_GE, min);
        emitOrderedBound(encoder, column, CMP_LE, max);
        encoder.op(OP_AND);
    }

    private static void emitOrderedBound(Encoder encoder, Column column, byte comparison, BoundValue bound) {
        final int tag = ColumnType.tagOf(column.columnType);
        if (tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE || bound.floating) {
            encoder.compareF64(column, comparison, bound.f64, bound.literal32);
        } else if (bound.temporal) {
            encoder.compareI64(column, comparison, comparison == CMP_GE ? bound.ceilI64 : bound.floorI64, false);
        } else {
            encoder.compareI64(column, comparison, bound.i64, bound.literal32);
        }
    }

    private static void emitIntervalRange(Encoder encoder, Column column, long lo, long hi) {
        if (lo == Numbers.LONG_NULL && hi == Numbers.LONG_NULL) {
            encoder.columnOp(OP_IS_NULL, column);
        } else if (lo > hi) {
            encoder.op(OP_FALSE);
        } else if (column.columnType == ColumnType.DATE) {
            encoder.compareI64(column, CMP_GE, lo, false);
            encoder.compareI64(column, CMP_LE, hi, false);
            encoder.op(OP_AND);
        } else {
            encoder.timestampRange(column, lo, hi);
        }
    }

    private static int compareBoundValues(BoundValue a, BoundValue b) {
        assert a.floating == b.floating;
        return a.floating ? Double.compare(a.f64, b.f64) : Long.compare(a.i64, b.i64);
    }

    private static long checkedAdd(long a, long b) {
        try {
            final long result = Math.addExact(a, b);
            if (result == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return result;
        } catch (ArithmeticException e) {
            throw TickIntervalRangeException.INSTANCE;
        }
    }

    private static long checkedAddScaled(long ts, int count, long unit) {
        try {
            return checkedAdd(ts, Math.multiplyExact((long) count, unit));
        } catch (ArithmeticException e) {
            throw TickIntervalRangeException.INSTANCE;
        }
    }

    private static TimestampDriver checkedDriverFor(int columnType) {
        return columnType == ColumnType.TIMESTAMP_NANO
                ? CheckedNanosTimestampDriver.INSTANCE
                : CheckedMicrosTimestampDriver.INSTANCE;
    }

    private static long checkedMul(long count, long unit) {
        try {
            final long result = Math.multiplyExact(count, unit);
            if (result == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return result;
        } catch (ArithmeticException e) {
            throw TickIntervalRangeException.INSTANCE;
        }
    }

    private static long checkedSub(long a, long b) {
        try {
            final long result = Math.subtractExact(a, b);
            if (result == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return result;
        } catch (ArithmeticException e) {
            throw TickIntervalRangeException.INSTANCE;
        }
    }

    private static CompiledTickExpression compileTickExpr(
            int columnType,
            String text,
            int position,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int timestampType = ColumnType.getTimestampType(columnType);
        final int epochType = columnType == ColumnType.DATE ? ColumnType.DATE : timestampType;
        return IntervalUtils.compileTickExpr(
                checkedDriverFor(columnType),
                executionContext.getCairoEngine().getConfiguration(),
                text,
                0,
                text.length(),
                position,
                epochType
        );
    }

    private static void emitIntervals(Encoder encoder, Column column, LongList intervals) {
        if (intervals.size() == 0) {
            encoder.op(OP_FALSE);
            return;
        }
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            emitIntervalRange(encoder, column, intervals.getQuick(i), intervals.getQuick(i + 1));
            if (i > 0) {
                encoder.op(OP_OR);
            }
        }
    }

    private static void normalizeIntervalRanges(
            int columnType,
            String text,
            int position,
            LongList intervals
    ) throws SqlException {
        if (intervals.size() == 0) {
            return;
        }
        int out = 0;
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            long lo = intervals.getQuick(i);
            long hi = intervals.getQuick(i + 1);
            if (lo != Numbers.LONG_NULL || hi != Numbers.LONG_NULL) {
                if (lo <= hi && (lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL)) {
                    throw SqlException.$(position, "DELETE timestamp interval is out of "
                            + ColumnType.nameOf(columnType) + " range [value=").put(text).put(']');
                }
                if (lo > hi) {
                    continue;
                }
                if (columnType == ColumnType.DATE) {
                    lo = MillisTimestampDriver.INSTANCE.ceilFrom(lo, ColumnType.TIMESTAMP_MICRO);
                    hi = MillisTimestampDriver.INSTANCE.floorFrom(hi, ColumnType.TIMESTAMP_MICRO);
                    if (lo > hi) {
                        continue;
                    }
                }
            }
            intervals.setQuick(out++, lo);
            intervals.setQuick(out++, hi);
        }
        intervals.setPos(out);
    }

    private static void parseIntervalRanges(
            int columnType,
            String text,
            int position,
            SqlExecutionContext executionContext,
            ComparedInstant instant,
            LongList intervals
    ) throws SqlException {
        boolean parsedInstant = false;
        try {
            final TimestampDriver keyDriver = ComparedInstant.getDriver(columnType);
            if (!instant.ofText(keyDriver, text).isLiteral()) {
                if (columnType == ColumnType.DATE) {
                    // Emit DATE epoch ms directly without widening through TIMESTAMP_MICRO (which overflows *1000).
                    final long ceil = instant.getCeil(keyDriver);
                    if (ceil == instant.getFloor(keyDriver)) {
                        intervals.add(ceil, ceil);
                    }
                    return;
                }
                IntervalSearch.addInstant(columnType, instant, intervals);
                parsedInstant = true;
            }
        } catch (NumericException ignore) {
            // Fall through to tick expression parsing.
        }
        if (!parsedInstant) {
            final int timestampType = ColumnType.getTimestampType(columnType);
            final int epochType = columnType == ColumnType.DATE ? ColumnType.DATE : timestampType;
            try {
                IntervalUtils.parseTickExpr(
                        checkedDriverFor(columnType),
                        executionContext.getCairoEngine().getConfiguration(),
                        text,
                        0,
                        text.length(),
                        position,
                        intervals,
                        Misc.getThreadLocalSink(),
                        executionContext.getNow(timestampType),
                        epochType,
                        CheckedNanosTimestampDriver.INSTANCE
                );
            } catch (TickIntervalRangeException e) {
                throw SqlException.$(position, "DELETE timestamp interval is out of "
                        + ColumnType.nameOf(columnType) + " range [value=").put(text).put(']');
            }
        }
        normalizeIntervalRanges(columnType, text, position, intervals);
    }

    private static final class TickIntervalRangeException extends RuntimeException {
        private static final TickIntervalRangeException INSTANCE = new TickIntervalRangeException();

        private TickIntervalRangeException() {
            super(null, null, false, false);
        }
    }

    /**
     * MicrosTimestampDriver variant that throws {@link TickIntervalRangeException} on unknown
     * duration/offset units, NULL anchors, or signed 64-bit microsecond overflow/wraparound during
     * tick-expression evaluation instead of silently deleting wrapped or historical rows.
     */
    private static final class CheckedMicrosTimestampDriver extends MicrosTimestampDriver {
        private static final CheckedMicrosTimestampDriver INSTANCE = new CheckedMicrosTimestampDriver();
        private static final int MAX_YEAR = Micros.getYear(Long.MAX_VALUE);
        private static final int MIN_YEAR = Micros.getYear(Long.MIN_VALUE + 1);
        private static final long MIN_YEAR_END = Micros.yearMicros(MIN_YEAR + 1, CommonUtils.isLeapYear(MIN_YEAR + 1));

        private static long checkedAddYearMicros(int year, boolean isLeap, long offsetMicros) {
            if (year < MIN_YEAR || year > MAX_YEAR) {
                throw TickIntervalRangeException.INSTANCE;
            }
            if (year == MIN_YEAR) {
                final long yearLen = (isLeap ? 366L : 365L) * Micros.DAY_MICROS;
                return checkedAdd(MIN_YEAR_END, checkedSub(offsetMicros, yearLen));
            }
            return checkedAdd(Micros.yearMicros(year, isLeap), offsetMicros);
        }

        @Override
        public long add(long timestamp, char type, int stride) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return switch (type) {
                case 'n' -> checkedAdd(timestamp, stride / 1000L);
                case 'u' -> checkedAdd(timestamp, stride);
                case 'T' -> checkedAddScaled(timestamp, stride, Micros.MILLI_MICROS);
                case 's' -> checkedAddScaled(timestamp, stride, Micros.SECOND_MICROS);
                case 'm' -> checkedAddScaled(timestamp, stride, Micros.MINUTE_MICROS);
                case 'h' -> checkedAddScaled(timestamp, stride, Micros.HOUR_MICROS);
                case 'd' -> checkedAddScaled(timestamp, stride, Micros.DAY_MICROS);
                case 'w' -> checkedAddScaled(timestamp, stride, Micros.WEEK_MICROS);
                case 'M' -> addMonths(timestamp, stride);
                case 'y' -> addYears(timestamp, stride);
                default -> throw TickIntervalRangeException.INSTANCE;
            };
        }

        @Override
        public long addDays(long timestamp, int days) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedAddScaled(timestamp, days, Micros.DAY_MICROS);
        }

        @Override
        public long addMonths(long timestamp, int months) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            if (months == 0) {
                return timestamp;
            }
            final int y = Micros.getYear(timestamp);
            final boolean leap = CommonUtils.isLeapYear(y);
            final int m = Micros.getMonthOfYear(timestamp, y, leap);
            final int d = Micros.getDayOfMonth(timestamp, y, m, leap);
            final long totalMonths = (long) y * 12L + (m - 1L) + (long) months;
            final long newYearLong = Math.floorDiv(totalMonths, 12L);
            if (newYearLong < MIN_YEAR || newYearLong > MAX_YEAR) {
                throw TickIntervalRangeException.INSTANCE;
            }
            final int newYear = (int) newYearLong;
            final int newMonth = (int) Math.floorMod(totalMonths, 12L) + 1;
            final boolean newLeap = CommonUtils.isLeapYear(newYear);
            final int newDay = Math.min(d, CommonUtils.getDaysPerMonth(newMonth, newLeap));
            final long offset = Micros.monthOfYearMicros(newMonth, newLeap)
                    + (newDay - 1L) * Micros.DAY_MICROS
                    + Math.floorMod(timestamp, Micros.DAY_MICROS);
            return checkedAddYearMicros(newYear, newLeap, offset);
        }

        @Override
        public long addWeeks(long timestamp, int weeks) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedAddScaled(timestamp, weeks, Micros.WEEK_MICROS);
        }

        @Override
        public long addYears(long timestamp, int years) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            if (years == 0) {
                return timestamp;
            }
            final int y = Micros.getYear(timestamp);
            final long newYearLong = (long) y + (long) years;
            if (newYearLong < MIN_YEAR || newYearLong > MAX_YEAR) {
                throw TickIntervalRangeException.INSTANCE;
            }
            final int newYear = (int) newYearLong;
            final boolean leap1 = CommonUtils.isLeapYear(y);
            final boolean leap2 = CommonUtils.isLeapYear(newYear);
            final int m = Micros.getMonthOfYear(timestamp, y, leap1);
            final int d = Math.min(Micros.getDayOfMonth(timestamp, y, m, leap1), CommonUtils.getDaysPerMonth(m, leap2));
            final long offset = Micros.monthOfYearMicros(m, leap2)
                    + (d - 1L) * Micros.DAY_MICROS
                    + Math.floorMod(timestamp, Micros.DAY_MICROS);
            return checkedAddYearMicros(newYear, leap2, offset);
        }

        @Override
        public long endOfDay(long start) {
            if (start == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedAdd(start, Micros.DAY_MICROS - 1L);
        }

        @Override
        public long fromDate(long date) {
            if (date == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedMul(date, Micros.MILLI_MICROS);
        }

        @Override
        public long fromDays(int days) {
            return checkedMul(days, Micros.DAY_MICROS);
        }

        @Override
        public long fromHours(int hours) {
            return checkedMul(hours, Micros.HOUR_MICROS);
        }

        @Override
        public long fromMillis(long millis) {
            return fromDate(millis);
        }

        @Override
        public long fromMinutes(int minutes) {
            return checkedMul(minutes, Micros.MINUTE_MICROS);
        }

        @Override
        public long fromSeconds(long seconds) {
            return checkedMul(seconds, Micros.SECOND_MICROS);
        }

        @Override
        public long fromWeeks(int weeks) {
            return checkedMul(weeks, Micros.WEEK_MICROS);
        }

        @Override
        public long startOfDay(long now, int shiftDays) {
            return Micros.floorDD(addDays(now, shiftDays));
        }

        @Override
        public long toUTC(long localTimestamp, TimeZoneRules zoneRules) {
            if (localTimestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedSub(localTimestamp, zoneRules.getLocalOffset(localTimestamp));
        }
    }

    /**
     * NanosTimestampDriver variant that throws {@link TickIntervalRangeException} on unknown
     * duration/offset units, NULL anchors, or signed 64-bit nanosecond overflow, wraparound, or
     * clamping during tick-expression evaluation instead of silently deleting wrapped rows.
     */
    private static final class CheckedNanosTimestampDriver extends NanosTimestampDriver {
        private static final CheckedNanosTimestampDriver INSTANCE = new CheckedNanosTimestampDriver();

        private static long checkedAddYearNanos(int year, boolean isLeap, long offsetNanos) {
            if (year > 1677 && year < 2262) {
                return checkedAdd(Nanos.yearNanos(year, isLeap), offsetNanos);
            }
            if (year < 1677 || year > 2262) {
                throw TickIntervalRangeException.INSTANCE;
            }
            if (year == 1677) {
                final long yearEnd = Nanos.yearNanos(1678, false);
                final long offsetFromEnd = checkedSub(offsetNanos, 365L * Nanos.DAY_NANOS);
                return checkedAdd(yearEnd, offsetFromEnd);
            }
            return checkedAdd(Nanos.yearNanos(year, isLeap), offsetNanos);
        }

        private static void parseCheckedIsoWeekInterval(
                CharSequence input,
                int p,
                int lim,
                int year,
                short operation,
                LongList out
        ) throws NumericException {
            p++; // skip 'W'
            if (lim - p < 2) {
                throw NumericException.instance();
            }
            final int week = Numbers.parseInt(input, p, p + 2);
            p += 2;
            CommonUtils.checkRange(week, 1, CommonUtils.getWeeks(year));

            final boolean leap = CommonUtils.isLeapYear(year);
            final long mondayOffset = CommonUtils.getIsoYearDayOffset(year) * Nanos.DAY_NANOS
                    + (week - 1L) * Nanos.WEEK_NANOS;

            final long startOffset;
            final long endOffset;
            if (p < lim && input.charAt(p) == '-') {
                p++;
                if (p >= lim) {
                    throw NumericException.instance();
                }
                final int dow = Numbers.parseInt(input, p, p + 1);
                p++;
                CommonUtils.checkRange(dow, 1, 7);
                final long dayOffset = mondayOffset + (dow - 1L) * Nanos.DAY_NANOS;

                if (p < lim && (input.charAt(p) == 'T' || input.charAt(p) == ' ')) {
                    p++;
                    if (lim - p < 2) {
                        throw NumericException.instance();
                    }
                    final int hour = Numbers.parseInt(input, p, p + 2);
                    p += 2;
                    CommonUtils.checkRange(hour, 0, 23);

                    if (CommonUtils.checkLen3(p, lim)) {
                        CommonUtils.checkChar(input, p++, lim, ':');
                        final int min = Numbers.parseInt(input, p, p + 2);
                        p += 2;
                        CommonUtils.checkRange(min, 0, 59);

                        if (CommonUtils.checkLen3(p, lim)) {
                            CommonUtils.checkChar(input, p++, lim, ':');
                            final int sec = Numbers.parseInt(input, p, p + 2);
                            p += 2;
                            CommonUtils.checkRange(sec, 0, 59);

                            final long secOffset = dayOffset
                                    + hour * Nanos.HOUR_NANOS
                                    + min * Nanos.MINUTE_NANOS
                                    + sec * Nanos.SECOND_NANOS;
                            if (p < lim && input.charAt(p) == '.') {
                                p++;
                                final int nanoLim = p + 9;
                                if (nanoLim < lim) {
                                    throw NumericException.instance();
                                }
                                int nanos = 0;
                                for (; p < lim; p++) {
                                    final char c = input.charAt(p);
                                    if (c < '0' || c > '9') {
                                        throw NumericException.instance();
                                    }
                                    nanos = nanos * 10 + (c - '0');
                                }
                                final int remainingDigits = nanoLim - p;
                                nanos *= CommonUtils.tenPow(remainingDigits);
                                startOffset = secOffset + nanos;
                                endOffset = startOffset + CommonUtils.tenPow(remainingDigits) - 1L;
                            } else if (p == lim) {
                                startOffset = secOffset;
                                endOffset = secOffset + 999_999_999L;
                            } else {
                                throw NumericException.instance();
                            }
                        } else {
                            startOffset = dayOffset + hour * Nanos.HOUR_NANOS + min * Nanos.MINUTE_NANOS;
                            endOffset = startOffset + 59L * Nanos.SECOND_NANOS + 999_999_999L;
                        }
                    } else {
                        startOffset = dayOffset + hour * Nanos.HOUR_NANOS;
                        endOffset = startOffset + 59L * Nanos.MINUTE_NANOS + 59L * Nanos.SECOND_NANOS + 999_999_999L;
                    }
                } else if (p == lim) {
                    startOffset = dayOffset;
                    endOffset = dayOffset + Nanos.DAY_NANOS - 1L;
                } else {
                    throw NumericException.instance();
                }
            } else if (p == lim) {
                startOffset = mondayOffset;
                endOffset = mondayOffset + 7L * Nanos.DAY_NANOS - 1L;
            } else {
                throw NumericException.instance();
            }

            final long lo = checkedAddYearNanos(year, leap, startOffset);
            final long hi = checkedAddYearNanos(year, leap, endOffset);
            IntervalUtils.encodeInterval(lo, hi, operation, out);
        }

        @Override
        public long add(long timestamp, char type, int stride) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return switch (type) {
                case 'n' -> checkedAdd(timestamp, stride);
                case 'u' -> checkedAddScaled(timestamp, stride, Nanos.MICRO_NANOS);
                case 'T' -> checkedAddScaled(timestamp, stride, Nanos.MILLI_NANOS);
                case 's' -> checkedAddScaled(timestamp, stride, Nanos.SECOND_NANOS);
                case 'm' -> checkedAddScaled(timestamp, stride, Nanos.MINUTE_NANOS);
                case 'h' -> checkedAddScaled(timestamp, stride, Nanos.HOUR_NANOS);
                case 'd' -> checkedAddScaled(timestamp, stride, Nanos.DAY_NANOS);
                case 'w' -> checkedAddScaled(timestamp, stride, Nanos.WEEK_NANOS);
                case 'M' -> addMonths(timestamp, stride);
                case 'y' -> addYears(timestamp, stride);
                default -> throw TickIntervalRangeException.INSTANCE;
            };
        }

        @Override
        public long addDays(long timestamp, int days) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedAddScaled(timestamp, days, Nanos.DAY_NANOS);
        }

        @Override
        public long addMonths(long timestamp, int months) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            if (months == 0) {
                return timestamp;
            }
            final int y = Nanos.getYear(timestamp);
            final boolean leap = CommonUtils.isLeapYear(y);
            final int m = Nanos.getMonthOfYear(timestamp, y, leap);
            final int d = Nanos.getDayOfMonth(timestamp, y, m, leap);
            final long totalMonths = (long) y * 12L + (m - 1L) + (long) months;
            final long newYearLong = Math.floorDiv(totalMonths, 12L);
            if (newYearLong < 1677L || newYearLong > 2262L) {
                throw TickIntervalRangeException.INSTANCE;
            }
            final int newYear = (int) newYearLong;
            final int newMonth = (int) Math.floorMod(totalMonths, 12L) + 1;
            final boolean newLeap = CommonUtils.isLeapYear(newYear);
            final int newDay = Math.min(d, CommonUtils.getDaysPerMonth(newMonth, newLeap));
            final long offset = Nanos.monthOfYearNanos(newMonth, newLeap)
                    + (newDay - 1L) * Nanos.DAY_NANOS
                    + Math.floorMod(timestamp, Nanos.DAY_NANOS);
            return checkedAddYearNanos(newYear, newLeap, offset);
        }

        @Override
        public long addWeeks(long timestamp, int weeks) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedAddScaled(timestamp, weeks, Nanos.WEEK_NANOS);
        }

        @Override
        public long addYears(long timestamp, int years) {
            if (timestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            if (years == 0) {
                return timestamp;
            }
            final int y = Nanos.getYear(timestamp);
            final long newYearLong = (long) y + (long) years;
            if (newYearLong < 1677L || newYearLong > 2262L) {
                throw TickIntervalRangeException.INSTANCE;
            }
            final int newYear = (int) newYearLong;
            final boolean leap1 = CommonUtils.isLeapYear(y);
            final boolean leap2 = CommonUtils.isLeapYear(newYear);
            final int m = Nanos.getMonthOfYear(timestamp, y, leap1);
            final int d = Math.min(Nanos.getDayOfMonth(timestamp, y, m, leap1), CommonUtils.getDaysPerMonth(m, leap2));
            final long offset = Nanos.monthOfYearNanos(m, leap2)
                    + (d - 1L) * Nanos.DAY_NANOS
                    + Math.floorMod(timestamp, Nanos.DAY_NANOS);
            return checkedAddYearNanos(newYear, leap2, offset);
        }

        @Override
        public long endOfDay(long start) {
            if (start == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedAdd(start, Nanos.DAY_NANOS - 1L);
        }

        @Override
        public long from(long timestamp, int columnType) {
            if (ColumnType.isTimestampMicro(columnType)) {
                return fromMicros(timestamp);
            }
            if (columnType == ColumnType.DATE) {
                return fromDate(timestamp);
            }
            return timestamp;
        }

        @Override
        public long fromDate(long date) {
            return fromMillis(date);
        }

        @Override
        public long fromDays(int days) {
            return checkedMul(days, Nanos.DAY_NANOS);
        }

        @Override
        public long fromHours(int hours) {
            return checkedMul(hours, Nanos.HOUR_NANOS);
        }

        @Override
        public long fromMicros(long micros) {
            if (micros == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedMul(micros, Nanos.MICRO_NANOS);
        }

        @Override
        public long fromMillis(long millis) {
            if (millis == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedMul(millis, Nanos.MILLI_NANOS);
        }

        @Override
        public long fromMinutes(int minutes) {
            return checkedMul(minutes, Nanos.MINUTE_NANOS);
        }

        @Override
        public long fromSeconds(long seconds) {
            return checkedMul(seconds, Nanos.SECOND_NANOS);
        }

        @Override
        public long fromWeeks(int weeks) {
            return checkedMul(weeks, Nanos.WEEK_NANOS);
        }

        @Override
        public void parseInterval(CharSequence input, int pos, int lim, short operation, LongList out) throws NumericException {
            if (lim - pos < 4) {
                throw NumericException.instance();
            }
            int p = pos;
            final int year = Numbers.parseInt(input, p, p += 4);
            final boolean leap = CommonUtils.isLeapYear(year);
            final long startOffset;
            final long endOffset;
            if (CommonUtils.checkLen3(p, lim)) {
                CommonUtils.checkChar(input, p++, lim, '-');
                if (p < lim && input.charAt(p) == 'W') {
                    parseCheckedIsoWeekInterval(input, p, lim, year, operation, out);
                    return;
                }
                final int month = Numbers.parseInt(input, p, p += 2);
                CommonUtils.checkRange(month, 1, 12);
                if (CommonUtils.checkLen3(p, lim)) {
                    CommonUtils.checkChar(input, p++, lim, '-');
                    final int day = Numbers.parseInt(input, p, p += 2);
                    CommonUtils.checkRange(day, 1, CommonUtils.getDaysPerMonth(month, leap));
                    final long dayOffset = Nanos.monthOfYearNanos(month, leap) + (day - 1L) * Nanos.DAY_NANOS;
                    if (CommonUtils.checkLen3(p, lim)) {
                        CommonUtils.checkChar(input, p++, lim, 'T');
                        final int hour = Numbers.parseInt(input, p, p += 2);
                        CommonUtils.checkRange(hour, 0, 23);
                        if (CommonUtils.checkLen3(p, lim)) {
                            CommonUtils.checkChar(input, p++, lim, ':');
                            final int min = Numbers.parseInt(input, p, p += 2);
                            CommonUtils.checkRange(min, 0, 59);
                            if (CommonUtils.checkLen3(p, lim)) {
                                CommonUtils.checkChar(input, p++, lim, ':');
                                final int sec = Numbers.parseInt(input, p, p += 2);
                                CommonUtils.checkRange(sec, 0, 59);
                                final long secOffset = dayOffset
                                        + hour * Nanos.HOUR_NANOS
                                        + min * Nanos.MINUTE_NANOS
                                        + sec * Nanos.SECOND_NANOS;
                                if (p < lim && input.charAt(p) == '.') {
                                    p++;
                                    final int nanoLim = p + 9;
                                    if (nanoLim < lim) {
                                        throw NumericException.instance();
                                    }
                                    int nanos = 0;
                                    for (; p < lim; p++) {
                                        final char c = input.charAt(p);
                                        if (c < '0' || c > '9') {
                                            throw NumericException.instance();
                                        }
                                        nanos = nanos * 10 + (c - '0');
                                    }
                                    final int remainingDigits = nanoLim - p;
                                    nanos *= CommonUtils.tenPow(remainingDigits);
                                    startOffset = secOffset + nanos;
                                    endOffset = startOffset + CommonUtils.tenPow(remainingDigits) - 1L;
                                } else if (p == lim) {
                                    startOffset = secOffset;
                                    endOffset = secOffset + 999_999_999L;
                                } else {
                                    throw NumericException.instance();
                                }
                            } else {
                                startOffset = dayOffset + hour * Nanos.HOUR_NANOS + min * Nanos.MINUTE_NANOS;
                                endOffset = startOffset + 59L * Nanos.SECOND_NANOS + 999_999_999L;
                            }
                        } else {
                            startOffset = dayOffset + hour * Nanos.HOUR_NANOS;
                            endOffset = startOffset + 59L * Nanos.MINUTE_NANOS + 59L * Nanos.SECOND_NANOS + 999_999_999L;
                        }
                    } else {
                        startOffset = dayOffset;
                        endOffset = dayOffset + Nanos.DAY_NANOS - 1L;
                    }
                } else {
                    startOffset = Nanos.monthOfYearNanos(month, leap);
                    endOffset = startOffset + (long) CommonUtils.getDaysPerMonth(month, leap) * Nanos.DAY_NANOS - 1L;
                }
            } else {
                startOffset = 0L;
                endOffset = (leap ? 366L : 365L) * Nanos.DAY_NANOS - 1L;
            }
            final long lo = checkedAddYearNanos(year, leap, startOffset);
            final long hi = checkedAddYearNanos(year, leap, endOffset);
            IntervalUtils.encodeInterval(lo, hi, operation, out);
        }

        @Override
        public long startOfDay(long now, int shiftDays) {
            return Nanos.floorDD(addDays(now, shiftDays));
        }

        @Override
        public long toUTC(long localTimestamp, TimeZoneRules zoneRules) {
            if (localTimestamp == Numbers.LONG_NULL) {
                throw TickIntervalRangeException.INSTANCE;
            }
            return checkedSub(localTimestamp, zoneRules.getLocalOffset(localTimestamp));
        }
    }

    private void bindCompare(
            TableWriter writer,
            SqlExecutionContext executionContext,
            Encoder encoder,
            BoundValue value,
            byte comparison,
            long leftOperand,
            long rightOperand
    ) {
        final Column leftColumn = boundColumn(leftOperand);
        final Column rightColumn = boundColumn(rightOperand);
        if (leftColumn != null && rightColumn != null) {
            final ColumnCompareDomain domain = classifyColumnPair(leftColumn.columnType, rightColumn.columnType, comparison);
            if (domain == null) {
                throw bindError(0, "DELETE predicate columns are not comparable [left=" + leftColumn.name
                        + ", leftType=" + ColumnType.nameOf(leftColumn.columnType)
                        + ", right=" + rightColumn.name
                        + ", rightType=" + ColumnType.nameOf(rightColumn.columnType) + ']');
            }
            encoder.compareColumns(leftColumn, comparison, rightColumn, domain);
            return;
        }
        final Column column;
        final int functionIndex;
        if (leftColumn != null) {
            column = leftColumn;
            functionIndex = operandIndex(rightOperand);
        } else {
            column = rightColumn;
            functionIndex = operandIndex(leftOperand);
            comparison = reverse(comparison);
        }
        initFunction(functionIndex, executionContext);
        final int tag = ColumnType.tagOf(column.columnType);
        refuse(functionIndex, compareRefusal(column, comparison, functions.getQuick(functionIndex)));
        if (tag == ColumnType.VARCHAR) {
            final ByteList utf8 = encoder.candidateBytes();
            final boolean nonNull = readValidUtf8(
                    functions.getQuick(functionIndex),
                    functionPositions.getQuick(functionIndex),
                    utf8
            );
            if (!nonNull) {
                if (comparison == CMP_EQ || comparison == CMP_NE) {
                    encoder.columnOp(comparison == CMP_EQ ? OP_IS_NULL : OP_IS_NOT_NULL, column);
                    return;
                }
                throw bindError(functionPositions.getQuick(functionIndex), "ordered DELETE comparison has a NULL bound");
            }
            encoder.compareVarchar(column, comparison, utf8);
            return;
        }
        bindValue(functionIndex, column.columnType, value);
        if (value.isNull) {
            if (comparison == CMP_EQ || comparison == CMP_NE) {
                final Function function = functions.getQuick(functionIndex);
                if (isNullReadAsZero(tag, function)) {
                    throw bindError(functionPositions.getQuick(functionIndex), "DELETE does not support comparing a column of type "
                            + ColumnType.nameOf(column.columnType) + " with a NULL of type " + ColumnType.nameOf(function.getType())
                            + ", use " + (isByteOrShort(tag) ? "an unquoted integer" : "IS NULL"));
                }
                encoder.columnOp(comparison == CMP_EQ ? OP_IS_NULL : OP_IS_NOT_NULL, column);
                return;
            }
            throw bindError(functionPositions.getQuick(functionIndex), "ordered DELETE comparison has a NULL bound");
        }

        if (tag == ColumnType.SYMBOL) {
            encoder.compareI64(
                    column,
                    comparison,
                    symbolKey(writer, column, value.text),
                    true
            );
        } else if (tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE || value.floating) {
            encoder.compareF64(column, comparison, value.f64, value.literal32);
        } else if (value.temporal) {
            final boolean exact = value.floorI64 == value.ceilI64;
            switch (comparison) {
                case CMP_EQ -> {
                    if (!exact) {
                        encoder.op(OP_FALSE);
                    } else {
                        encoder.compareI64(column, CMP_EQ, value.floorI64, false);
                    }
                }
                case CMP_NE -> {
                    if (!exact) {
                        encoder.op(OP_TRUE);
                    } else {
                        encoder.compareI64(column, CMP_NE, value.floorI64, false);
                    }
                }
                case CMP_LT, CMP_GE -> encoder.compareI64(column, comparison, value.ceilI64, false);
                case CMP_GT, CMP_LE -> encoder.compareI64(column, comparison, value.floorI64, false);
                default -> throw new IllegalArgumentException("invalid DELETE comparison " + comparison);
            }
        } else {
            encoder.compareI64(column, comparison, value.i64, value.literal32);
        }
    }

    private void bindIn(
            TableWriter writer,
            SqlExecutionContext executionContext,
            Encoder encoder,
            BoundValue value,
            Column column,
            int firstOperand,
            int valueCount
    ) {
        if (valueCount > MAX_LITERALS) {
            throw bindError(0, "DELETE IN literal limit exceeded [actual=" + valueCount
                    + ", maximum=" + MAX_LITERALS + ']');
        }

        // Initialize every runtime operand once before inspecting its runtime type so
        // untyped bind variables report their bound type before routing.
        final boolean allowVarcharArray = valueCount == 1;
        for (int i = 0; i < valueCount; i++) {
            final int fnIndex = operandIndex(inOperands.getQuick(firstOperand + i));
            initFunction(fnIndex, executionContext);
            refuse(fnIndex, inRefusal(column.columnType, functions.getQuick(fnIndex), allowVarcharArray));
        }

        final int tag = ColumnType.tagOf(column.columnType);
        if (tag == ColumnType.VARCHAR) {
            bindVarcharIn(encoder, column, firstOperand, valueCount);
            return;
        }
        if ((ColumnType.isTimestamp(column.columnType) || column.columnType == ColumnType.DATE)
                && valueCount == 1) {
            final int functionIndex = operandIndex(inOperands.getQuick(firstOperand));
            if (ColumnType.isVarcharOrString(functions.getQuick(functionIndex).getType())) {
                bindTimestampInterval(executionContext, encoder, value, column, functionIndex);
                return;
            }
        }
        if (tag == ColumnType.SYMBOL) {
            final int[] keys = encoder.intScratch(valueCount);
            final CharSequenceHashSet symbols = encoder.symbolScratch();
            for (int i = 0; i < valueCount; i++) {
                final int functionIndex = operandIndex(inOperands.getQuick(firstOperand + i));
                final Function function = functions.getQuick(functionIndex);
                final CharSequence symbol;
                if (valueCount == 1 && isVarcharArray(function.getType())) {
                    symbol = singleArrayElement(function, functionPositions.getQuick(functionIndex));
                } else {
                    bindValue(functionIndex, column.columnType, value);
                    symbol = value.isNull ? null : value.text;
                }
                symbols.add(symbol);
                keys[i] = symbol == null ? SymbolTable.VALUE_IS_NULL : symbolKey(writer, column, symbol);
            }
            Arrays.sort(keys, 0, valueCount);
            encoder.inSymbol(column, keys, deduplicate(keys, valueCount), symbols.size());
            return;
        }

        if (tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE) {
            final double[] set = encoder.f64Scratch(valueCount);
            boolean literal32 = true;
            int setSize = 0;
            for (int i = 0; i < valueCount; i++) {
                bindValue(
                        operandIndex(inOperands.getQuick(firstOperand + i)),
                        column.columnType,
                        value
                );
                if (!value.isNull && value.temporal && value.floorI64 != value.ceilI64) {
                    continue;
                }
                // Only FLOAT (f32) and NULL literals fit losslessly in literals32; integral
                // elements (e.g. 31-bit INT mixed with FLOAT) must stay in literals64.
                literal32 &= (value.floating && value.literal32) || (value.isNull && value.literal32);
                final double element = value.isNull ? Double.NaN : value.f64;
                set[setSize++] = Double.isFinite(element) ? element : Double.NaN;
            }
            if (setSize == 0) {
                encoder.op(OP_FALSE);
                return;
            }
            Arrays.sort(set, 0, setSize);
            encoder.inF64(column, set, deduplicate(set, setSize), literal32);
            return;
        }

        final int bindTargetType = switch (tag) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT -> ColumnType.LONG;
            default -> column.columnType;
        };
        final long[] longSet = encoder.longScratch(valueCount);
        boolean longLiteral32 = true;
        boolean nullPresent = false;
        int longSetSize = 0;
        for (int i = 0; i < valueCount; i++) {
            bindValue(operandIndex(inOperands.getQuick(firstOperand + i)), bindTargetType, value);
            if (value.isNull) {
                nullPresent = true;
                continue;
            }
            assert !value.floating;
            if (value.temporal && value.floorI64 != value.ceilI64) {
                continue;
            }
            longLiteral32 &= value.literal32;
            longSet[longSetSize++] = value.i64;
        }
        if (longSetSize > 0) {
            Arrays.sort(longSet, 0, longSetSize);
            encoder.inI64(column, longSet, deduplicate(longSet, longSetSize), longLiteral32);
        }
        finishInWithNull(encoder, column, longSetSize > 0, nullPresent);
    }

    private static void finishInWithNull(Encoder encoder, Column column, boolean hasSet, boolean nullPresent) {
        if (nullPresent) {
            encoder.columnOp(OP_IS_NULL, column);
            if (hasSet) {
                encoder.op(OP_OR);
            }
        } else if (!hasSet) {
            encoder.op(OP_FALSE);
        }
    }

    private void bindVarcharIn(Encoder encoder, Column column, int firstOperand, int valueCount) {
        final ByteList candidate = encoder.candidateBytes();
        final ByteList uniqueBytes = encoder.uniqueBytes();
        boolean nullPresent = false;
        int uniqueCount = 0;
        long[] sortedSpans;

        final int firstFnIndex = operandIndex(inOperands.getQuick(firstOperand));
        final Function firstFn = functions.getQuick(firstFnIndex);
        if (valueCount == 1 && isVarcharArray(firstFn.getType())) {
            final int position = functionPositions.getQuick(firstFnIndex);
            final ArrayView array = firstFn.getArray(null);
            if (array == null || array.isNull()) {
                encoder.op(OP_FALSE);
                return;
            }
            if (array.getDimCount() != 1) {
                throw bindError(position, "DELETE VARCHAR IN requires a 1D VARCHAR[] array");
            }
            final int n = array.getCardinality();
            if (n == 0) {
                encoder.op(OP_FALSE);
                return;
            }
            if (!array.isVanilla() && array.getStride(0) != 1) {
                throw bindError(position, "DELETE VARCHAR IN requires a contiguous 1D VARCHAR[] array");
            }
            if (n > MAX_LITERALS) {
                throw bindError(position, "DELETE IN literal limit exceeded [actual=" + n
                        + ", maximum=" + MAX_LITERALS + ']');
            }
            sortedSpans = encoder.longScratch(n);
            for (int i = 0; i < n; i++) {
                final Utf8Sequence elem = array.getVarchar(i);
                if (elem == null) {
                    nullPresent = true;
                    continue;
                }
                candidate.clear();
                appendValidUtf8Sequence(elem, position, candidate);
                uniqueCount = insertSortedUniqueUtf8(uniqueBytes, sortedSpans, uniqueCount, candidate, position);
            }
        } else {
            sortedSpans = encoder.longScratch(valueCount);
            for (int i = 0; i < valueCount; i++) {
                final int fnIndex = operandIndex(inOperands.getQuick(firstOperand + i));
                final int position = functionPositions.getQuick(fnIndex);
                candidate.clear();
                if (!readValidUtf8(functions.getQuick(fnIndex), position, candidate)) {
                    nullPresent = true;
                    continue;
                }
                uniqueCount = insertSortedUniqueUtf8(uniqueBytes, sortedSpans, uniqueCount, candidate, position);
            }
        }

        if (uniqueCount > 0) {
            encoder.inVarchar(column, uniqueBytes, sortedSpans, uniqueCount);
        }
        finishInWithNull(encoder, column, uniqueCount > 0, nullPresent);
    }

    private void bindCompiledTick(
            SqlExecutionContext executionContext,
            Encoder encoder,
            Column column,
            int functionIndex
    ) {
        final CompiledTickExpression compiled = (CompiledTickExpression) functions.getQuick(functionIndex);
        final int position = functionPositions.getQuick(functionIndex);
        final int timestampType = ColumnType.getTimestampType(column.columnType);
        final LongList intervals = new LongList();
        try {
            compiled.evaluate(intervals, executionContext.getNow(timestampType));
            normalizeIntervalRanges(column.columnType, compiled.getExpression(), position, intervals);
        } catch (TickIntervalRangeException e) {
            throw bindError(position, "DELETE timestamp interval is out of "
                    + ColumnType.nameOf(column.columnType) + " range [value="
                    + compiled.getExpression() + ']');
        } catch (SqlException e) {
            throw bindError(e.getPosition(), e.getFlyweightMessage());
        }
        emitIntervals(encoder, column, intervals);
    }

    private void bindTimestampInterval(
            SqlExecutionContext executionContext,
            Encoder encoder,
            BoundValue value,
            Column column,
            int functionIndex
    ) {
        final Function function = functions.getQuick(functionIndex);
        final int position = functionPositions.getQuick(functionIndex);
        final LongList intervals = new LongList();
        try {
            final CharSequence raw = readText(function, ColumnType.tagOf(function.getType()), position);
            if (raw == null) {
                encoder.columnOp(OP_IS_NULL, column);
                return;
            }
            // VARCHAR decoding may borrow the same thread-local sink the interval parser
            // uses as scratch. Preserve the input before acquiring that scratch buffer.
            final String text = Chars.toString(raw);
            parseIntervalRanges(column.columnType, text, position, executionContext, value.instant, intervals);
        } catch (SqlException e) {
            throw bindError(e.getPosition(), e.getFlyweightMessage());
        }
        emitIntervals(encoder, column, intervals);
    }

    private void bindValue(
            int functionIndex,
            int targetType,
            BoundValue value
    ) {
        final Function function = functions.getQuick(functionIndex);
        final int position = functionPositions.getQuick(functionIndex);
        value.ceilI64 = 0;
        value.f64 = 0;
        value.floating = false;
        value.floorI64 = 0;
        value.i64 = 0;
        value.isNull = false;
        value.literal32 = false;
        value.temporal = false;
        value.text = null;

        final int sourceType = function.getType();
        final int sourceTag = ColumnType.tagOf(sourceType);
        final int targetTag = ColumnType.tagOf(targetType);
        if (targetTag == ColumnType.BOOLEAN) {
            if (sourceTag == ColumnType.NULL) {
                value.isNull = true;
                value.literal32 = true;
                return;
            }
            if (sourceTag == ColumnType.BOOLEAN) {
                value.i64 = function.getBool(null) ? 1 : 0;
                value.f64 = value.i64;
                value.literal32 = true;
                return;
            }
            // QuestDB EqBooleanCharFunctionFactory reads 't'/'T' as true and every other char
            // (including '\0' / cast(NULL as CHAR) and '1') as false.
            if (sourceTag == ColumnType.CHAR) {
                value.i64 = (function.getChar(null) | 32) == 't' ? 1 : 0;
                value.f64 = value.i64;
                value.literal32 = true;
                return;
            }
            throw bindError(position, "cannot cast DELETE constant to BOOLEAN");
        }
        if (sourceTag == ColumnType.BOOLEAN) {
            throw bindError(position, "cannot cast DELETE constant to " + ColumnType.nameOf(targetType));
        }
        if (ColumnType.isNull(sourceType)) {
            value.isNull = true;
            value.literal32 = targetTag == ColumnType.FLOAT || isNarrowIntegral(targetTag);
            return;
        }
        final boolean textual = isTextual(function);
        if (targetTag == ColumnType.SYMBOL) {
            if (!textual) {
                throw bindError(position, "DELETE SYMBOL constant must be textual");
            }
            if (function.isNullConstant()) {
                value.isNull = true;
                value.literal32 = true;
                return;
            }
            value.text = readText(function, sourceTag, position);
            value.isNull = value.text == null;
            value.literal32 = true;
            return;
        }
        if (!isSupportedNumericOrTemporalSource(sourceTag)) {
            throw bindError(position, "unsupported DELETE constant type " + ColumnType.nameOf(sourceType));
        }
        if (function.isNullConstant()) {
            value.isNull = true;
            value.literal32 = targetTag == ColumnType.FLOAT || isNarrowIntegral(targetTag);
            return;
        }
        final CharSequence text = textual ? readText(function, sourceTag, position) : null;
        if (textual && text == null) {
            value.isNull = true;
            value.literal32 = targetTag == ColumnType.FLOAT || isNarrowIntegral(targetTag);
            return;
        }
        if (targetTag == ColumnType.FLOAT || targetTag == ColumnType.DOUBLE
                || sourceTag == ColumnType.FLOAT || sourceTag == ColumnType.DOUBLE) {
            value.f64 = readDouble(function, sourceTag, text, position);
            value.i64 = (long) value.f64;
            value.floating = true;
            value.isNull = Numbers.isNull(value.f64);
            // QuestDB widens FLOAT to DOUBLE for comparison. Persisting the original f32 bits
            // and widening them while compiling the wire program is therefore lossless.
            value.literal32 = sourceTag == ColumnType.FLOAT;
            return;
        }
        if ((targetTag == ColumnType.TIMESTAMP || targetTag == ColumnType.DATE)
                && (sourceTag == ColumnType.TIMESTAMP || sourceTag == ColumnType.DATE || textual)) {
            bindTemporal(function, sourceType, sourceTag, targetType, text, position, value);
            return;
        }
        value.i64 = readLong(function, sourceTag, text, targetType, position);
        value.f64 = value.i64;
        value.isNull = isNullLong(textual ? targetTag : sourceTag, value.i64);
        value.literal32 = textual
                ? isNarrowIntegral(targetTag) && value.i64 == (long) (int) value.i64
                : isNarrowIntegral(sourceTag);
    }

    private static void bindTemporal(
            Function function,
            int sourceType,
            int sourceTag,
            int targetType,
            @Nullable CharSequence text,
            int position,
            BoundValue value
    ) {
        final TimestampDriver driver = ComparedInstant.getDriver(targetType);
        try {
            if (sourceTag == ColumnType.TIMESTAMP) {
                value.instant.of(function.getTimestamp(null), sourceType);
            } else if (sourceTag == ColumnType.DATE) {
                value.instant.of(function.getDate(null), ColumnType.DATE);
            } else {
                value.instant.ofText(driver, text);
            }
            if (value.instant.getValue() == Numbers.LONG_NULL) {
                value.isNull = true;
                return;
            }
            value.floorI64 = value.instant.getFloor(driver);
            value.ceilI64 = value.instant.getCeil(driver);
            value.i64 = value.floorI64;
            value.f64 = value.i64;
            value.temporal = true;
            value.literal32 = false;
        } catch (NumericException | ImplicitCastException e) {
            throw bindError(position, "cannot cast DELETE constant to " + ColumnType.nameOf(targetType));
        }
    }

    private static boolean isTextual(Function function) {
        return switch (ColumnType.tagOf(function.getType())) {
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR, ColumnType.CHAR -> true;
            default -> false;
        };
    }

    private static long readLong(
            Function function,
            int sourceTag,
            @Nullable CharSequence text,
            int targetType,
            int position
    ) {
        try {
            if (sourceTag == ColumnType.STRING || sourceTag == ColumnType.SYMBOL
                    || sourceTag == ColumnType.VARCHAR || sourceTag == ColumnType.CHAR) {
                return switch (ColumnType.tagOf(targetType)) {
                    case ColumnType.BYTE -> SqlUtil.parseStrAsByte(text);
                    case ColumnType.SHORT -> SqlUtil.parseStrAsShort(text);
                    case ColumnType.INT -> Numbers.parseInt(text);
                    case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> Numbers.parseLong(text);
                    default -> throw bindError(position, "cannot cast DELETE constant to " + ColumnType.nameOf(targetType));
                };
            }
            return readIntegral(function, sourceTag, position);
        } catch (NumericException e) {
            throw bindError(position, "cannot cast DELETE constant to " + ColumnType.nameOf(targetType));
        }
    }

    private static CairoException bindError(int position, CharSequence message) {
        return CairoException.nonCritical().position(position).put(message);
    }

    /**
     * Returns the error for a BETWEEN bound that SELECT refuses or reads as a different value, or null.
     * SELECT reads DATE bounds as TIMESTAMP, rejects floating bounds on integral/temporal columns,
     * and rejects text or temporal bounds on INT/LONG columns.
     */
    private static @Nullable String betweenRefusal(int columnType, Function bound) {
        final int columnTag = ColumnType.tagOf(columnType);
        final int boundType = bound.getType();
        final int boundTag = ColumnType.tagOf(boundType);
        final boolean isTemporalBound = boundTag == ColumnType.DATE || boundTag == ColumnType.TIMESTAMP;
        final String supported = switch (columnTag) {
            case ColumnType.DATE -> isTemporalBound || isTextual(bound) || !isSupportedNumericOrTemporalSource(boundTag)
                    ? null : "a DATE, a TIMESTAMP or a quoted date";
            case ColumnType.BYTE, ColumnType.SHORT -> isFloating(boundType) ? "an unquoted integer" : null;
            case ColumnType.INT, ColumnType.LONG -> isTemporalBound || isTextual(bound) || isFloating(boundType)
                    ? "an unquoted integer" : null;
            case ColumnType.TIMESTAMP -> isFloating(boundType) ? "a TIMESTAMP or a quoted timestamp" : null;
            default -> null;
        };
        return supported == null ? null : "DELETE does not support BETWEEN on a column of type "
                + ColumnType.nameOf(columnType) + " with a bound of type " + ColumnType.nameOf(boundType)
                + ", use " + supported;
    }

    /**
     * Returns the error for an IN element that SELECT refuses (floating bounds on integral/temporal
     * columns, or non-textual values on VARCHAR columns), or null.
     */
    private static @Nullable String inRefusal(int columnType, Function value, boolean allowVarcharArray) {
        final int valueType = value.getType();
        final int columnTag = ColumnType.tagOf(columnType);
        if (columnTag == ColumnType.VARCHAR) {
            if (ColumnType.isNull(valueType)
                    || ColumnType.isUndefined(valueType)
                    || isTextual(value)
                    || (allowVarcharArray && isVarcharArray(valueType))) {
                return null;
            }
            return "DELETE VARCHAR predicate requires a text value [type=" + ColumnType.nameOf(valueType) + ']';
        }
        if (!isFloating(valueType)) {
            return null;
        }
        final String supported = switch (columnTag) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> "an unquoted integer";
            case ColumnType.DATE -> "a DATE, a TIMESTAMP or a quoted date";
            case ColumnType.TIMESTAMP -> "a TIMESTAMP or a quoted timestamp";
            default -> null;
        };
        return supported == null ? null : "DELETE does not support IN on a column of type "
                + ColumnType.nameOf(columnType) + " with a value of type " + ColumnType.nameOf(valueType)
                + ", use " + supported;
    }

    private Column boundColumn(long operand) {
        return operandKind(operand) == PLAN_OPERAND_COLUMN ? columns.getQuick(operandIndex(operand)) : null;
    }

    private static long columnOperand(int column) {
        return ((long) PLAN_OPERAND_COLUMN << 32) | (column & 0xffffffffL);
    }

    private static long functionOperand(int function) {
        return ((long) PLAN_OPERAND_FUNCTION << 32) | (function & 0xffffffffL);
    }

    /** The type SELECT gives an untyped bind variable in IN, unless the column type reads the same values. */
    private static int inBindType(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            // Text keeps NULL apart from 0, and spells a year or an instant finer than the column.
            // Multi-value VARCHAR IN (?, ?) also binds untyped parameters as STRING in SELECT.
            case ColumnType.BYTE, ColumnType.DATE, ColumnType.SHORT, ColumnType.TIMESTAMP,
                    ColumnType.VARCHAR -> ColumnType.STRING;
            // SELECT evaluates INT IN with InLongFunctionFactory (in(LV)), parsing bounds as LONG.
            case ColumnType.INT -> ColumnType.LONG;
            default -> columnType;
        };
    }

    private static @Nullable ColumnCompareDomain classifyColumnPair(int leftType, int rightType, byte comparison) {
        final int leftTag = ColumnType.tagOf(leftType);
        final int rightTag = ColumnType.tagOf(rightType);
        if (leftTag == ColumnType.BOOLEAN && rightTag == ColumnType.BOOLEAN) {
            return comparison <= CMP_NE ? ColumnCompareDomain.I64 : null;
        }
        if (isIntegerTag(leftTag) && isIntegerTag(rightTag)) {
            return ColumnCompareDomain.I64;
        }
        if ((isIntegerTag(leftTag) || isFloating(leftType))
                && (isIntegerTag(rightTag) || isFloating(rightType))) {
            return ColumnCompareDomain.F64;
        }
        if ((leftTag == ColumnType.DATE || leftTag == ColumnType.TIMESTAMP) && leftType == rightType) {
            return ColumnCompareDomain.I64;
        }
        if (leftTag == ColumnType.VARCHAR && rightTag == ColumnType.VARCHAR) {
            return ColumnCompareDomain.VARCHAR;
        }
        return null;
    }

    private static boolean isVarcharArray(int type) {
        return ColumnType.isArray(type)
                && ColumnType.decodeArrayElementType(type) == ColumnType.VARCHAR
                && ColumnType.decodeKnownArrayDimensionality(type) <= 1;
    }

    private enum ColumnCompareDomain {
        I64,
        F64,
        VARCHAR
    }

    private static boolean isByteOrShort(int tag) {
        return tag == ColumnType.BYTE || tag == ColumnType.SHORT;
    }

    private static boolean isFloating(int type) {
        final int tag = ColumnType.tagOf(type);
        return tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE;
    }

    private static boolean isIntegerTag(int tag) {
        return switch (tag) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    private static boolean isNarrowIntegral(int tag) {
        return switch (tag) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT,
                    ColumnType.SYMBOL -> true;
            default -> false;
        };
    }

    /** Whether SELECT compares the column with 0 when the value is NULL. */
    private static boolean isNullReadAsZero(int columnTag, Function value) {
        final boolean isChar = value.getType() == ColumnType.CHAR;
        return switch (columnTag) {
            case ColumnType.BYTE, ColumnType.SHORT -> isTextual(value) && !value.isConstant();
            case ColumnType.INT -> isChar && !value.isConstant();
            case ColumnType.DATE, ColumnType.LONG, ColumnType.TIMESTAMP -> isChar;
            default -> false;
        };
    }

    /** The type SELECT gives an untyped bind variable in an ordered comparison: BYTE and SHORT would read NULL as 0. */
    private static int orderedBindType(int columnType) {
        return isByteOrShort(ColumnType.tagOf(columnType)) ? ColumnType.DOUBLE : columnType;
    }

    private static int operandIndex(long operand) {
        return (int) operand;
    }

    private static int operandKind(long operand) {
        return (int) (operand >>> 32);
    }

    /**
     * Returns the error for a constant that SELECT refuses or reads as a different value, or null. SELECT compares an
     * integral column with a SYMBOL by formatted decimal text (equality) or as a TIMESTAMP (ordered), compares a
     * SHORT column by character code with a CHAR in an ordered comparison and with a STRING known only at execution in
     * an equality, and rejects floating ordered comparisons on designated timestamp columns.
     */
    private static @Nullable String compareRefusal(Column column, byte comparison, Function value) {
        final int columnTag = ColumnType.tagOf(column.columnType);
        final int valueType = value.getType();
        final int valueTag = ColumnType.tagOf(valueType);
        if (columnTag == ColumnType.VARCHAR) {
            if (ColumnType.isNull(valueType) || ColumnType.isUndefined(valueType) || isTextual(value)) {
                return null;
            }
            return "DELETE VARCHAR predicate requires a text value [type=" + ColumnType.nameOf(valueType) + ']';
        }
        if (column.designatedTimestamp && comparison > CMP_NE && isFloating(valueType)) {
            return "DELETE does not support ordered comparison on designated timestamp column of type "
                    + ColumnType.nameOf(column.columnType) + " with a value of type " + ColumnType.nameOf(valueType)
                    + ", use a TIMESTAMP or a quoted timestamp";
        }
        final boolean isRefused = switch (columnTag) {
            case ColumnType.BYTE, ColumnType.INT, ColumnType.LONG -> valueTag == ColumnType.SYMBOL;
            case ColumnType.SHORT -> valueTag == ColumnType.SYMBOL
                    || (comparison > CMP_NE
                    ? valueTag == ColumnType.CHAR
                    : valueTag == ColumnType.STRING && !value.isConstant());
            default -> false;
        };
        return isRefused
                ? "DELETE does not support comparing a column of type " + ColumnType.nameOf(columnTag)
                + " with a value of type " + ColumnType.nameOf(valueTag) + ", use an unquoted integer"
                : null;
    }

    private static byte comparison(CharSequence token) {
        if (Chars.equals(token, '=')) {
            return CMP_EQ;
        }
        if (Chars.equals(token, "!=") || Chars.equals(token, "<>")) {
            return CMP_NE;
        }
        if (Chars.equals(token, '<')) {
            return CMP_LT;
        }
        if (Chars.equals(token, "<=")) {
            return CMP_LE;
        }
        if (Chars.equals(token, '>')) {
            return CMP_GT;
        }
        if (Chars.equals(token, ">=")) {
            return CMP_GE;
        }
        return -1;
    }

    private static int deduplicate(double[] values, int length) {
        int count = length == 0 ? 0 : 1;
        for (int i = 1; i < length; i++) {
            if (Double.compare(values[i], values[count - 1]) != 0) {
                values[count++] = values[i];
            }
        }
        return count;
    }

    private static int deduplicate(int[] values, int length) {
        int count = length == 0 ? 0 : 1;
        for (int i = 1; i < length; i++) {
            if (values[i] != values[count - 1]) {
                values[count++] = values[i];
            }
        }
        return count;
    }

    private static int deduplicate(long[] values, int length) {
        int count = length == 0 ? 0 : 1;
        for (int i = 1; i < length; i++) {
            if (values[i] != values[count - 1]) {
                values[count++] = values[i];
            }
        }
        return count;
    }

    private static boolean isNullLong(int tag, long value) {
        return switch (tag) {
            case ColumnType.INT -> value == Numbers.INT_NULL;
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> value == Numbers.LONG_NULL;
            default -> false;
        };
    }

    private static boolean isSupported(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT,
                    ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT,
                    ColumnType.DOUBLE, ColumnType.SYMBOL, ColumnType.VARCHAR -> true;
            default -> false;
        };
    }

    private static void appendValidUtf16AsUtf8(CharSequence text, int position, ByteList out) {
        final int n = text.length();
        for (int i = 0; i < n; i++) {
            final char c = text.charAt(i);
            if (c < 0x80) {
                out.add((byte) c);
            } else if (c < 0x800) {
                out.add((byte) (0xc0 | (c >>> 6)));
                out.add((byte) (0x80 | (c & 0x3f)));
            } else if (Character.isHighSurrogate(c)) {
                if (i + 1 >= n || !Character.isLowSurrogate(text.charAt(i + 1))) {
                    throw bindError(position, "DELETE VARCHAR predicate literal contains an unpaired UTF-16 surrogate");
                }
                final int cp = Character.toCodePoint(c, text.charAt(++i));
                out.add((byte) (0xf0 | (cp >>> 18)));
                out.add((byte) (0x80 | ((cp >>> 12) & 0x3f)));
                out.add((byte) (0x80 | ((cp >>> 6) & 0x3f)));
                out.add((byte) (0x80 | (cp & 0x3f)));
            } else if (Character.isLowSurrogate(c)) {
                throw bindError(position, "DELETE VARCHAR predicate literal contains an unpaired UTF-16 surrogate");
            } else {
                out.add((byte) (0xe0 | (c >>> 12)));
                out.add((byte) (0x80 | ((c >>> 6) & 0x3f)));
                out.add((byte) (0x80 | (c & 0x3f)));
            }
            checkUtf8Budget(out.size(), position);
        }
    }

    private static void appendValidUtf8Sequence(Utf8Sequence seq, int position, ByteList out) {
        final int len = seq.size();
        if (len < 0) {
            throw bindError(position, "DELETE VARCHAR predicate literal is not valid UTF-8");
        }
        checkUtf8Budget((long) out.size() + len, position);
        boolean hasNonAscii = false;
        for (int i = 0; i < len; i++) {
            final byte b = seq.byteAt(i);
            hasNonAscii |= b < 0;
            out.add(b);
        }
        if (hasNonAscii && (seq.isAscii() || Utf8s.validateUtf8(seq) < 0)) {
            throw bindError(position, "DELETE VARCHAR predicate literal is not valid UTF-8");
        }
    }

    private static void checkUtf8Budget(long totalBytes, int position) {
        if (totalBytes > MAX_ENCODED_BYTES) {
            throw bindError(position, "DELETE predicate exceeds the 16 KiB encoded limit [actual="
                    + totalBytes + ", maximum=" + MAX_ENCODED_BYTES + ']');
        }
    }

    private static int compareUnsignedBytes(
            ByteList left,
            int leftOffset,
            int leftLen,
            ByteList right,
            int rightOffset,
            int rightLen
    ) {
        final int min = Math.min(leftLen, rightLen);
        for (int i = 0; i < min; i++) {
            final int cmp = (left.getQuick(leftOffset + i) & 0xff) - (right.getQuick(rightOffset + i) & 0xff);
            if (cmp != 0) {
                return cmp;
            }
        }
        return Integer.compare(leftLen, rightLen);
    }

    private static int insertSortedUniqueUtf8(
            ByteList uniqueBytes,
            long[] sortedSpans,
            int uniqueCount,
            ByteList candidate,
            int position
    ) {
        final int candidateLen = candidate.size();
        int lo = 0;
        int hi = uniqueCount - 1;
        while (lo <= hi) {
            final int mid = (lo + hi) >>> 1;
            final long span = sortedSpans[mid];
            final int cmp = compareUnsignedBytes(
                    uniqueBytes,
                    (int) span,
                    (int) (span >>> 32),
                    candidate,
                    0,
                    candidateLen
            );
            if (cmp == 0) {
                return uniqueCount;
            }
            if (cmp < 0) {
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        checkUtf8Budget((long) uniqueBytes.size() + candidateLen, position);
        final int offset = uniqueBytes.size();
        uniqueBytes.addAll(candidate);
        if (lo < uniqueCount) {
            System.arraycopy(sortedSpans, lo, sortedSpans, lo + 1, uniqueCount - lo);
        }
        sortedSpans[lo] = ((long) candidateLen << 32) | (offset & 0xffffffffL);
        return uniqueCount + 1;
    }

    /**
     * Reads a text constant into {@code out} as strict valid UTF-8. Returns {@code false} for SQL NULL
     * (including {@code CHAR '\0'}), and throws a bind error for unpaired UTF-16 surrogates, invalid
     * UTF-8 bytes, non-textual types, or literals exceeding the 16 KiB wire cap.
     */
    private static boolean readValidUtf8(Function function, int position, ByteList out) {
        final int sourceType = function.getType();
        if (ColumnType.isNull(sourceType) || function.isNullConstant()) {
            return false;
        }
        final int tag = ColumnType.tagOf(sourceType);
        switch (tag) {
            case ColumnType.VARCHAR -> {
                final Utf8Sequence utf8 = function.getVarcharA(null);
                if (utf8 == null) {
                    return false;
                }
                appendValidUtf8Sequence(utf8, position, out);
                return true;
            }
            case ColumnType.STRING, ColumnType.SYMBOL -> {
                final CharSequence text = tag == ColumnType.STRING ? function.getStrA(null) : function.getSymbol(null);
                if (text == null) {
                    return false;
                }
                appendValidUtf16AsUtf8(text, position, out);
                return true;
            }
            case ColumnType.CHAR -> {
                final char c = function.getChar(null);
                if (c == 0) {
                    return false;
                }
                appendValidUtf16AsUtf8(SingleCharCharSequence.get(c), position, out);
                return true;
            }
            default -> throw bindError(position, "DELETE VARCHAR predicate requires a text value [type="
                    + ColumnType.nameOf(sourceType) + ']');
        }
    }

    private static boolean isSupportedNumericOrTemporalSource(int tag) {
        return switch (tag) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG,
                    ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE,
                    ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR, ColumnType.CHAR -> true;
            default -> false;
        };
    }

    private static double readDouble(Function function, int tag, @Nullable CharSequence text, int position) {
        return switch (tag) {
            case ColumnType.BYTE -> function.getByte(null);
            case ColumnType.SHORT -> function.getShort(null);
            case ColumnType.INT -> {
                final int v = function.getInt(null);
                yield v == Numbers.INT_NULL ? Double.NaN : v;
            }
            case ColumnType.LONG -> {
                final long v = function.getLong(null);
                yield v == Numbers.LONG_NULL ? Double.NaN : v;
            }
            case ColumnType.DATE -> {
                final long v = function.getDate(null);
                yield v == Numbers.LONG_NULL ? Double.NaN : v;
            }
            case ColumnType.TIMESTAMP -> {
                final long v = function.getTimestamp(null);
                yield v == Numbers.LONG_NULL ? Double.NaN : v;
            }
            case ColumnType.FLOAT -> function.getFloat(null);
            case ColumnType.DOUBLE -> function.getDouble(null);
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR, ColumnType.CHAR -> {
                if (text == null) {
                    yield Double.NaN;
                }
                try {
                    yield Numbers.parseDouble(text);
                } catch (NumericException e) {
                    throw bindError(position, "cannot cast DELETE constant to DOUBLE");
                }
            }
            default -> throw bindError(position, "unsupported DELETE constant type " + ColumnType.nameOf(tag));
        };
    }

    private static long readIntegral(Function function, int tag, int position) {
        return switch (tag) {
            case ColumnType.BYTE -> function.getByte(null);
            case ColumnType.SHORT -> function.getShort(null);
            case ColumnType.INT -> function.getInt(null);
            case ColumnType.LONG -> function.getLong(null);
            case ColumnType.DATE -> function.getDate(null);
            case ColumnType.TIMESTAMP -> function.getTimestamp(null);
            default -> throw bindError(position, "unsupported DELETE constant type " + ColumnType.nameOf(tag));
        };
    }

    private static CharSequence singleArrayElement(Function function, int position) {
        final ArrayView array = function.getArray(null);
        final Utf8Sequence element = array != null
                && !array.isNull()
                && array.getDimCount() == 1
                && array.getCardinality() == 1
                ? array.getVarchar(0)
                : null;
        if (element == null) {
            throw bindError(position, "DELETE does not support NULL or a list as the only value of IN on a column of type SYMBOL,"
                    + " use IS NULL or a bind variable for each value");
        }
        return Utf8s.utf8ToUtf16OrThrow(element, Misc.getThreadLocalSink());
    }

    private static CharSequence readText(Function function, int tag, int position) {
        return switch (tag) {
            case ColumnType.STRING -> function.getStrA(null);
            case ColumnType.SYMBOL -> function.getSymbol(null);
            case ColumnType.CHAR -> {
                final char c = function.getChar(null);
                yield c == 0 ? null : SingleCharCharSequence.get(c);
            }
            case ColumnType.VARCHAR -> {
                final Utf8Sequence utf8 = function.getVarcharA(null);
                yield utf8 == null ? null : Utf8s.utf8ToUtf16OrThrow(utf8, Misc.getThreadLocalSink());
            }
            default -> throw bindError(position, "DELETE SYMBOL constant must be textual");
        };
    }

    private static int symbolKey(@Nullable TableWriter writer, Column column, CharSequence value) {
        if (writer == null) {
            return SymbolTable.VALUE_NOT_FOUND;
        }
        final int writerIndex = column.writerIndex;
        if (writerIndex < 0
                || writerIndex >= writer.getMetadata().getColumnCount()
                || writer.getMetadata().getColumnMetadata(writerIndex).getOriginalWriterIndex() != column.columnId) {
            throw CairoException.critical(0)
                    .put("invalid DELETE symbol column writer index [table=").put(writer.getTableToken())
                    .put(", writerIndex=").put(writerIndex)
                    .put(", columnId=").put(column.columnId).put(']');
        }
        final MapWriter mapWriter = writer.getSymbolMapWriter(writerIndex);
        if (!(mapWriter instanceof SymbolMapWriter symbolMapWriter)) {
            throw CairoException.critical(0)
                    .put("DELETE symbol column has no symbol map writer [table=").put(writer.getTableToken())
                    .put(", writerIndex=").put(writerIndex).put(']');
        }
        return symbolMapWriter.keyOf(value);
    }

    private static byte reverse(byte comparison) {
        return switch (comparison) {
            case CMP_LT -> CMP_GT;
            case CMP_LE -> CMP_GE;
            case CMP_GT -> CMP_LT;
            case CMP_GE -> CMP_LE;
            default -> comparison;
        };
    }

    private static byte negateEquality(byte comparison) {
        return switch (comparison) {
            case CMP_EQ -> CMP_NE;
            case CMP_NE -> CMP_EQ;
            default -> throw new IllegalArgumentException("invalid DELETE equality comparison " + comparison);
        };
    }
}
