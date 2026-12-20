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
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.griffin.engine.functions.window.LttbFunctionFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;

public final class SubsampleValidator {
    private SubsampleValidator() {
    }

    /**
     * Whether the compdev names a column or a bind variable no execution defines, outside its sub-queries: such a
     * reference keeps the sdt shape error even when binding meets another error first.
     */
    public static boolean hasUnresolvableSdtCompdevReference(ExpressionNode compdev, SqlExecutionContext sqlExecutionContext) {
        if (compdev == null || compdev.type == ExpressionNode.QUERY) {
            return false;
        }
        if (compdev.paramCount == 0) {
            return compdev.type == ExpressionNode.LITERAL
                    || compdev.type == ExpressionNode.BIND_VARIABLE && isUndefinedBindVariable(compdev.token, sqlExecutionContext.getBindVariableService());
        }
        if (compdev.paramCount < 3) {
            return hasUnresolvableSdtCompdevReference(compdev.lhs, sqlExecutionContext)
                    || hasUnresolvableSdtCompdevReference(compdev.rhs, sqlExecutionContext);
        }
        for (int i = 0; i < compdev.paramCount; i++) {
            if (hasUnresolvableSdtCompdevReference(compdev.args.getQuick(i), sqlExecutionContext)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Validates a constant seed; a NULL seed selects random cadence.
     */
    public static void validateCadenceSeedOrThrow(ConstantExpression seed, int position) throws SqlException {
        if (ColumnType.isNull(seed.getDataType())) {
            return;
        }
        if (!isIntegerTag(ColumnType.tagOf(seed.getDataType()))) {
            throw SqlException.$(position, "integer or NULL expected for seed");
        }
    }

    private static boolean isIntegerTag(int tag) {
        return tag == ColumnType.INT || tag == ColumnType.LONG || tag == ColumnType.SHORT || tag == ColumnType.BYTE;
    }

    private static boolean isUndefinedBindVariable(CharSequence token, BindVariableService bindVariableService) {
        if (token.charAt(0) == ':') {
            return bindVariableService != null && bindVariableService.getFunction(token) == null;
        }
        try {
            return Numbers.parseInt(token, 1, token.length()) < 1;
        } catch (NumericException e) {
            return true;
        }
    }

    private static void validateStride(ConstantExpression target, int targetTag, int position) throws SqlException {
        final long value;
        if (targetTag == ColumnType.LONG) {
            value = target.getLong();
            if (value == Numbers.LONG_NULL) {
                throw SqlException.$(position, "stride must be set");
            }
        } else {
            final int intValue = target.getInt();
            if (intValue == Numbers.INT_NULL) {
                throw SqlException.$(position, "stride must be set");
            }
            value = intValue;
        }
        if (value < 1) {
            throw SqlException.$(position, "stride must be at least 1");
        }
        if (value > Integer.MAX_VALUE) {
            throw SqlException.$(position, "stride exceeds maximum of ").put(Integer.MAX_VALUE);
        }
    }

    private static void validateTargetPoints(ConstantExpression target, int targetTag, int position) throws SqlException {
        final long value;
        if (targetTag == ColumnType.LONG) {
            value = target.getLong();
            if (value == Numbers.LONG_NULL) {
                throw SqlException.$(position, "target point count must be set");
            }
        } else {
            final int intValue = target.getInt();
            if (intValue == Numbers.INT_NULL) {
                throw SqlException.$(position, "target point count must be set");
            }
            value = intValue;
        }
        if (value < 2) {
            throw SqlException.$(position, "target points must be at least 2");
        }
        if (value > Integer.MAX_VALUE) {
            throw SqlException.$(position, "target points exceeds maximum of ").put(Integer.MAX_VALUE);
        }
    }

    public static void validateLttbGapOrThrow(ExpressionNode gapNode) throws SqlException {
        final CharSequence gapStr = gapNode.token;
        if (gapNode.type != ExpressionNode.CONSTANT || !Chars.isQuoted(gapStr)) {
            throw SqlException.$(gapNode.position, "gap threshold must be a string constant such as '1h'");
        }
        LttbFunctionFactory.parseGapThresholdMicros(Chars.toString(gapStr, 1, gapStr.length() - 1), gapNode.position);
    }

    public static void validateNumericType(int valueType, int position) throws SqlException {
        final int valueTag = ColumnType.tagOf(valueType);
        if (valueTag != ColumnType.DOUBLE && valueTag != ColumnType.FLOAT
                && valueTag != ColumnType.INT && valueTag != ColumnType.LONG
                && valueTag != ColumnType.SHORT && valueTag != ColumnType.BYTE) {
            throw SqlException.$(position, "numeric column expected, got: ").put(ColumnType.nameOf(valueType));
        }
    }

    /**
     * Validates a constant stride or target point count; the window function validates a bind variable at each
     * execution.
     */
    public static void validatePositionTargetOrThrow(ConstantExpression target, int position, boolean isCadence) throws SqlException {
        if (ColumnType.isNull(target.getDataType())) {
            throw SqlException.$(position, isCadence ? "stride must be set" : "target point count must be set");
        }
        final int tag = ColumnType.tagOf(target.getDataType());
        if (!isIntegerTag(tag)) {
            throw SqlException.$(position, isCadence ? "integer expected for stride" : "integer expected for target point count");
        }
        if (isCadence) {
            validateStride(target, tag, position);
        } else {
            validateTargetPoints(target, tag, position);
        }
    }

    public static void validateSdtCompdev(ConstantExpression compdev, int position) throws SqlException {
        final int tag = ColumnType.tagOf(compdev.getDataType());
        if (tag == ColumnType.DOUBLE || tag == ColumnType.FLOAT || isIntegerTag(tag)) {
            final double value = compdev.getDouble();
            if (value >= 0 && Numbers.isFinite(value)) {
                return;
            }
        }
        throw SqlException.$(position, "SUBSAMPLE sdt requires a constant, non-negative finite compdev");
    }
}
