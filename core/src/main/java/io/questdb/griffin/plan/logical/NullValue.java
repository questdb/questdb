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

import io.questdb.cairo.ColumnType;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;

/**
 * What the optimiser knows of the value of an expression on a row whose every column the expression reads is NULL, as
 * the row a join NULL-extends: a column reads the NULL of its type, see {@link #ofNullColumn}, a constant reads its value, and a call reads the value its factory declares over the values of its
 * arguments, see {@link io.questdb.griffin.FunctionFactory#getNullArgumentValue}. A predicate whose value is
 * {@link #FALSE} drops that row.
 */
public final class NullValue {
    /**
     * The value is false.
     */
    public static final int FALSE = 3;
    /**
     * A value that is not NULL, of a type that has a NULL.
     */
    public static final int NOT_NULL = 2;
    /**
     * The value is the NULL of its type.
     */
    public static final int NULL = 1;
    /**
     * The value is true.
     */
    public static final int TRUE = 4;
    /**
     * The value depends on more than whether the arguments are NULL.
     */
    public static final int UNKNOWN = 0;

    private NullValue() {
    }

    /**
     * The value of a comparison for equality of its two arguments, under which NULL equals NULL and no other value:
     * true when both are NULL or both are the same boolean, false when exactly one is NULL or they are different
     * booleans.
     */
    public static int equality(IntList argValues) {
        final int left = argValues.getQuick(0);
        final int right = argValues.getQuick(1);
        if (left == UNKNOWN || right == UNKNOWN) {
            return UNKNOWN;
        }
        if (left == NULL || right == NULL) {
            return left == right ? TRUE : FALSE;
        }
        if (isBoolean(left) && isBoolean(right)) {
            return left == right ? TRUE : FALSE;
        }
        return UNKNOWN;
    }

    /**
     * The value of an argument of {@code argumentType} as a parameter of {@code parameterType} reads it. A BYTE or
     * SHORT parameter, of a type without a NULL, reads NULL as zero, while a function may treat a NULL it reads as
     * BOOLEAN apart from false, and a NULL read as CHAR is the character zero, see {@link #of}, so their values are
     * unknown. A value that is not NULL stays so only through a conversion that keeps every value, such as an INT read
     * as a LONG or a STRING read as a VARCHAR; text parsed as another type, for one, may read as NULL.
     */
    public static int asParameter(int value, int argumentType, int parameterType) {
        final short argumentTag = ColumnType.tagOf(argumentType);
        final short parameterTag = ColumnType.tagOf(parameterType);
        if (value == NULL) {
            return switch (parameterTag) {
                case ColumnType.BYTE, ColumnType.SHORT -> NOT_NULL;
                case ColumnType.BOOLEAN, ColumnType.CHAR -> UNKNOWN;
                default -> NULL;
            };
        }
        return value == UNKNOWN || argumentTag == parameterTag || isValueKept(argumentTag, parameterTag) ? value : UNKNOWN;
    }

    /**
     * Whether any of the values is NULL.
     */
    public static boolean isAnyNull(IntList argValues) {
        return argValues.contains(NULL);
    }

    /**
     * The value of the membership of the first argument in the list of the others, under which NULL equals NULL and no
     * other value: true when the first argument and an element are NULL, false when the first argument is NULL and no
     * element is.
     */
    public static int membership(IntList argValues) {
        if (argValues.getQuick(0) != NULL) {
            return UNKNOWN;
        }
        int value = FALSE;
        for (int i = 1, n = argValues.size(); i < n; i++) {
            final int element = argValues.getQuick(i);
            if (element == NULL) {
                return TRUE;
            }
            if (element == UNKNOWN) {
                value = UNKNOWN;
            }
        }
        return value;
    }

    /**
     * The value of the negation of a boolean of the value.
     */
    public static int not(int value) {
        return switch (value) {
            case TRUE -> FALSE;
            case FALSE -> TRUE;
            default -> UNKNOWN;
        };
    }

    /**
     * The value of a constant: true or false for a BOOLEAN, NULL for the NULL of its type, see
     * {@link ConstantExpression#isNull()}. An infinity of DOUBLE or FLOAT reads as NULL to some functions and as a
     * number to others, and the character zero, which a CHAR holds in place of NULL, reads as NULL to some functions
     * and as a character to others, so their values are unknown.
     */
    public static int of(ConstantExpression constant) {
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.BOOLEAN -> constant.getBooleanValue() ? TRUE : FALSE;
            case ColumnType.CHAR -> constant.getCharValue() == 0 ? UNKNOWN : NOT_NULL;
            case ColumnType.DOUBLE -> ofDouble(constant.getDoubleValue());
            case ColumnType.FLOAT -> ofDouble(constant.getFloatValue());
            default -> constant.isNull() ? NULL : NOT_NULL;
        };
    }

    /**
     * The value of a column of the type on a row that holds NULL in it, as a NULL-extended row reads it: false for a
     * BOOLEAN and zero for BYTE and SHORT, which have no NULL, the character zero for a CHAR, whose value is unknown,
     * see {@link #of}, and the NULL of every other type.
     */
    public static int ofNullColumn(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN -> FALSE;
            case ColumnType.BYTE, ColumnType.SHORT -> NOT_NULL;
            case ColumnType.CHAR -> UNKNOWN;
            default -> NULL;
        };
    }

    /**
     * The value of the negation of a comparison for order of its two arguments, such as {@code >=} for {@code <}, under
     * which NULL equals NULL and no other value: true when both are NULL, false when exactly one is.
     */
    public static int negatedOrdering(IntList argValues) {
        final int left = argValues.getQuick(0);
        final int right = argValues.getQuick(1);
        if (left == NULL && right == NULL) {
            return TRUE;
        }
        return left == NULL && right != UNKNOWN || right == NULL && left != UNKNOWN ? FALSE : UNKNOWN;
    }

    /**
     * The value of a comparison for order of its two arguments, which no NULL satisfies: false when either is NULL.
     */
    public static int ordering(IntList argValues) {
        return isAnyNull(argValues) ? FALSE : UNKNOWN;
    }

    private static boolean isValueKept(short from, short to) {
        return switch (from) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> switch (to) {
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> integerRank(from) <= integerRank(to);
                case ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.DATE, ColumnType.TIMESTAMP -> true;
                default -> false;
            };
            case ColumnType.FLOAT -> to == ColumnType.DOUBLE;
            case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.CHAR ->
                    to == ColumnType.STRING || to == ColumnType.VARCHAR || to == ColumnType.SYMBOL;
            default -> false;
        };
    }

    private static int integerRank(short tag) {
        return switch (tag) {
            case ColumnType.BYTE -> 0;
            case ColumnType.SHORT -> 1;
            case ColumnType.INT -> 2;
            default -> 3;
        };
    }

    private static boolean isBoolean(int value) {
        return value == TRUE || value == FALSE;
    }

    private static int ofDouble(double value) {
        if (Double.isNaN(value)) {
            return NULL;
        }
        return Numbers.isFinite(value) ? NOT_NULL : UNKNOWN;
    }
}
