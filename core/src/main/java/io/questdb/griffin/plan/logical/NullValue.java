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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;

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
     * The value of a conjunction of booleans of the values: false when either is false, true when both are true.
     */
    public static int and(int left, int right) {
        if (left == FALSE || right == FALSE) {
            return FALSE;
        }
        return left == TRUE && right == TRUE ? TRUE : UNKNOWN;
    }

    /**
     * The value of {@link #equality(int, int)} of the two arguments of a comparison.
     */
    public static int equality(IntList argValues) {
        return equality(argValues.getQuick(0), argValues.getQuick(1));
    }

    /**
     * The value of a comparison for equality of the values, under which NULL equals NULL and no other value: true when
     * both are NULL or both are the same boolean, false when exactly one is NULL or they are different booleans.
     */
    public static int equality(int left, int right) {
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
     * The value of an equality of two arguments of a function that reads both as {@code type}, see {@link #readAs}.
     */
    public static int equalityAs(ObjList<BoundExpression> args, IntList argValues, short type) {
        return equality(readAs(args.getQuick(0), argValues.getQuick(0), type), readAs(args.getQuick(1), argValues.getQuick(1), type));
    }

    /**
     * False when any argument is NULL: the value of a predicate that no NULL argument satisfies.
     */
    public static int falseOnNull(IntList argValues) {
        return isAnyNull(argValues) ? FALSE : UNKNOWN;
    }

    /**
     * False when the argument at {@code index} is NULL.
     */
    public static int falseOnNull(IntList argValues, int index) {
        return argValues.getQuick(index) == NULL ? FALSE : UNKNOWN;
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
        return value == UNKNOWN || isSameType(argumentType, parameterTag) || isValueKept(argumentTag, parameterTag) ? value : UNKNOWN;
    }

    /**
     * The value of an argument as a parameter of {@code parameterType} reads it, where {@code value} is the value of
     * the argument itself. A constant of another type reads through the implicit conversion the parameter applies, see
     * {@link ConstantExpression#getTimestamp()} for one: text that parses to a number, a time or an address is not
     * NULL, and text that does not parse fails the call. Every other argument reads as {@link #asParameter} says.
     */
    public static int ofArgument(BoundExpression argument, int value, int parameterType) {
        if (argument instanceof ConstantExpression constant) {
            final short argumentTag = ColumnType.tagOf(constant.getDataType());
            final short parameterTag = ColumnType.tagOf(parameterType);
            if (!isSameType(constant.getDataType(), parameterTag) && argumentTag != ColumnType.NULL && argumentTag != ColumnType.CHAR && value != UNKNOWN) {
                try {
                    final int converted = ofConversion(constant, parameterTag);
                    if (converted != UNKNOWN) {
                        return converted;
                    }
                } catch (ImplicitCastException | UnsupportedOperationException e) {
                    return UNKNOWN;
                }
            }
        }
        return asParameter(value, argument.getDataType(), parameterType);
    }

    /**
     * The type the parameter of the overload at {@code index} reads, or the type of the argument for a parameter of
     * any type.
     */
    public static int parameterType(FunctionFactoryDescriptor overload, int index, BoundExpression argument) {
        final int count = overload.getSigArgCount();
        if (count == 0) {
            return argument.getDataType();
        }
        final int typeWithFlags = overload.getArgTypeWithFlags(Math.min(index, count - 1));
        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        return FunctionFactoryDescriptor.isArray(typeWithFlags) || tag == ColumnType.VAR_ARG ? argument.getDataType() : tag;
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
     * element is. A variadic list keeps the types its elements have at binding, so an element reads as
     * {@code elementType} through the conversion the set of the list applies, see {@link #ofArgument}, where text such
     * as 0.0.0.0 reads as a typed NULL; it reads as its own type for {@link ColumnType#UNDEFINED}.
     */
    public static int membership(ObjList<BoundExpression> args, IntList argValues, short elementType) {
        if (argValues.getQuick(0) != NULL) {
            return UNKNOWN;
        }
        int value = FALSE;
        for (int i = 1, n = argValues.size(); i < n; i++) {
            final int element = elementType == ColumnType.UNDEFINED ? argValues.getQuick(i) : ofArgument(args.getQuick(i), argValues.getQuick(i), elementType);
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
     * The value of the negation of a pattern match of a value: a NULL pattern matches nothing, so its negation is
     * false too, and a NULL value matches no pattern, so its negation is true.
     */
    public static int negatedMatch(int value, int pattern) {
        if (pattern == NULL) {
            return FALSE;
        }
        return value == NULL ? TRUE : UNKNOWN;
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
     * The value of a disjunction of booleans of the values: true when either is true, false when both are false.
     */
    public static int or(int left, int right) {
        if (left == TRUE || right == TRUE) {
            return TRUE;
        }
        return left == FALSE && right == FALSE ? FALSE : UNKNOWN;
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
        return negatedOrdering(argValues.getQuick(0), argValues.getQuick(1));
    }

    /**
     * The value of {@link #negatedOrdering} of two arguments a function reads as {@code type}, see {@link #readAs}.
     */
    public static int negatedOrderingAs(ObjList<BoundExpression> args, IntList argValues, short type) {
        return negatedOrdering(readAs(args.getQuick(0), argValues.getQuick(0), type), readAs(args.getQuick(1), argValues.getQuick(1), type));
    }

    private static int negatedOrdering(int left, int right) {
        if (left == NULL && right == NULL) {
            return TRUE;
        }
        return left == NULL && right != UNKNOWN || right == NULL && left != UNKNOWN ? FALSE : UNKNOWN;
    }

    /**
     * The value of a comparison for order of its two arguments, which no NULL satisfies: false when either is NULL.
     */
    public static int ordering(IntList argValues) {
        return falseOnNull(argValues);
    }

    /**
     * The value of {@link #ordering} of two arguments a function reads as {@code type}, see {@link #readAs}.
     */
    public static int orderingAs(ObjList<BoundExpression> args, IntList argValues, short type) {
        return readAs(args.getQuick(0), argValues.getQuick(0), type) == NULL || readAs(args.getQuick(1), argValues.getQuick(1), type) == NULL ? FALSE : UNKNOWN;
    }

    /**
     * The value of an argument a function reads as {@code type}, by parsing text for one: a constant reads through
     * the implicit conversion to the type, and its value is unknown when the conversion fails or this class does not
     * model it. Text that is not NULL may parse to NULL, so a constant never keeps its own value here; any other
     * argument keeps it.
     */
    public static int readAs(BoundExpression argument, int value, short type) {
        if (!(argument instanceof ConstantExpression constant)) {
            return value;
        }
        if (ColumnType.tagOf(constant.getDataType()) == ColumnType.NULL) {
            return NULL;
        }
        try {
            return ofConversion(constant, type);
        } catch (ImplicitCastException | UnsupportedOperationException e) {
            return UNKNOWN;
        }
    }

    private static int ofConversion(ConstantExpression constant, short parameterTag) {
        return switch (parameterTag) {
            case ColumnType.INT -> constant.getInt() == Numbers.INT_NULL ? NULL : NOT_NULL;
            case ColumnType.LONG -> constant.getLong() == Numbers.LONG_NULL ? NULL : NOT_NULL;
            case ColumnType.DATE -> constant.getDate() == Numbers.LONG_NULL ? NULL : NOT_NULL;
            case ColumnType.TIMESTAMP -> constant.getTimestamp() == Numbers.LONG_NULL ? NULL : NOT_NULL;
            case ColumnType.IPv4 -> constant.getIPv4() == Numbers.IPv4_NULL ? NULL : NOT_NULL;
            case ColumnType.UUID -> ofUuid(constant);
            case ColumnType.LONG256 -> ofLong256(constant);
            case ColumnType.DOUBLE -> ofDouble(constant.getDouble());
            case ColumnType.FLOAT -> ofDouble(constant.getFloat());
            default -> UNKNOWN;
        };
    }

    /**
     * Whether the argument is the NULL literal, a constant of no type.
     */
    public static boolean isNullLiteral(BoundExpression argument) {
        return argument instanceof ConstantExpression && ColumnType.tagOf(argument.getDataType()) == ColumnType.NULL;
    }

    private static boolean isSameType(int argumentType, short parameterTag) {
        return switch (parameterTag) {
            case ColumnType.DECIMAL -> ColumnType.isDecimal(argumentType);
            case ColumnType.GEOHASH -> ColumnType.isGeoHash(argumentType);
            case ColumnType.INTERVAL -> ColumnType.isInterval(argumentType);
            default -> ColumnType.tagOf(argumentType) == parameterTag;
        };
    }

    private static boolean isValueKept(short from, short to) {
        return switch (from) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> switch (to) {
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG ->
                        integerRank(from) <= integerRank(to);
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

    /**
     * The value of a constant read as a LONG256: its own value, or NULL for NULL text. The implicit conversion and the
     * comparison of a LONG256 with text decode other text apart, the empty text for one, so its value is unknown.
     */
    private static int ofLong256(ConstantExpression constant) {
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.LONG256 -> of(constant);
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR -> constant.isNull() ? NULL : UNKNOWN;
            default -> UNKNOWN;
        };
    }

    /**
     * The value of a constant read as a UUID: its own value, or the value of the UUID that text spells, NULL for NULL
     * text. The implicit conversion reads the empty text as NULL while a comparison with text reads it as no UUID, so
     * its value, as that of text that spells no UUID, is unknown.
     */
    private static int ofUuid(ConstantExpression constant) {
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.UUID -> of(constant);
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR -> {
                final CharSequence text = constant.getStr();
                if (text == null) {
                    yield NULL;
                }
                try {
                    Uuid.checkDashesAndLength(text);
                    yield Uuid.isNull(Uuid.parseLo(text), Uuid.parseHi(text)) ? NULL : NOT_NULL;
                } catch (NumericException e) {
                    yield UNKNOWN;
                }
            }
            default -> UNKNOWN;
        };
    }

    private static int ofDouble(double value) {
        if (Double.isNaN(value)) {
            return NULL;
        }
        return Numbers.isFinite(value) ? NOT_NULL : UNKNOWN;
    }
}
