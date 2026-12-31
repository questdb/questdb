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
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;

/**
 * What the optimiser knows of the value of an expression on a row whose every column the expression reads is NULL, as
 * the row a join NULL-extends: a column reads the NULL of its type, see {@link #ofNullColumn}, a constant reads its
 * value, and a call reads the value its factory declares over the values of its arguments, see
 * {@link io.questdb.griffin.FunctionFactory#getNullArgumentValue}. A predicate whose value is {@link #FALSE} drops that
 * row. A value whose evaluation may fail, see {@link #MAY_FAIL}, makes the call that reads it fail too.
 */
public final class NullValue {
    /**
     * The character zero, which a CHAR holds in place of NULL: a CHAR comparison tells it apart from every other
     * character as it tells NULL apart from every other value, see {@link #readAs}, while every other call treats it
     * as {@link #UNKNOWN}.
     */
    public static final int CHAR_ZERO = 6;
    /**
     * The value is false.
     */
    public static final int FALSE = 3;
    /**
     * Evaluating the value may fail, as the conversion of an argument to the type a parameter or a comparison reads it
     * as fails: a CHAR read as a number parses the digit it spells and fails for any other character, the character
     * zero it holds in place of NULL included, and text read as another type fails when it spells no value of it.
     * A call that reads such a value may fail too, whatever its factory declares over the values of its arguments.
     */
    public static final int MAY_FAIL = 5;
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
    /**
     * What {@link #ofConversion} returns for a conversion this class does not model, see {@link #ofConstant}.
     */
    private static final int UNMODELLED = -1;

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
     * The value of a comparison for equality of the values, under which NULL equals NULL and no other value: true when
     * both are NULL or both are the same boolean, false when exactly one is NULL or they are different booleans.
     */
    public static int equality(int left, int right) {
        if (left == MAY_FAIL || right == MAY_FAIL) {
            return MAY_FAIL;
        }
        if (left == UNKNOWN || right == UNKNOWN || left == CHAR_ZERO || right == CHAR_ZERO) {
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
     * The value of {@link #equality(int, int)} of the two arguments of a comparison that reads both as {@code type},
     * see {@link #readAs}.
     */
    public static int equality(ObjList<BoundExpression> args, IntList argValues, short type) {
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
     * Whether any of the values is NULL.
     */
    public static boolean isAnyNull(IntList argValues) {
        return argValues.contains(NULL);
    }

    /**
     * Whether the argument is the NULL literal, a constant of no type.
     */
    public static boolean isNullLiteral(BoundExpression argument) {
        return argument instanceof ConstantExpression && ColumnType.tagOf(argument.getDataType()) == ColumnType.NULL;
    }

    /**
     * The value of the membership of the first argument in the list of the others, under which NULL equals NULL and no
     * other value: true when the first argument and an element are NULL, false when the first argument is NULL and no
     * element is. A variadic list keeps the types its elements have at binding, so an element reads as
     * {@code elementType} through the conversion the set of the list applies, see {@link #ofArgument}, where text such
     * as 0.0.0.0 reads as a typed NULL; it reads as its own type for {@link ColumnType#UNDEFINED}. Text that searches
     * intervals reads as the intervals it spells, see {@link #ofIntervalSearch}.
     */
    public static int membership(ObjList<BoundExpression> args, IntList argValues, short elementType) {
        if (argValues.getQuick(0) != NULL) {
            return UNKNOWN;
        }
        int value = FALSE;
        for (int i = 1, n = argValues.size(); i < n; i++) {
            final BoundExpression argument = args.getQuick(i);
            final int element = argument instanceof ConstantExpression constant && constant.getIntervalSearch() != null
                    ? ofIntervalSearch(constant.getIntervalSearch())
                    : ofArgument(argument, argValues.getQuick(i), elementType);
            if (element == MAY_FAIL) {
                return MAY_FAIL;
            }
            if (element == NULL) {
                return TRUE;
            }
            if (element == UNKNOWN || element == CHAR_ZERO) {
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
     * The value of the negation of a comparison for order of two arguments it reads as {@code type}, see
     * {@link #readAs}, such as {@code >=} for {@code <}, under which NULL equals NULL and no other value: true when
     * both are NULL, false when exactly one is.
     */
    public static int negatedOrdering(ObjList<BoundExpression> args, IntList argValues, short type) {
        return negatedOrdering(readAs(args.getQuick(0), argValues.getQuick(0), type), readAs(args.getQuick(1), argValues.getQuick(1), type));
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
            case ColumnType.CHAR -> constant.getCharValue() == 0 ? CHAR_ZERO : NOT_NULL;
            case ColumnType.DOUBLE -> ofDouble(constant.getDoubleValue());
            case ColumnType.FLOAT -> ofDouble(constant.getFloatValue());
            default -> constant.isNull() ? NULL : NOT_NULL;
        };
    }

    /**
     * The value of an argument as a parameter of {@code parameterType} reads it, where {@code value} is the value of
     * the argument itself. A constant reads from its own value through the implicit conversion the parameter applies,
     * see {@link #ofConstant}: text that parses to a number, a time or an address is not NULL, and text that does not
     * parse fails the call. Every other argument reads as {@link #asParameter} says. A parameter of
     * {@link ColumnType#UNDEFINED} type keeps the value.
     */
    public static int ofArgument(BoundExpression argument, int value, int parameterType) {
        if (parameterType == ColumnType.UNDEFINED) {
            return value;
        }
        if (argument instanceof ConstantExpression constant) {
            return ofConstant(constant, parameterType, true);
        }
        return asParameter(value, argument.getDataType(), parameterType);
    }

    /**
     * The value of a cast of {@code argumentType} to {@code type} over an argument of the value, where {@code result}
     * is the value its factory declares: the cast of a CHAR, of a value to a DECIMAL that does not hold every value of
     * its type and of a DECIMAL to an integer fails for a value the type does not hold, where any other cast returns
     * NULL.
     */
    public static int ofCast(int result, int value, int argumentType, int type) {
        final boolean isFallible = switch (ColumnType.tagOf(argumentType)) {
            case ColumnType.NULL -> false;
            case ColumnType.CHAR -> !ColumnType.isSymbolOrStringOrVarchar(type) && !ColumnType.isChar(type);
            default -> value != NULL && (ColumnType.isDecimal(type) && !isEveryIntegerHeld(argumentType, type)
                    || ColumnType.isDecimal(argumentType) && !ColumnType.isSymbolOrStringOrVarchar(type));
        };
        return isFallible ? MAY_FAIL : result;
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
            case ColumnType.CHAR -> CHAR_ZERO;
            default -> NULL;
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
     * The value of a comparison for order of two arguments it reads as {@code type}, see {@link #readAs}, which no
     * NULL satisfies: false when either is NULL.
     */
    public static int ordering(ObjList<BoundExpression> args, IntList argValues, short type) {
        final int left = readAs(args.getQuick(0), argValues.getQuick(0), type);
        final int right = readAs(args.getQuick(1), argValues.getQuick(1), type);
        if (left == MAY_FAIL || right == MAY_FAIL) {
            return MAY_FAIL;
        }
        return left == NULL || right == NULL ? FALSE : UNKNOWN;
    }

    /**
     * The value of an argument of {@code argumentType} as a parameter of {@code parameterType} reads it. A BYTE or
     * SHORT parameter, of a type without a NULL, reads NULL as zero, while a function may treat a NULL it reads as
     * BOOLEAN apart from false, and a NULL read as CHAR is the character zero, see {@link #of}, so their values are
     * unknown. A value that is not NULL stays so only through a conversion that keeps every value, such as an INT read
     * as a LONG or a STRING read as a VARCHAR. A CHAR read as a number and text that is not NULL read as another type
     * may fail, see {@link #MAY_FAIL}.
     */
    private static int asParameter(int value, int argumentType, int parameterType) {
        final short argumentTag = ColumnType.tagOf(argumentType);
        final short parameterTag = ColumnType.tagOf(parameterType);
        if (isCharReadAsNumber(argumentTag, parameterTag) || value != NULL && isTextParsed(argumentTag, parameterTag)) {
            return MAY_FAIL;
        }
        if (value == NULL) {
            return switch (parameterTag) {
                case ColumnType.BYTE, ColumnType.SHORT -> NOT_NULL;
                case ColumnType.BOOLEAN -> UNKNOWN;
                case ColumnType.CHAR -> CHAR_ZERO;
                default -> NULL;
            };
        }
        if (value == CHAR_ZERO) {
            return parameterTag == ColumnType.CHAR ? CHAR_ZERO : UNKNOWN;
        }
        return value == UNKNOWN || isSameType(argumentType, parameterTag) || isValueKept(argumentTag, parameterTag) ? value : UNKNOWN;
    }

    private static boolean isBoolean(int value) {
        return value == TRUE || value == FALSE;
    }

    private static boolean isCharReadAsNumber(short from, short to) {
        return from == ColumnType.CHAR && switch (to) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                 ColumnType.DOUBLE -> true;
            default -> false;
        };
    }

    private static boolean isEveryIntegerHeld(int integerType, int decimalType) {
        final int digits = switch (ColumnType.tagOf(integerType)) {
            case ColumnType.BYTE -> 3;
            case ColumnType.SHORT -> 5;
            case ColumnType.INT -> 10;
            case ColumnType.LONG -> 19;
            default -> Integer.MAX_VALUE;
        };
        return ColumnType.getDecimalPrecision(decimalType) - ColumnType.getDecimalScale(decimalType) >= digits;
    }

    private static boolean isSameType(int argumentType, short parameterTag) {
        return switch (parameterTag) {
            case ColumnType.DECIMAL -> ColumnType.isDecimal(argumentType);
            case ColumnType.GEOHASH -> ColumnType.isGeoHash(argumentType);
            case ColumnType.INTERVAL -> ColumnType.isInterval(argumentType);
            default -> ColumnType.tagOf(argumentType) == parameterTag;
        };
    }

    private static boolean isTextParsed(short from, short to) {
        return ColumnType.isSymbolOrStringOrVarchar(from) && switch (to) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                 ColumnType.DOUBLE,
                 ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.IPv4, ColumnType.UUID, ColumnType.LONG256,
                 ColumnType.GEOHASH, ColumnType.DECIMAL -> true;
            default -> false;
        };
    }

    private static boolean isValueKept(short from, short to) {
        return switch (from) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> switch (to) {
                // the tags order BYTE < SHORT < INT < LONG
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> from <= to;
                case ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.DATE, ColumnType.TIMESTAMP -> true;
                default -> false;
            };
            case ColumnType.FLOAT -> to == ColumnType.DOUBLE;
            case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.CHAR ->
                    ColumnType.isSymbolOrStringOrVarchar(to);
            default -> false;
        };
    }

    private static int negatedOrdering(int left, int right) {
        if (left == MAY_FAIL || right == MAY_FAIL) {
            return MAY_FAIL;
        }
        if (left == UNKNOWN || right == UNKNOWN || left == CHAR_ZERO || right == CHAR_ZERO) {
            return UNKNOWN;
        }
        if (left == NULL && right == NULL) {
            return TRUE;
        }
        return left == NULL || right == NULL ? FALSE : UNKNOWN;
    }

    /**
     * The value of a constant read as {@code type}: its own value as its own type, the NULL of the type for the NULL
     * literal, see {@link #asParameter}, a CHAR read as a number the digit it spells, see {@link #ofDigit}, and
     * otherwise the value of the implicit conversion to the type, see {@link #ofConversion}; text that is not NULL may
     * parse to NULL, so a constant of another type does not keep its own value. The type is that of a parameter when
     * {@code isParameter} holds and that of a comparison otherwise. A conversion that fails fails the call that reads
     * the parameter, while a comparison may read the text as a value equal to none. The two also read two kinds of
     * constant apart: a parameter reads a CHAR it reads as no number, and a constant through a conversion this class
     * does not model, as {@link #asParameter} says, where a comparison reads them as unknown.
     */
    private static int ofConstant(ConstantExpression constant, int type, boolean isParameter) {
        final int value = of(constant);
        final int constantType = constant.getDataType();
        final short constantTag = ColumnType.tagOf(constantType);
        final short tag = ColumnType.tagOf(type);
        if (isCharReadAsNumber(constantTag, tag)) {
            return ofDigit(constant.getCharValue(), tag);
        }
        if (isSameType(constantType, tag) || constantTag == ColumnType.NULL || (isParameter && constantTag == ColumnType.CHAR)) {
            return asParameter(value, constantType, type);
        }
        final int converted;
        try {
            converted = ofConversion(constant, constantTag, tag);
        } catch (ImplicitCastException e) {
            return isParameter ? MAY_FAIL : UNKNOWN;
        }
        if (converted != UNMODELLED) {
            return converted;
        }
        return isParameter ? asParameter(value, constantType, type) : UNKNOWN;
    }

    /**
     * The value of a constant of {@code constantTag}, of another type, read through the implicit conversion to
     * {@code tag} that the getter of {@link ConstantExpression} for an INT, a LONG, a DATE, a TIMESTAMP, an IPv4, a
     * FLOAT or a DOUBLE applies: unknown for a constant the getter does not convert. Text reads as a UUID or a LONG256
     * as {@link #ofUuid} and {@link #ofLong256} say, and every other conversion is {@link #UNMODELLED}.
     *
     * @throws ImplicitCastException when the conversion fails, as for text that does not parse
     */
    private static int ofConversion(ConstantExpression constant, short constantTag, short tag) {
        return switch (tag) {
            case ColumnType.INT -> switch (constantTag) {
                case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.IPv4,
                     ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR ->
                        constant.getInt() == Numbers.INT_NULL ? NULL : NOT_NULL;
                default -> UNKNOWN;
            };
            case ColumnType.LONG -> switch (constantTag) {
                case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                     ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.IPv4, ColumnType.LONG256, ColumnType.STRING,
                     ColumnType.SYMBOL, ColumnType.VARCHAR -> constant.getLong() == Numbers.LONG_NULL ? NULL : NOT_NULL;
                default -> UNKNOWN;
            };
            case ColumnType.DATE -> switch (constantTag) {
                case ColumnType.BOOLEAN, ColumnType.INT, ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.STRING,
                     ColumnType.VARCHAR -> constant.getDate() == Numbers.LONG_NULL ? NULL : NOT_NULL;
                default -> UNKNOWN;
            };
            case ColumnType.TIMESTAMP -> switch (constantTag) {
                case ColumnType.BOOLEAN, ColumnType.INT, ColumnType.LONG, ColumnType.DATE, ColumnType.STRING,
                     ColumnType.SYMBOL, ColumnType.VARCHAR ->
                        constant.getTimestamp() == Numbers.LONG_NULL ? NULL : NOT_NULL;
                default -> UNKNOWN;
            };
            case ColumnType.IPv4 -> ColumnType.isSymbolOrStringOrVarchar(constantTag)
                    ? (constant.getIPv4() == Numbers.IPv4_NULL ? NULL : NOT_NULL)
                    : UNKNOWN;
            case ColumnType.FLOAT -> switch (constantTag) {
                case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                     ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.DOUBLE, ColumnType.STRING,
                     ColumnType.VARCHAR -> ofDouble(constant.getFloat());
                default -> UNKNOWN;
            };
            case ColumnType.DOUBLE -> switch (constantTag) {
                case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                     ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.STRING,
                     ColumnType.SYMBOL, ColumnType.VARCHAR -> ofDouble(constant.getDouble());
                default -> UNKNOWN;
            };
            case ColumnType.UUID ->
                    ColumnType.isSymbolOrStringOrVarchar(constantTag) ? ofUuid(constant.getStr()) : UNMODELLED;
            case ColumnType.LONG256 ->
                    ColumnType.isSymbolOrStringOrVarchar(constantTag) ? ofLong256(constant) : UNMODELLED;
            default -> UNMODELLED;
        };
    }

    /**
     * The value of a CHAR read as a number of {@code tag}: the digit it spells, and a failure for any other character.
     */
    private static int ofDigit(char value, short tag) {
        try {
            SqlUtil.implicitCastCharAsType(value, tag);
            return NOT_NULL;
        } catch (ImplicitCastException e) {
            return MAY_FAIL;
        }
    }

    private static int ofDouble(double value) {
        if (Double.isNaN(value)) {
            return NULL;
        }
        return Numbers.isFinite(value) ? NOT_NULL : UNKNOWN;
    }

    /**
     * The value of text that searches intervals, see {@link ConstantExpression#getIntervalSearch()}, as an element of
     * a membership reads it: NULL when the intervals hold the NULL point, which the epoch number
     * -9223372036854775808 spells, so the NULL key matches the text, and a value that is not NULL when they do not.
     * The intervals of a date variable follow the clock and may hold the NULL point, so its value is unknown.
     */
    private static int ofIntervalSearch(IntervalSearch search) {
        final LongList intervals = search.getIntervals();
        if (intervals == null) {
            return UNKNOWN;
        }
        return IntervalUtils.isInIntervals(intervals, Numbers.LONG_NULL) ? NULL : NOT_NULL;
    }

    /**
     * The value of a constant of text read as a LONG256: NULL for NULL text. The implicit conversion and the comparison
     * of a LONG256 with text decode other text apart, the empty text for one, so its value is unknown.
     */
    private static int ofLong256(ConstantExpression constant) {
        return constant.isNull() ? NULL : UNKNOWN;
    }

    /**
     * The value of text read as a UUID: the value of the UUID it spells, NULL for NULL text. The implicit conversion
     * reads the empty text as NULL while a comparison with text reads it as no UUID, so its value, as that of text
     * that spells no UUID, is unknown.
     */
    private static int ofUuid(CharSequence text) {
        if (text == null) {
            return NULL;
        }
        try {
            Uuid.checkDashesAndLength(text);
            return Uuid.isNull(Uuid.parseLo(text), Uuid.parseHi(text)) ? NULL : NOT_NULL;
        } catch (NumericException e) {
            return UNKNOWN;
        }
    }

    /**
     * The value of an argument a comparison reads as {@code type}, by parsing text for one: a constant reads as
     * {@link #ofConstant} says, and every other argument keeps its value, as every argument does for
     * {@link ColumnType#UNDEFINED}. A comparison of two CHARs tells the character zero, which a CHAR holds in place
     * of NULL, apart from every other character as it tells NULL apart from every other value.
     */
    private static int readAs(BoundExpression argument, int value, int type) {
        if (type == ColumnType.UNDEFINED) {
            return value == CHAR_ZERO ? UNKNOWN : value;
        }
        if (ColumnType.isChar(type) && value == CHAR_ZERO) {
            return NULL;
        }
        if (argument instanceof ConstantExpression constant) {
            final int constantValue = ofConstant(constant, type, false);
            return constantValue == CHAR_ZERO ? (ColumnType.isChar(type) ? NULL : UNKNOWN) : constantValue;
        }
        final short argumentTag = ColumnType.tagOf(argument.getDataType());
        final short tag = ColumnType.tagOf(type);
        final int normalized = value == CHAR_ZERO ? UNKNOWN : value;
        return isCharReadAsNumber(argumentTag, tag) || normalized != NULL && isTextParsed(argumentTag, tag) ? MAY_FAIL : normalized;
    }
}
