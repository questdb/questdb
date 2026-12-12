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

package io.questdb.test.griffin;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Long256Impl;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.TreeSet;

/**
 * Checks the value every scalar overload declares over arguments of which only whether each is NULL is known, see
 * {@link FunctionFactory#getNullArgumentValue}, against the value the function the overload builds returns: the
 * optimiser drops a NULL-extended row by that declaration alone.
 */
public class NullArgumentValueTest extends AbstractCairoTest {
    // the text of a constant that is not NULL, which a parameter of another type may convert: a number, an IPv4
    // address, a geohash of 20 bits, and the empty text
    private static final String[] TEXTS = {"3", "1.2.3.4", "sp05", ""};
    // a sample argument is a value that is not NULL, the NULL of the parameter type, or the NULL literal for a type
    // without a NULL
    private static final int STATES = 3;

    @Test
    public void testEveryScalarOverloadDeclaresTheValueItReturns() throws Exception {
        assertMemoryLeak(() -> {
            final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = engine.getFunctionFactoryCache().getFactories();
            final ObjList<CharSequence> names = factories.keys();
            final StringBuilder failures = new StringBuilder();
            final TreeSet<String> declaring = new TreeSet<>();
            final TreeSet<String> booleanOverloads = new TreeSet<>();
            final TreeSet<String> declaredSignatures = new TreeSet<>();
            final TreeSet<String> builtSignatures = new TreeSet<>();
            final ObjList<BoundExpression> args = new ObjList<>();
            final IntList values = new IntList();
            final IntList parameterTypes = new IntList();
            final ObjList<Function> functions = new ObjList<>();
            final IntList positions = new IntList();
            int checked = 0;
            for (int i = 0, n = names.size(); i < n; i++) {
                final ObjList<FunctionFactoryDescriptor> overloads = factories.get(names.getQuick(i));
                for (int k = 0, m = overloads.size(); k < m; k++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(k);
                    final FunctionFactory factory = overload.getFactory();
                    final int sigCount = overload.getSigArgCount();
                    if (factory.isGroupBy() || factory.isWindow() || factory.isCursor() || sigCount == 0 || sigCount > 3) {
                        continue;
                    }
                    if (factory.isBoolean()) {
                        booleanOverloads.add(factory.getSignature());
                    }
                    // the parameter types of each shape of the call: a variadic tail takes one or two elements of the
                    // type of the first parameter, a SYMBOL's as text
                    final boolean isVariadic = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(sigCount - 1)) == ColumnType.VAR_ARG;
                    if (isVariadic && sigCount == 1) {
                        // a list without a first argument: no NULL value is declared for one
                        continue;
                    }
                    for (int shape = 0, shapes = isVariadic ? 2 : 1; shape < shapes; shape++) {
                        parameterTypes.clear();
                        for (int a = 0, fixed = isVariadic ? sigCount - 1 : sigCount; a < fixed; a++) {
                            parameterTypes.add(overload.getArgTypeWithFlags(a));
                        }
                        if (isVariadic) {
                            final int first = parameterTypes.getQuick(0);
                            final int element = FunctionFactoryDescriptor.toTypeTag(first) == ColumnType.SYMBOL ? ColumnType.STRING : first;
                            for (int e = 0; e <= shape; e++) {
                                parameterTypes.add(element);
                            }
                        }
                        final int count = parameterTypes.size();
                        int combinations = TEXTS.length;
                        for (int a = 0; a < count; a++) {
                            combinations *= STATES;
                        }
                        for (int sample = 0; sample < combinations; sample++) {
                            final String text = TEXTS[sample % TEXTS.length];
                            args.clear();
                            values.clear();
                            for (int a = 0, state = sample / TEXTS.length; a < count; a++, state /= STATES) {
                                final int parameterType = parameterTypes.getQuick(a);
                                final ConstantExpression constant = sample(parameterType, state % STATES, text);
                                if (constant == null) {
                                    break;
                                }
                                args.add(constant);
                                final short tag = FunctionFactoryDescriptor.toTypeTag(parameterType);
                                values.add(NullValue.asParameter(NullValue.of(constant), constant.getDataType(),
                                        isVariadic && a >= sigCount - 1 ? constant.getDataType() : tag));
                            }
                            if (args.size() < count) {
                                continue;
                            }
                            final int declared = factory.getNullArgumentValue(args, values);
                            if (declared == NullValue.UNKNOWN) {
                                continue;
                            }
                            declaring.add(overload.getName());
                            declaredSignatures.add(factory.getSignature() + values);
                            positions.clear();
                            for (int a = 0; a < count; a++) {
                                functions.add(FunctionInstantiator.constantFunction((ConstantExpression) args.getQuick(a)));
                                positions.add(0);
                            }
                            final int built;
                            Function function = null;
                            try {
                                function = factory.newInstance(0, functions, positions, configuration, sqlExecutionContext);
                                function.init(null, sqlExecutionContext);
                                built = valueOf(function, factory.isBoolean());
                            } catch (SqlException | ImplicitCastException | CairoException e) {
                                // the text does not convert to the type of another parameter, a call no binding accepts
                                continue;
                            } finally {
                                Misc.free(function);
                                Misc.freeObjList(functions);
                                functions.clear();
                            }
                            checked++;
                            builtSignatures.add(factory.getSignature() + values);
                            if (built != declared) {
                                failures.append(factory.getSignature()).append(' ').append(values).append(": declares ")
                                        .append(declared).append(", returns ").append(built).append('\n');
                            }
                        }
                    }
                }
            }
            Assert.assertEquals("", failures.toString());
            Assert.assertEquals("", unbuilt(declaredSignatures, builtSignatures));
            Assert.assertTrue(booleanOverloads.size() > 200);
            Assert.assertTrue(String.valueOf(checked), checked > 300);
            Assert.assertEquals("[!=, %, *, +, -, /, <, <=, <>, =, >, >=, and, in, not, or]", declaring.toString());
        });
    }

    /**
     * A constant of the parameter type: a value that is not NULL, the text for a text type, in state 0, the NULL of the
     * type in state 1, and the NULL literal in state 2; null for a parameter no constant of a fixed type fills.
     */
    private static ConstantExpression sample(int typeWithFlags, int state, String text) {
        if (FunctionFactoryDescriptor.isArray(typeWithFlags)) {
            return null;
        }
        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        final int type = switch (tag) {
            case ColumnType.TIMESTAMP -> ColumnType.TIMESTAMP_MICRO;
            case ColumnType.GEOHASH -> ColumnType.getGeoHashTypeWithBits(20);
            case ColumnType.DECIMAL -> ColumnType.getDecimalType(10, 2);
            case ColumnType.INTERVAL -> ColumnType.INTERVAL_TIMESTAMP_MICRO;
            default -> tag;
        };
        final ConstantExpression constant = new ConstantExpression();
        if (state == 2) {
            // the NULL literal reads as false or zero through a type without a NULL; any other type reads it as
            // its own NULL, state 1
            return ColumnType.isNoNullSentinelFixedType(tag) ? constant.ofNull(0) : null;
        }
        if (state == 1) {
            return switch (tag) {
                case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.STRING,
                     ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                     ColumnType.DOUBLE, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.IPv4, ColumnType.UUID,
                     ColumnType.LONG128, ColumnType.LONG256, ColumnType.GEOHASH, ColumnType.DECIMAL, ColumnType.BINARY,
                     ColumnType.INTERVAL -> constant.ofNullOfType(type, 0);
                default -> null;
            };
        }
        return switch (tag) {
            case ColumnType.BOOLEAN -> constant.ofBoolean(true, 0);
            case ColumnType.BYTE -> constant.ofByte((byte) 3, 0);
            case ColumnType.SHORT -> constant.ofShort((short) 3, 0);
            case ColumnType.CHAR -> constant.ofChar('3', 0);
            case ColumnType.INT -> constant.ofInt(3, 0);
            case ColumnType.LONG -> constant.ofLong(3, 0);
            case ColumnType.FLOAT -> constant.ofFloat(3.5f, 0);
            case ColumnType.DOUBLE -> constant.ofDouble(3.5, 0);
            case ColumnType.DATE -> constant.ofDate(3, 0);
            case ColumnType.TIMESTAMP -> constant.ofTimestamp(3, type, 0);
            case ColumnType.STRING -> constant.ofString(text, 0);
            case ColumnType.SYMBOL -> constant.ofSymbol(text, 0);
            case ColumnType.VARCHAR -> constant.ofVarchar(new Utf8String(text), 0);
            case ColumnType.IPv4 -> constant.ofIPv4(3, 0);
            case ColumnType.UUID -> constant.ofUuid(3, 3, 0);
            case ColumnType.LONG128 -> constant.ofLong128(3, 3, 0);
            case ColumnType.LONG256 -> {
                final Long256Impl value = new Long256Impl();
                value.setAll(3, 3, 3, 3);
                yield constant.ofLong256(value, 0);
            }
            case ColumnType.GEOHASH -> constant.ofGeoHash(3, type, 0);
            case ColumnType.DECIMAL -> constant.ofDecimal(type, 0, 0, 0, 300, 0);
            case ColumnType.INTERVAL -> constant.ofInterval(3, 4, type, 0);
            default -> null;
        };
    }

    /**
     * The signatures, with argument values, that declare a value but build over no sample text.
     */
    private static String unbuilt(TreeSet<String> declared, TreeSet<String> built) {
        final TreeSet<String> unbuilt = new TreeSet<>(declared);
        unbuilt.removeAll(built);
        return unbuilt.isEmpty() ? "" : unbuilt.toString();
    }

    private static int valueOf(Function function, boolean isBoolean) {
        // a boolean function may fold to the NULL literal, which a filter reads as false
        if (isBoolean || ColumnType.isBoolean(function.getType())) {
            return function.getBool(null) ? NullValue.TRUE : NullValue.FALSE;
        }
        final boolean isNull = switch (ColumnType.tagOf(function.getType())) {
            case ColumnType.NULL -> true;
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR -> false;
            case ColumnType.INT -> function.getInt(null) == Numbers.INT_NULL;
            case ColumnType.IPv4 -> function.getIPv4(null) == Numbers.IPv4_NULL;
            case ColumnType.LONG -> function.getLong(null) == Numbers.LONG_NULL;
            case ColumnType.DATE -> function.getDate(null) == Numbers.LONG_NULL;
            case ColumnType.TIMESTAMP -> function.getTimestamp(null) == Numbers.LONG_NULL;
            case ColumnType.FLOAT -> Float.isNaN(function.getFloat(null));
            case ColumnType.DOUBLE -> Double.isNaN(function.getDouble(null));
            case ColumnType.STRING, ColumnType.SYMBOL -> function.getStrA(null) == null;
            case ColumnType.VARCHAR -> function.getVarcharA(null) == null;
            case ColumnType.LONG256 -> Long256Impl.isNull(function.getLong256A(null));
            case ColumnType.DECIMAL8 -> function.getDecimal8(null) == Decimals.DECIMAL8_NULL;
            case ColumnType.DECIMAL16 -> function.getDecimal16(null) == Decimals.DECIMAL16_NULL;
            case ColumnType.DECIMAL32 -> function.getDecimal32(null) == Decimals.DECIMAL32_NULL;
            case ColumnType.DECIMAL64 -> function.getDecimal64(null) == Decimals.DECIMAL64_NULL;
            case ColumnType.DECIMAL128 -> {
                final Decimal128 value = new Decimal128();
                function.getDecimal128(null, value);
                yield value.isNull();
            }
            case ColumnType.DECIMAL256 -> {
                final Decimal256 value = new Decimal256();
                function.getDecimal256(null, value);
                yield value.isNull();
            }
            default -> throw new AssertionError("no NULL check for " + ColumnType.nameOf(function.getType()));
        };
        return isNull ? NullValue.NULL : NullValue.NOT_NULL;
    }
}
