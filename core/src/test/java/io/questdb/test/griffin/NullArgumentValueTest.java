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
import io.questdb.cairo.EmptySymbolMapReader;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.ArgSwappingFunctionFactory;
import io.questdb.griffin.engine.functions.NegatingFunctionFactory;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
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

import java.util.List;
import java.util.TreeSet;

/**
 * Checks the value every scalar overload declares over arguments of which only whether each is NULL is known, see
 * {@link FunctionFactory#getNullArgumentValue}, against the value the function the overload builds returns: the
 * optimiser drops a NULL-extended row by that declaration alone.
 */
public class NullArgumentValueTest extends AbstractCairoTest {
    // the text of a constant that is not NULL, which a parameter of another type may convert: a number, an IPv4
    // address, a geohash of 20 bits, the empty text, a UUID, and the text of the NULL UUID
    private static final String[] TEXTS = {
            "3", "1.2.3.4", "sp05", "", "11111111-1111-1111-1111-111111111111", "80000000-0000-0000-8000-000000000000"
    };
    // a sample argument is a value that is not NULL, the NULL of the parameter type, or the NULL literal for a type
    // without a NULL
    private static final int STATES = 3;
    // an argument of a call over a NULL-extended row is a NULL column, a constant in one of the STATES, or text
    private static final int ARGUMENT_KINDS = STATES + 2;
    private static final SymbolTableSource EMPTY_SYMBOL_TABLES = new SymbolTableSource() {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return EmptySymbolMapReader.INSTANCE;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return EmptySymbolMapReader.INSTANCE;
        }
    };
    // the text a constant of a call over a NULL-extended row holds: a number, a time, an IPv4 address, a geohash,
    // a pattern, the empty text, a UUID, and the text of the NULL UUID
    private static final String[] ROW_TEXTS = {
            "3", "2024-01-01T00:00:00.000000Z", "1.2.3.4", "sp05", "%a", "", "11111111-1111-1111-1111-111111111111",
            "80000000-0000-0000-8000-000000000000"
    };
    private static final String[] STATE_NAMES = {"val", "null", "nullLiteral"};
    // the names of the comparisons and predicates whose every overload declares the value of a call over NULL
    // arguments, see FunctionFactory.getNullArgumentValue(), unless the test lists it as one that declares none
    private static final TreeSet<String> DECLARING_FAMILIES = new TreeSet<>(List.of(
            "!=", "!~", "<", "<<", "<<=", "<=", "<>", "<>all", "=", ">", ">=", ">>", ">>=", "and", "between", "cast",
            "glob", "ilike", "in", "like", "not", "or", "starts_with", "within", "~"
    ));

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
            final TreeSet<String> familyOverloads = new TreeSet<>();
            final TreeSet<String> declaringOverloads = new TreeSet<>();
            int checked = 0;
            for (int i = 0, n = names.size(); i < n; i++) {
                final ObjList<FunctionFactoryDescriptor> overloads = factories.get(names.getQuick(i));
                for (int k = 0, m = overloads.size(); k < m; k++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(k);
                    final FunctionFactory factory = overload.getFactory();
                    final int sigCount = overload.getSigArgCount();
                    if (isFamilyOverload(overload)) {
                        familyOverloads.add(factory.getSignature());
                    }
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
                            declaringOverloads.add(factory.getSignature());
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
            // glob() takes no NULL pattern and in() no UUID list of constants alone; the NULL-extended row audit
            // builds both over a NULL column
            Assert.assertEquals("[glob(Ss)[1,1], glob(Ss)[2,1], in(Zv)[1,1,1], in(Zv)[1,1,2], in(Zv)[1,1], in(Zv)[1,2,1]]",
                    unbuilt(declaredSignatures, builtSignatures));
            Assert.assertTrue(booleanOverloads.size() > 200);
            Assert.assertTrue(String.valueOf(checked), checked > 300);
            Assert.assertEquals(
                    "[!=, !~, %, *, +, -, /, <, <<, <<=, <=, <>, =, >, >=, >>, >>=, and, between, cast, glob, hour, ilike, in, "
                            + "is_end_of_month, is_leap_year, like, not, or, starts_with, within, ~]",
                    declaring.toString()
            );
            // the overloads of the families that declare no value over NULL arguments:
            // - a BYTE or SHORT has no NULL, and the character zero a CHAR holds in place of NULL reads as unknown, see
            //   NullValue.of(): =(AA), =(BB), =(EE), <(AA), in(Av), cast(At), cast(Bt), cast(Et)
            // - a sub-query, whose value the optimiser does not probe, see OptimiserContext.isNullRejecting(): the
            //   overloads over C
            // - an array, whose elements decide the value: =(D[]D[]), the in() over a VARCHAR[] bind variable, and
            //   <>all(), which is true over an empty array and false over another when the first argument is NULL
            // - =(GS): text may parse to the NULL geohash, the empty text for one
            // - no predicate: the table function glob(s) and the bitwise complement ~()
            familyOverloads.removeAll(declaringOverloads);
            Assert.assertEquals(
                    "[<(AA), <(DC), <(IC), <(LC), <(NC), <(SC), <>all(Kw), <>all(Sw), <>all(Øw), =(AA), =(BB), =(DC), "
                            + "=(D[]D[]), =(EE), =(GS), =(IC), =(LC), =(NC), =(SC), =(oC), >(DC), >(IC), >(LC), >(NC), "
                            + ">(SC), between(NCC), between(NCN), between(NNC), cast(At), cast(Bt), cast(Et), glob(s), "
                            + "in(Av), in(KC), in(KØ[]), in(SØ[]), in(ØØ[]), ~(I), ~(L), ~(X)]",
                    familyOverloads.toString()
            );
        });
    }

    @Test
    public void testNullExtendedRowsRejectedAsTheFunctionRejectsThem() throws Exception {
        assertMemoryLeak(() -> {
            final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = engine.getFunctionFactoryCache().getFactories();
            final ObjList<CharSequence> names = factories.keys();
            final StringBuilder unsound = new StringBuilder();
            final TreeSet<String> kept = new TreeSet<>();
            final TreeSet<String> booleanOverloads = new TreeSet<>();
            final ObjList<BoundExpression> args = new ObjList<>();
            final IntList values = new IntList();
            final IntList parameterTypes = new IntList();
            final ObjList<Function> functions = new ObjList<>();
            final ObjList<Function> nulls = new ObjList<>();
            final IntList positions = new IntList();
            final StringBuilder shapeText = new StringBuilder();
            int rejected = 0;
            for (int i = 0, n = names.size(); i < n; i++) {
                final ObjList<FunctionFactoryDescriptor> overloads = factories.get(names.getQuick(i));
                for (int k = 0, m = overloads.size(); k < m; k++) {
                    final FunctionFactoryDescriptor overload = overloads.getQuick(k);
                    final FunctionFactory factory = overload.getFactory();
                    final int sigCount = overload.getSigArgCount();
                    if (factory.isGroupBy() || factory.isWindow() || factory.isCursor() || sigCount == 0 || sigCount > 3) {
                        continue;
                    }
                    final boolean isVariadic = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(sigCount - 1)) == ColumnType.VAR_ARG;
                    if (isVariadic && sigCount == 1) {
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
                        int combinations = 1;
                        for (int a = 0; a < count; a++) {
                            combinations *= ARGUMENT_KINDS;
                        }
                        for (int text = 0; text < ROW_TEXTS.length; text++) {
                            for (int sample = 0; sample < combinations; sample++) {
                                args.clear();
                                values.clear();
                                nulls.clear();
                                shapeText.setLength(0);
                                boolean hasColumn = false;
                                for (int a = 0, kind = sample; a < count; a++, kind /= ARGUMENT_KINDS) {
                                    final int parameterType = parameterTypes.getQuick(a);
                                    final BoundExpression argument;
                                    if (kind % ARGUMENT_KINDS == 0) {
                                        final int columnType = columnType(parameterType);
                                        if (columnType == ColumnType.UNDEFINED || FunctionFactoryDescriptor.isConstant(parameterType) || (isVariadic && a >= sigCount - 1)) {
                                            break;
                                        }
                                        argument = new ColumnExpression().of(nulls.size(), columnType, 0);
                                        nulls.add(Constants.getNullConstant(columnType));
                                        hasColumn = true;
                                        shapeText.append("col ");
                                    } else if (kind % ARGUMENT_KINDS == ARGUMENT_KINDS - 1) {
                                        if (!isTextConverted(parameterType)) {
                                            break;
                                        }
                                        argument = new ConstantExpression().ofString(ROW_TEXTS[text], 0);
                                        shapeText.append('\'').append(ROW_TEXTS[text]).append("' ");
                                    } else {
                                        final ConstantExpression constant = sample(parameterType, kind % ARGUMENT_KINDS - 1, ROW_TEXTS[text]);
                                        if (constant == null) {
                                            break;
                                        }
                                        argument = constant;
                                        shapeText.append(STATE_NAMES[kind % ARGUMENT_KINDS - 1]).append(' ');
                                    }
                                    args.add(argument);
                                    final int value = switch (argument) {
                                        case ColumnExpression column -> NullValue.ofNullColumn(column.getDataType());
                                        case ConstantExpression constant -> NullValue.of(constant);
                                        default -> throw new AssertionError();
                                    };
                                    values.add(NullValue.ofArgument(argument, value, NullValue.parameterType(overload, a, argument)));
                                }
                                if (args.size() < count || !hasColumn) {
                                    continue;
                                }
                                final int declared = factory.getNullArgumentValue(args, values);
                                positions.clear();
                                final boolean isTrue;
                                Function function = null;
                                try (VirtualRecord row = new VirtualRecord(nulls)) {
                                    for (int a = 0; a < count; a++) {
                                        final BoundExpression argument = args.getQuick(a);
                                        functions.add(argument instanceof ColumnExpression column
                                                ? FunctionInstantiator.createColumnFunction(0, column.getColumnId(), column.getDataType(), true)
                                                : FunctionInstantiator.constantFunction((ConstantExpression) argument));
                                        positions.add(0);
                                    }
                                    function = factory.newInstance(0, functions, positions, configuration, sqlExecutionContext);
                                    if (!ColumnType.isBoolean(function.getType())) {
                                        continue;
                                    }
                                    function.init(EMPTY_SYMBOL_TABLES, sqlExecutionContext);
                                    isTrue = function.getBool(row);
                                } catch (SqlException | ImplicitCastException | CairoException |
                                         UnsupportedOperationException e) {
                                    // no binding accepts the call
                                    continue;
                                } finally {
                                    Misc.free(function);
                                    Misc.freeObjList(functions);
                                    functions.clear();
                                }
                                booleanOverloads.add(factory.getSignature());
                                final String call = factory.getSignature() + ' ' + shapeText.toString().trim();
                                if ((declared == NullValue.FALSE && isTrue) || (declared == NullValue.TRUE && !isTrue)) {
                                    unsound.append(call).append(": declares ").append(declared).append(", returns ").append(isTrue).append('\n');
                                }
                                if (!isTrue) {
                                    rejected++;
                                    if (declared != NullValue.FALSE) {
                                        kept.add(factory.getSignature());
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Assert.assertEquals("", unsound.toString());
            Assert.assertTrue(String.valueOf(booleanOverloads.size()), booleanOverloads.size() > 240);
            Assert.assertTrue(String.valueOf(rejected), rejected > 1000);
            // the overloads whose function rejects a NULL-extended row that the declaration keeps:
            // - a NULL-extended BYTE, SHORT or CHAR column reads as zero, which NullValue does not tell apart from
            //   another value that is not NULL: the CHAR comparisons, =(BB), =(EE), cast(Bt), cast(Et), in(Av), and
            //   the CHAR column side of =(AK), =(AS), =(AL), =(KA), =(SA), =(LA)
            // - text that is not NULL parses to the NULL of GEOHASH, LONG256 or UUID, the empty text for one, which
            //   NullValue reads as unknown: =(GS), =(HS), =(ZS), their swaps, and the negations of =(GS)
            // - symbol or text that does not parse as a number compares unequal to a NULL number, while NullValue
            //   reads its value as unknown: =(KL), =(LK), =(Is), =(sI)
            // - or() over the NULL literal folds to the NULL constant, which reads as false only in a filter
            // - cancel_query() is administrative
            Assert.assertEquals(
                    "[!=(AA), !=(AK), !=(AS), !=(BB), !=(EE), !=(GS), !=(KA), !=(SA), !=(SG), <(AA), <=(AA), <>(AA), "
                            + "<>(AK), <>(AS), <>(BB), <>(EE), <>(GS), <>(KA), <>(SA), <>(SG), =(AA), =(AK), =(AL), "
                            + "=(AS), =(BB), =(EE), =(GS), =(HS), =(Is), =(KA), =(KL), =(LA), =(LK), =(SA), =(SG), "
                            + "=(SH), =(SZ), =(ZS), =(sI), >(AA), >=(AA), cancel_query(L), cast(Bt), cast(Et), in(Av), "
                            + "or(TT)]",
                    kept.toString()
            );
        });
    }

    /**
     * A constant of the parameter type: a value that is not NULL, the text for a text type, in state 0, the NULL of the
     * type in state 1, and the NULL literal in state 2; null for a parameter no constant of a fixed type fills.
     */
    private static boolean isTextConverted(int typeWithFlags) {
        if (FunctionFactoryDescriptor.isArray(typeWithFlags)) {
            return false;
        }
        return switch (FunctionFactoryDescriptor.toTypeTag(typeWithFlags)) {
            case ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.DATE,
                 ColumnType.IPv4, ColumnType.UUID, ColumnType.LONG256,
                 ColumnType.BYTE, ColumnType.SHORT, ColumnType.BOOLEAN -> true;
            default -> false;
        };
    }

    /**
     * Whether the overload belongs to a family of {@link #DECLARING_FAMILIES}: it is no negation or swap of another
     * overload, whose value its delegate declares, and a cast of the family returns a BOOLEAN.
     */
    private static boolean isFamilyOverload(FunctionFactoryDescriptor overload) {
        final FunctionFactory factory = overload.getFactory();
        final String name = overload.getName();
        return DECLARING_FAMILIES.contains(name)
                && !(factory instanceof NegatingFunctionFactory) && !(factory instanceof ArgSwappingFunctionFactory)
                && (!"cast".equals(name) || factory.getSignature().endsWith("t)"));
    }

    private static int columnType(int typeWithFlags) {
        if (FunctionFactoryDescriptor.isArray(typeWithFlags)) {
            return ColumnType.UNDEFINED;
        }
        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        return switch (tag) {
            case ColumnType.TIMESTAMP -> ColumnType.TIMESTAMP_MICRO;
            case ColumnType.GEOHASH -> ColumnType.getGeoHashTypeWithBits(20);
            case ColumnType.DECIMAL -> ColumnType.getDecimalType(10, 2);
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.STRING,
                 ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                 ColumnType.DOUBLE, ColumnType.DATE, ColumnType.IPv4, ColumnType.UUID, ColumnType.LONG128,
                 ColumnType.LONG256, ColumnType.BINARY -> tag;
            default -> ColumnType.UNDEFINED;
        };
    }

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
