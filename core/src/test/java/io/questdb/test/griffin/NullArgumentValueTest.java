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
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InTimestampTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.eq.ContainsEqIPv4StrFunctionFactory;
import io.questdb.griffin.engine.functions.eq.ContainsEqIPv4VarcharFunctionFactory;
import io.questdb.griffin.engine.functions.eq.ContainsIPv4StrFunctionFactory;
import io.questdb.griffin.engine.functions.eq.ContainsIPv4VarcharFunctionFactory;
import io.questdb.griffin.engine.functions.eq.NegContainsEqIPv4StrFunctionFactory;
import io.questdb.griffin.engine.functions.eq.NegContainsEqIPv4VarcharFunctionFactory;
import io.questdb.griffin.engine.functions.eq.NegContainsIPv4StrFunctionFactory;
import io.questdb.griffin.engine.functions.eq.NegContainsIPv4VarcharFunctionFactory;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Long256Impl;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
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
    // the NULL of LONG, DATE and TIMESTAMP spelled plainly, with the L suffix and with underscores, the smallest LONG
    // that is not NULL, the NULL of INT and the smallest INT that is not NULL, the NULL of DOUBLE and FLOAT, and the
    // NULL of LONG256
    private static final String[] SENTINEL_TEXTS = {
            "-9223372036854775808", "-9223372036854775808L", "-9_223_372_036_854_775_808", "-9223372036854775807",
            "-2147483648", "-2147483647", "NaN", "0x" + "8000000000000000".repeat(4)
    };
    // the text of a constant that is not NULL, which a parameter of another type may convert: a number, an IPv4
    // address, the NULL IPv4 address, a subnet whose network bits are zero, a geohash of 20 bits, the empty text, a
    // UUID, the text of the NULL UUID, and the NULL of LONG, INT and DOUBLE as text spells them, see SENTINEL_TEXTS
    private static final String[] TEXTS = withSentinelTexts(
            "3", "1.2.3.4", "0.0.0.0", "0.0.0.0/8", "sp05", "", "11111111-1111-1111-1111-111111111111",
            "80000000-0000-0000-8000-000000000000"
    );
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
    // the text a constant of a call over a NULL-extended row holds: a number, a time, an IPv4 address, the NULL IPv4
    // address, a subnet whose network bits are zero, a geohash, a pattern, the empty text, a UUID, the text of the
    // NULL UUID, and the NULL of LONG, INT and DOUBLE as text spells them, see SENTINEL_TEXTS
    private static final String[] ROW_TEXTS = withSentinelTexts(
            "3", "2024-01-01T00:00:00.000000Z", "1.2.3.4", "0.0.0.0", "0.0.0.0/8", "sp05", "%a", "",
            "11111111-1111-1111-1111-111111111111", "80000000-0000-0000-8000-000000000000"
    );
    private static final String[] STATE_NAMES = {"val", "null", "nullLiteral"};
    // the subnet argument of an IPv4 containment: a constant, a column that holds the text, or a bind variable set to
    // it, see checkContainment()
    private static final int BIND_VARIABLE_SUBNET = 2;
    private static final int COLUMN_SUBNET = 1;
    private static final int CONSTANT_SUBNET = 0;
    private static final String[] SUBNET_KINDS = {"constant", "column", "bind variable"};
    // a value checkContainment() does not compare with what the function returns
    private static final int UNPINNED = -1;
    // the names of the comparisons and predicates whose every overload declares the value of a call over NULL
    // arguments, see FunctionFactory.getNullArgumentValue(), unless the test lists it as one that declares none
    private static final TreeSet<String> DECLARING_FAMILIES = new TreeSet<>(List.of(
            "!=", "!~", "<", "<<", "<<=", "<=", "<>", "<>all", "=", ">", ">=", ">>", ">>=", "and", "between", "cast",
            "glob", "ilike", "in", "like", "not", "or", "starts_with", "within", "~"
    ));

    @Test
    public void testArgumentlessOverloadsDeclareTheValueTheyReturn() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder failures = new StringBuilder();
            final TreeSet<String> declaring = new TreeSet<>();
            final ObjList<BoundExpression> args = new ObjList<>();
            final IntList values = new IntList();
            final ObjList<Function> functions = new ObjList<>();
            final IntList positions = new IntList();
            final ObjList<FunctionFactoryDescriptor> overloads = overloads();
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final FunctionFactory factory = overload.getFactory();
                if (overload.getSigArgCount() != 0 || factory.isGroupBy() || factory.isWindow() || factory.isCursor()) {
                    continue;
                }
                final int declared = factory.getNullArgumentValue(args, values);
                if (declared == NullValue.UNKNOWN) {
                    continue;
                }
                declaring.add(factory.getSignature());
                Function function = null;
                try {
                    function = factory.newInstance(0, functions, positions, configuration, sqlExecutionContext);
                    function.init(null, sqlExecutionContext);
                    final int built = valueOf(function, factory.isBoolean());
                    if (built != declared) {
                        failures.append(factory.getSignature()).append(": declares ").append(declared)
                                .append(", returns ").append(built).append('\n');
                    }
                } finally {
                    Misc.free(function);
                }
            }
            Assert.assertEquals("", failures.toString());
            Assert.assertEquals("[now(), now_ns(), sysdate(), systimestamp(), systimestamp_ns()]", declaring.toString());
        });
    }

    @Test
    public void testClockComparisonDropsNullExtendedRows() throws Exception {
        // The test targets the planner: the plans name the serial join factories, which the parallel hash join, on by
        // default, would replace; the AsyncHashJoin tests cover the parallel join.
        sqlExecutionContext.setParallelHashJoinEnabled(false);
        assertMemoryLeak(() -> {
            setCurrentMicros(1_704_067_200_000_000L);
            execute("CREATE TABLE cl (k INT, ts TIMESTAMP, tn TIMESTAMP_NS, d DATE)");
            execute("""
                    INSERT INTO cl VALUES
                        (1, '2024-01-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000000Z', '2024-01-01T00:00:00.000Z'),
                        (2, '2024-01-02T00:00:00.000000Z', '2024-01-02T00:00:00.000000000Z', '2024-01-02T00:00:00.000Z')
                    """);
            execute("CREATE TABLE cr (k INT)");
            execute("INSERT INTO cr VALUES (1), (2), (3)");
            final String[] predicates = {
                    "cl.ts IN (now(), now())", "cl.ts = now()", "cl.ts = systimestamp()", "cl.tn = now_ns()",
                    "cl.tn = systimestamp_ns()", "cl.d = sysdate()"
            };
            for (String predicate : predicates) {
                assertQuery("SELECT cr.k, cl.k lk FROM cl RIGHT JOIN cr ON cl.k = cr.k WHERE " + predicate)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Hash Join Light")
                        .withPlanNotContaining("Outer", "guard")
                        .returns("k\tlk\n1\t1\n");
            }
        });
    }

    @Test
    public void testEagerAndDeclaresTheFailureOfEveryArgument() {
        final FunctionFactory factory = EagerAndFunctionFactory.DESCRIPTOR.getFactory();
        final int[] states = {NullValue.TRUE, NullValue.FALSE, NullValue.UNKNOWN, NullValue.MAY_FAIL};
        final ObjList<BoundExpression> args = new ObjList<>();
        final IntList values = new IntList();
        for (int first : new int[]{NullValue.TRUE, NullValue.FALSE, NullValue.UNKNOWN}) {
            for (int second : states) {
                for (int third : states) {
                    values.clear();
                    values.add(first);
                    values.add(second);
                    values.add(third);
                    final int expected;
                    if (second == NullValue.MAY_FAIL || third == NullValue.MAY_FAIL) {
                        // it reads the argument whatever the ones before it are
                        expected = NullValue.MAY_FAIL;
                    } else if (first == NullValue.FALSE || second == NullValue.FALSE || third == NullValue.FALSE) {
                        expected = NullValue.FALSE;
                    } else {
                        expected = first == NullValue.TRUE && second == NullValue.TRUE && third == NullValue.TRUE ? NullValue.TRUE : NullValue.UNKNOWN;
                    }
                    Assert.assertEquals(first + ", " + second + ", " + third, expected, factory.getNullArgumentValue(args, values));
                }
            }
        }
    }

    @Test
    public void testEveryScalarOverloadDeclaresTheValueItReturns() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder failures = new StringBuilder();
            final TreeSet<String> declaring = new TreeSet<>();
            final TreeSet<String> booleanOverloads = new TreeSet<>();
            final TreeSet<String> declaredSignatures = new TreeSet<>();
            final TreeSet<String> builtSignatures = new TreeSet<>();
            final ObjList<BoundExpression> args = new ObjList<>();
            final IntList values = new IntList();
            final ObjList<Function> functions = new ObjList<>();
            final IntList positions = new IntList();
            final TreeSet<String> familyOverloads = new TreeSet<>();
            final TreeSet<String> declaringOverloads = new TreeSet<>();
            final ObjList<FunctionFactoryDescriptor> overloads = overloads();
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                final FunctionFactory factory = overload.getFactory();
                if (isFamilyOverload(overload)) {
                    familyOverloads.add(factory.getSignature());
                }
                if (isScalar(overload) && factory.isBoolean()) {
                    booleanOverloads.add(factory.getSignature());
                }
            }
            int checked = 0;
            final ObjList<Shape> shapes = shapes(overloads);
            for (int i = 0, n = shapes.size(); i < n; i++) {
                final Shape shape = shapes.getQuick(i);
                final FunctionFactory factory = shape.overload().getFactory();
                final IntList parameterTypes = shape.parameterTypes();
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
                        values.add(valueAsParameter(constant, parameterType, a >= shape.firstElement()));
                    }
                    if (args.size() < count) {
                        continue;
                    }
                    final int declared = factory.getNullArgumentValue(args, values);
                    if (declared == NullValue.UNKNOWN) {
                        continue;
                    }
                    declaring.add(shape.overload().getName());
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
            Assert.assertEquals("", failures.toString());
            // base64() takes no NULL length, dateadd() no constant NULL stride and no unit the texts spell, glob() no NULL pattern and in() no
            // UUID list of constants alone, and json_extract() reads its target type from a constant that is not NULL;
            // the NULL-extended row audit builds glob() and in() over a NULL column, and
            // RightJoinWhereScanFilterTest#testSeveralColumns dateadd()
            Assert.assertEquals("[base64(Ui)[1,1], dateadd(AIN)[0,1,1], dateadd(AIN)[0,1,2], dateadd(AIN)[0,2,1], dateadd(AIN)[2,1,1], "
                            + "dateadd(AIN)[2,1,2], dateadd(AIN)[2,2,1], glob(Ss)[1,1], glob(Ss)[2,1], in(Zv)[1,1,1], in(Zv)[1,1,2], in(Zv)[1,1], in(Zv)[1,2,1], "
                            + "json_extract(ØØi)[1,1,1], json_extract(ØØi)[1,2,1], json_extract(ØØi)[2,1,1]]",
                    unbuilt(declaredSignatures, builtSignatures));
            Assert.assertTrue(booleanOverloads.size() > 200);
            Assert.assertTrue(String.valueOf(checked), checked > 300);
            Assert.assertEquals(
                    "[!=, !~, %, *, +, -, /, <, <<, <<=, <=, <>, =, >, >=, >>, >>=, __double_key_eq, __timestamp_key_eq, and, base64, between, cast, "
                            + "dateadd, glob, hour, ilike, in, is_end_of_month, is_leap_year, json_extract, like, md5, not, or, "
                            + "regexp_replace, sha1, sha256, starts_with, to_char, within, ~]",
                    declaring.toString()
            );
            // the overloads of the families that declare no value over NULL arguments:
            // - a BYTE or SHORT has no NULL, and the character zero a CHAR holds in place of NULL reads as unknown, see
            //   NullValue.of(), except to a comparison of two CHARs: =(BB), =(EE), in(Av), cast(At), cast(Bt), cast(Et)
            // - a sub-query, which no constant holds: the overloads over C. Those of < and > declare the value over a
            //   NULL left argument, which RightJoinWhereScanFilterTest checks; the others declare none, as the NULL
            //   of the sub-query equals a NULL argument
            // - an array, whose elements decide the value: the in() over a VARCHAR[] bind variable, and <>all(), which
            //   is true over an empty array and false over another when the first argument is NULL
            // - =(D[]D[]), which declares a value that no constant reaches, as no constant holds an array; the
            //   NULL-extended row audit checks it over NULL array columns
            // - =(GS): text may parse to the NULL geohash, the empty text for one
            // - no predicate: the table function glob(s) and the bitwise complement ~()
            familyOverloads.removeAll(declaringOverloads);
            Assert.assertEquals(
                    "[<(DC), <(IC), <(LC), <(NC), <(SC), <>all(Kw), <>all(Sw), <>all(Øw), =(BB), =(DC), "
                            + "=(D[]D[]), =(EE), =(GS), =(IC), =(LC), =(NC), =(SC), =(oC), >(DC), >(IC), >(LC), >(NC), "
                            + ">(SC), between(NCC), between(NCN), between(NNC), cast(At), cast(Bt), cast(Et), glob(s), "
                            + "in(Av), in(KC), in(KØ[]), in(SØ[]), in(ØØ[]), ~(I), ~(L), ~(X)]",
                    familyOverloads.toString()
            );
        });
    }

    @Test
    public void testIPv4SubnetContainmentDeclaresTheValueItReturns() throws Exception {
        assertMemoryLeak(() -> {
            // the text of a subnet, and the value of a strict and of a non-strict containment of the NULL address in
            // it: the NULL address reads as 0.0.0.0, which a subnet whose network bits are zero holds, strictly
            // unless the subnet is a single host; text that spells no subnet fails the call
            final Object[][] subnets = {
                    {"0.0.0.0/0", NullValue.TRUE, NullValue.TRUE},
                    {"255.255.255.255/0", NullValue.TRUE, NullValue.TRUE},
                    {"0.0.0.0/1", NullValue.TRUE, NullValue.TRUE},
                    {"0.0.0.0/8", NullValue.TRUE, NullValue.TRUE},
                    {"0.0.0.255/24", NullValue.TRUE, NullValue.TRUE},
                    {"0.0.0.1/31", NullValue.TRUE, NullValue.TRUE},
                    {"0.0.0.0/32", NullValue.FALSE, NullValue.TRUE},
                    {"0.0.0.0", NullValue.FALSE, NullValue.TRUE},
                    {"null", NullValue.FALSE, NullValue.TRUE},
                    {"0.0.0.2/31", NullValue.FALSE, NullValue.FALSE},
                    {"0.0.0.1/32", NullValue.FALSE, NullValue.FALSE},
                    {"128.0.0.0/1", NullValue.FALSE, NullValue.FALSE},
                    {"10.0.0.0/8", NullValue.FALSE, NullValue.FALSE},
                    {"255.255.255.255", NullValue.FALSE, NullValue.FALSE},
                    {null, NullValue.FALSE, NullValue.FALSE},
                    {"0.0.0.0/33", NullValue.UNKNOWN, NullValue.UNKNOWN}
            };
            final ObjList<FunctionFactory> factories = new ObjList<>();
            factories.add(new ContainsIPv4StrFunctionFactory());
            factories.add(new ContainsIPv4VarcharFunctionFactory());
            factories.add(new NegContainsIPv4StrFunctionFactory());
            factories.add(new NegContainsIPv4VarcharFunctionFactory());
            factories.add(new ContainsEqIPv4StrFunctionFactory());
            factories.add(new ContainsEqIPv4VarcharFunctionFactory());
            factories.add(new NegContainsEqIPv4StrFunctionFactory());
            factories.add(new NegContainsEqIPv4VarcharFunctionFactory());
            final StringBuilder failures = new StringBuilder();
            for (int i = 0, n = factories.size(); i < n; i++) {
                final FunctionFactory factory = factories.getQuick(i);
                final boolean isStrict = factory.getSignature().indexOf('=') < 0;
                final int textType = subnetTextType(factory);
                for (Object[] subnet : subnets) {
                    final String text = (String) subnet[0];
                    final ConstantExpression constant = text == null
                            ? new ConstantExpression().ofNullOfType(textType, 0)
                            : textType == ColumnType.STRING
                              ? new ConstantExpression().ofString(text, 0)
                              : new ConstantExpression().ofVarchar(new Utf8String(text), 0);
                    final int nullAddressValue = (int) subnet[isStrict ? 1 : 2];
                    for (int kind = 0; kind < SUBNET_KINDS.length; kind++) {
                        for (boolean isNullAddress : new boolean[]{true, false}) {
                            final int declared;
                            if (text == null && kind != BIND_VARIABLE_SUBNET) {
                                declared = NullValue.FALSE;
                            } else if (isNullAddress && kind == CONSTANT_SUBNET) {
                                declared = nullAddressValue;
                            } else {
                                declared = NullValue.UNKNOWN;
                            }
                            // the function over a column reads text that spells no subnet as no match
                            final int returned;
                            if (!isNullAddress) {
                                returned = UNPINNED;
                            } else if (kind == COLUMN_SUBNET && nullAddressValue == NullValue.UNKNOWN) {
                                returned = NullValue.FALSE;
                            } else {
                                returned = nullAddressValue;
                            }
                            checkContainment(factory, isNullAddress, constant, kind, declared, returned, failures);
                        }
                    }
                }
                checkContainment(factory, true, new ConstantExpression().ofChar((char) 0, 0), CONSTANT_SUBNET,
                        NullValue.FALSE, NullValue.FALSE, failures);
                checkContainment(factory, true, new ConstantExpression().ofChar('0', 0), CONSTANT_SUBNET,
                        NullValue.UNKNOWN, NullValue.UNKNOWN, failures);
            }
            Assert.assertEquals("", failures.toString());
        });
    }

    @Test
    public void testIntervalSearchDeclaresTheValueItReturns() throws Exception {
        assertMemoryLeak(() -> {
            final FunctionFactory factory = new InTimestampTimestampFunctionFactory();
            // the text of an interval IN over a NULL key, the value the call declares, and whether the key matches
            final Object[][] texts = {
                    {"-9223372036854775808", NullValue.TRUE, true},
                    {"[-9223372036854775808,1]", NullValue.TRUE, true},
                    {"[$today, -9223372036854775808]", NullValue.UNKNOWN, true},
                    {"$today", NullValue.UNKNOWN, false},
                    {"2024-01", NullValue.FALSE, false},
                    {"1", NullValue.FALSE, false}
            };
            // the text of an element of an IN list that spells intervals, beside an element that is not NULL
            final Object[][] elements = {
                    {"[-9223372036854775808,1]", NullValue.TRUE, true},
                    {"[1,2]", NullValue.FALSE, false},
                    {"2024-01-[01,02]", NullValue.FALSE, false}
            };
            final StringBuilder failures = new StringBuilder();
            for (int keyType : new int[]{ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO, ColumnType.DATE}) {
                for (Object[] text : texts) {
                    final ObjList<BoundExpression> args = new ObjList<>();
                    args.add(new ColumnExpression().of(0, keyType, 0));
                    args.add(new ConstantExpression().ofString((String) text[0], 0)
                            .withIntervalSearch(IntervalSearch.parse(keyType, configuration, (String) text[0], 0)));
                    checkIntervalSearch(factory, keyType, args, (int) text[1], (boolean) text[2], failures);
                }
                for (Object[] element : elements) {
                    final LongList intervals = new LongList();
                    Assert.assertFalse(IntervalSearch.parseElement(keyType, configuration, (String) element[0], 0,
                            new ComparedInstant(), intervals, new StringSink()));
                    final ObjList<BoundExpression> args = new ObjList<>();
                    args.add(new ColumnExpression().of(0, keyType, 0));
                    args.add(new ConstantExpression().ofString((String) element[0], 0)
                            .withIntervalSearch(IntervalSearch.ofElement(keyType, intervals)));
                    args.add(keyType == ColumnType.DATE
                            ? new ConstantExpression().ofDate(3, 0)
                            : new ConstantExpression().ofTimestamp(3, keyType, 0));
                    checkIntervalSearch(factory, keyType, args, (int) element[1], (boolean) element[2], failures);
                }
            }
            Assert.assertEquals("", failures.toString());
        });
    }

    @Test
    public void testNullPropagatingFunctionsReturnNullOverNullColumns() throws Exception {
        // testEveryScalarOverloadDeclaresTheValueItReturns checks these declarations over constants only, and no
        // constant holds an array
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, arr DOUBLE[], b BINARY, v VARCHAR, s STRING)");
            execute("INSERT INTO t VALUES (1, NULL, NULL, NULL, NULL), (2, ARRAY[2.0, 1.0], rnd_bin(4, 4, 0), '{\"a\":1}', 'abc')");
            assertQuery("""
                    SELECT id, array_sort(arr) a1, array_sort(arr, true) a2, array_sort(arr, false, true) a3,
                        base64(b, 10) IS NULL b64, md5(b) IS NULL md5, sha1(b) IS NULL sha1, sha256(b) IS NULL sha256,
                        to_char(b) IS NULL hex, json_extract(v, '.a') IS NULL j, regexp_replace(s, 'a', 'b') IS NULL rs,
                        regexp_replace(v, 'a', 'b') IS NULL rv, regexp_replace(v, '^(.*)$', '$1') IS NULL rg
                    FROM t
                    ORDER BY id
                    """)
                    .expectSize()
                    .returns("""
                            id\ta1\ta2\ta3\tb64\tmd5\tsha1\tsha256\thex\tj\trs\trv\trg
                            1\tnull\tnull\tnull\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue\ttrue
                            2\t[1.0,2.0]\t[2.0,1.0]\t[1.0,2.0]\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse
                            """);
        });
    }

    @Test
    public void testNullExtendedRowsRejectedAsTheFunctionRejectsThem() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder unsound = new StringBuilder();
            final TreeSet<String> kept = new TreeSet<>();
            final TreeSet<String> booleanOverloads = new TreeSet<>();
            final ObjList<BoundExpression> args = new ObjList<>();
            final IntList values = new IntList();
            final ObjList<Function> functions = new ObjList<>();
            final ObjList<Function> nulls = new ObjList<>();
            final IntList positions = new IntList();
            final StringBuilder shapeText = new StringBuilder();
            int rejected = 0;
            final ObjList<Shape> shapes = shapes(overloads());
            for (int i = 0, n = shapes.size(); i < n; i++) {
                final Shape shape = shapes.getQuick(i);
                final FunctionFactory factory = shape.overload().getFactory();
                final IntList parameterTypes = shape.parameterTypes();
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
                                if (columnType == ColumnType.UNDEFINED || FunctionFactoryDescriptor.isConstant(parameterType) || a >= shape.firstElement()) {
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
                            values.add(valueAsParameter(argument, parameterType, a >= shape.firstElement()));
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
            Assert.assertEquals("", unsound.toString());
            Assert.assertTrue(String.valueOf(booleanOverloads.size()), booleanOverloads.size() > 240);
            Assert.assertTrue(String.valueOf(rejected), rejected > 1000);
            // the overloads whose function rejects a NULL-extended row that the declaration keeps:
            // - a NULL-extended BYTE, SHORT or CHAR column reads as zero, which NullValue does not tell apart from
            //   another value that is not NULL: =(BB), =(EE), cast(Bt), cast(Et), in(Av), and the CHAR
            //   column side of =(AK), =(AS), =(AL), =(KA), =(SA), =(LA)
            // - text that is not NULL parses to the NULL of GEOHASH, LONG256 or UUID, such as the empty text and the
            //   text of the NULL LONG256, which NullValue reads as unknown: =(GS), =(HS), =(ZS), their swaps, and the
            //   negations of =(GS) and =(HS)
            // - empty text read as a CHAR is the character zero, as which NullValue does not read it: !=(AA), <>(AA)
            // - text that does not parse as a number compares unequal to a NULL INT, while NullValue reads its value
            //   as unknown: =(Is), =(sI)
            // - or() over the NULL literal folds to the NULL constant, which reads as false only in a filter
            // - cancel_query() is administrative
            Assert.assertEquals(
                    "[!=(AA), !=(AK), !=(AS), !=(BB), !=(EE), !=(GS), !=(HS), !=(KA), !=(SA), !=(SG), !=(SH), "
                            + "<>(AA), <>(AK), <>(AS), <>(BB), <>(EE), <>(GS), <>(HS), <>(KA), <>(SA), <>(SG), "
                            + "<>(SH), =(AK), =(AL), =(AS), =(BB), =(EE), =(GS), =(HS), =(Is), =(KA), =(LA), "
                            + "=(SA), =(SG), =(SH), =(SZ), =(ZS), =(sI), cancel_query(L), cast(Bt), "
                            + "cast(Et), in(Av), or(TT)]",
                    kept.toString()
            );
        });
    }

    @Test
    public void testSymbolLongComparisonDeclaresTheValueItReturns() throws Exception {
        assertMemoryLeak(() -> {
            // = compares a symbol with the decimal text of a LONG, and a NULL LONG with a NULL symbol alone: no symbol
            // equals a NULL LONG or INT, not even one that spells the NULL of LONG, in any form
            final String[] texts = {
                    "-9223372036854775808", "-9223372036854775808L", "-9_223_372_036_854_775_808",
                    "-9223372036854775807", "-2147483648", "7", "abc", ""
            };
            final StringBuilder failures = new StringBuilder();
            final TreeSet<String> checked = new TreeSet<>();
            final ObjList<FunctionFactoryDescriptor> overloads = overloads();
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactory factory = overloads.getQuick(i).getFactory();
                final String signature = factory.getSignature();
                final int symbolIndex = signature.endsWith("(KL)") ? 0 : signature.endsWith("(LK)") ? 1 : -1;
                if (symbolIndex < 0) {
                    continue;
                }
                checked.add(signature);
                final boolean isEquality = signature.startsWith("=");
                for (int columnType : new int[]{ColumnType.LONG, ColumnType.INT}) {
                    for (String text : texts) {
                        checkSymbolLong(factory, symbolIndex, new ConstantExpression().ofSymbol(text, 0), columnType,
                                isEquality ? NullValue.FALSE : NullValue.TRUE, failures);
                    }
                    checkSymbolLong(factory, symbolIndex, new ConstantExpression().ofNullOfType(ColumnType.SYMBOL, 0),
                            columnType, isEquality ? NullValue.TRUE : NullValue.FALSE, failures);
                }
            }
            Assert.assertEquals("", failures.toString());
            Assert.assertEquals("[!=(KL), !=(LK), <>(KL), <>(LK), =(KL), =(LK)]", checked.toString());
        });
    }

    /**
     * Checks the value an IPv4 containment over an address and the text of a subnet declares against
     * {@code declared}, and the value the function it builds returns against {@code returned}, unless that is
     * {@link #UNPINNED}, with {@link NullValue#UNKNOWN} for a call that the text fails; a declared boolean must be the
     * value the function returns. The address is a column on the row that holds NULL in it, or the constant 10.0.0.1,
     * and the subnet the {@code kind} of argument {@link #SUBNET_KINDS} names, with the text of the constant.
     */
    private static void checkContainment(
            FunctionFactory factory,
            boolean isNullAddress,
            ConstantExpression text,
            int kind,
            int declared,
            int returned,
            StringBuilder failures
    ) throws SqlException {
        final int textType = subnetTextType(factory);
        final ConstantExpression address = new ConstantExpression().ofIPv4(0x0a00_0001, 0);
        final BoundExpression textArg;
        final int textValue;
        final Function textFunction;
        switch (kind) {
            case CONSTANT_SUBNET -> {
                textArg = text;
                textValue = NullValue.ofArgument(text, NullValue.of(text), textType);
                textFunction = FunctionInstantiator.constantFunction(text);
            }
            case COLUMN_SUBNET -> {
                textArg = new ColumnExpression().of(1, textType, 0);
                textValue = text.isNull() ? NullValue.NULL : NullValue.NOT_NULL;
                textFunction = FunctionInstantiator.createColumnFunction(0, 1, textType, true);
            }
            default -> {
                bindVariableService.clear();
                if (textType == ColumnType.STRING) {
                    bindVariableService.setStr(0, text.getStr());
                } else {
                    bindVariableService.setVarchar(0, text.getVarcharValue());
                }
                textArg = new BindVariableExpression().of("$1", textType, BoundExpression.RUNTIME_CONSTANT, 0);
                textValue = NullValue.UNKNOWN;
                textFunction = new IndexedParameterLinkFunction(0, textType, 0);
            }
        }
        final BoundExpression addressArg = isNullAddress ? new ColumnExpression().of(0, ColumnType.IPv4, 0) : address;
        final int addressValue = isNullAddress ? NullValue.NULL : NullValue.of(address);
        final Function addressFunction = isNullAddress
                ? FunctionInstantiator.createColumnFunction(0, 0, ColumnType.IPv4, true)
                : FunctionInstantiator.constantFunction(address);
        final boolean isTextFirst = factory.getSignature().startsWith(">>");
        final ObjList<BoundExpression> args = new ObjList<>();
        args.add(isTextFirst ? textArg : addressArg);
        args.add(isTextFirst ? addressArg : textArg);
        final IntList values = new IntList();
        values.add(isTextFirst ? textValue : addressValue);
        values.add(isTextFirst ? addressValue : textValue);
        final int actualDeclared = factory.getNullArgumentValue(args, values);
        final ObjList<Function> functions = new ObjList<>();
        functions.add(isTextFirst ? textFunction : addressFunction);
        functions.add(isTextFirst ? addressFunction : textFunction);
        final IntList positions = new IntList();
        positions.add(0);
        positions.add(0);
        final ObjList<Function> row = new ObjList<>();
        row.add(Constants.getNullConstant(ColumnType.IPv4));
        row.add(FunctionInstantiator.constantFunction(text));
        int actual;
        Function function = null;
        try (VirtualRecord record = new VirtualRecord(row)) {
            function = factory.newInstance(0, functions, positions, configuration, sqlExecutionContext);
            function.init(EMPTY_SYMBOL_TABLES, sqlExecutionContext);
            actual = function.getBool(record) ? NullValue.TRUE : NullValue.FALSE;
        } catch (SqlException e) {
            actual = NullValue.UNKNOWN;
        } finally {
            Misc.free(function);
            Misc.freeObjList(functions);
        }
        final boolean isUnsound = actualDeclared == NullValue.FALSE && actual == NullValue.TRUE
                || actualDeclared == NullValue.TRUE && actual == NullValue.FALSE;
        if (actualDeclared != declared || (returned != UNPINNED && actual != returned) || isUnsound) {
            failures.append(factory.getSignature()).append(' ').append(SUBNET_KINDS[kind]).append(' ')
                    .append(text.isNull() ? "NULL" : "'" + text.getStr() + "'").append(" over ")
                    .append(isNullAddress ? "NULL" : "10.0.0.1").append(": declares ").append(actualDeclared)
                    .append(", returns ").append(actual).append('\n');
        }
    }

    /**
     * Checks the value an interval IN over a NULL key column declares, as the optimiser reads its arguments, see
     * {@link #valueAsParameter}, and the value the function it builds returns on the row that holds NULL in the key.
     */
    private static void checkIntervalSearch(
            FunctionFactory factory,
            int keyType,
            ObjList<BoundExpression> args,
            int expectedDeclared,
            boolean expectedMatch,
            StringBuilder failures
    ) throws SqlException {
        final IntList values = new IntList();
        values.add(valueAsParameter(args.getQuick(0), ColumnType.TIMESTAMP, false));
        for (int i = 1, n = args.size(); i < n; i++) {
            values.add(valueAsParameter(args.getQuick(i), args.getQuick(i).getDataType(), true));
        }
        final int declared = factory.getNullArgumentValue(args, values);
        final ObjList<Function> functions = new ObjList<>();
        final IntList positions = new IntList();
        final ObjList<Function> nulls = new ObjList<>();
        nulls.add(Constants.getNullConstant(keyType));
        functions.add(FunctionInstantiator.createColumnFunction(0, 0, keyType, true));
        positions.add(0);
        for (int i = 1, n = args.size(); i < n; i++) {
            functions.add(FunctionInstantiator.constantFunction((ConstantExpression) args.getQuick(i)));
            positions.add(0);
        }
        Function function = null;
        final boolean isMatch;
        try (VirtualRecord row = new VirtualRecord(nulls)) {
            function = factory.newInstance(0, functions, positions, configuration, sqlExecutionContext);
            function.init(EMPTY_SYMBOL_TABLES, sqlExecutionContext);
            isMatch = function.getBool(row);
        } finally {
            Misc.free(function);
            Misc.freeObjList(functions);
        }
        if (declared != expectedDeclared || isMatch != expectedMatch) {
            failures.append(ColumnType.nameOf(keyType)).append(" in '").append(((ConstantExpression) args.getQuick(1)).getText())
                    .append("': declares ").append(declared).append(", returns ").append(isMatch).append('\n');
        }
    }

    /**
     * Checks the value a comparison of a SYMBOL with a LONG declares over a symbol constant, the argument at
     * {@code symbolIndex}, and a column of {@code columnType} on the row that holds NULL in it, as the optimiser reads
     * its arguments, see {@link #valueAsParameter}, and the value the function it builds returns on that row, against
     * {@code expected}.
     */
    private static void checkSymbolLong(
            FunctionFactory factory,
            int symbolIndex,
            ConstantExpression symbol,
            int columnType,
            int expected,
            StringBuilder failures
    ) throws SqlException {
        final ColumnExpression column = new ColumnExpression().of(0, columnType, 0);
        final ObjList<BoundExpression> args = new ObjList<>();
        final IntList values = new IntList();
        final ObjList<Function> functions = new ObjList<>();
        final IntList positions = new IntList();
        for (int a = 0; a < 2; a++) {
            if (a == symbolIndex) {
                args.add(symbol);
                values.add(valueAsParameter(symbol, ColumnType.SYMBOL, false));
                functions.add(FunctionInstantiator.constantFunction(symbol));
            } else {
                args.add(column);
                values.add(valueAsParameter(column, ColumnType.LONG, false));
                functions.add(FunctionInstantiator.createColumnFunction(0, 0, columnType, true));
            }
            positions.add(0);
        }
        final int declared = factory.getNullArgumentValue(args, values);
        final ObjList<Function> nulls = new ObjList<>();
        nulls.add(Constants.getNullConstant(columnType));
        Function function = null;
        final boolean isTrue;
        try (VirtualRecord row = new VirtualRecord(nulls)) {
            function = factory.newInstance(0, functions, positions, configuration, sqlExecutionContext);
            function.init(EMPTY_SYMBOL_TABLES, sqlExecutionContext);
            isTrue = function.getBool(row);
        } finally {
            Misc.free(function);
            Misc.freeObjList(functions);
        }
        if (declared != expected || isTrue != (expected == NullValue.TRUE)) {
            failures.append(factory.getSignature()).append(' ')
                    .append(symbol.isNull() ? "NULL" : "'" + symbol.getStr() + "'").append(" over NULL ")
                    .append(ColumnType.nameOf(columnType)).append(": declares ").append(declared)
                    .append(", returns ").append(isTrue).append('\n');
        }
    }

    /**
     * The type of a NULL-extended column that fills the parameter: the type of its samples, see {@link #sampleType},
     * as no column holds an INTERVAL.
     */
    private static int columnType(int typeWithFlags) {
        final int type = sampleType(typeWithFlags);
        return ColumnType.isInterval(type) ? ColumnType.UNDEFINED : type;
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

    /**
     * Whether the overload builds a scalar function of one to three parameters, the functions the audits build.
     */
    private static boolean isScalar(FunctionFactoryDescriptor overload) {
        final FunctionFactory factory = overload.getFactory();
        final int sigCount = overload.getSigArgCount();
        return !factory.isGroupBy() && !factory.isWindow() && !factory.isCursor() && sigCount > 0 && sigCount <= 3;
    }

    /**
     * Whether text fills the parameter, which converts it to its type.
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

    private static ObjList<FunctionFactoryDescriptor> overloads() {
        final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = engine.getFunctionFactoryCache().getFactories();
        final ObjList<CharSequence> names = factories.keys();
        final ObjList<FunctionFactoryDescriptor> overloads = new ObjList<>();
        for (int i = 0, n = names.size(); i < n; i++) {
            overloads.addAll(factories.get(names.getQuick(i)));
        }
        return overloads;
    }

    /**
     * A constant of the parameter type: a value that is not NULL, the text for a text type, in state 0, the NULL of the
     * type in state 1, and the NULL literal in state 2; null for a parameter no constant of a fixed type fills, and for
     * an array, which no constant holds.
     */
    private static ConstantExpression sample(int typeWithFlags, int state, String text) {
        final int type = sampleType(typeWithFlags);
        if (type == ColumnType.UNDEFINED || ColumnType.isArray(type)) {
            return null;
        }
        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        final ConstantExpression constant = new ConstantExpression();
        if (state == 2) {
            // the NULL literal reads as false or zero through a type without a NULL; any other type reads it as
            // its own NULL, state 1
            return ColumnType.isNoNullSentinelFixedType(tag) ? constant.ofNull(0) : null;
        }
        if (state == 1) {
            return constant.ofNullOfType(type, 0);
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
     * The type of the samples of the parameter: a one-dimensional array of its element type for an array, the
     * TIMESTAMP and the INTERVAL of microseconds, a GEOHASH of 20 bits and a DECIMAL(10, 2); UNDEFINED for a parameter
     * no sample fills, an array of an element type no column holds for one.
     */
    private static int sampleType(int typeWithFlags) {
        final short tag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        if (FunctionFactoryDescriptor.isArray(typeWithFlags)) {
            return ColumnType.isSupportedArrayElementType(tag) ? ColumnType.encodeArrayType(tag, 1) : ColumnType.UNDEFINED;
        }
        return switch (tag) {
            case ColumnType.TIMESTAMP -> ColumnType.TIMESTAMP_MICRO;
            case ColumnType.GEOHASH -> ColumnType.getGeoHashTypeWithBits(20);
            case ColumnType.DECIMAL -> ColumnType.getDecimalType(10, 2);
            case ColumnType.INTERVAL -> ColumnType.INTERVAL_TIMESTAMP_MICRO;
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.STRING,
                 ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                 ColumnType.DOUBLE, ColumnType.DATE, ColumnType.IPv4, ColumnType.UUID, ColumnType.LONG128,
                 ColumnType.LONG256, ColumnType.BINARY -> tag;
            default -> ColumnType.UNDEFINED;
        };
    }

    /**
     * The shapes of the calls of the scalar overloads, see {@link #isScalar}: a variadic list takes one or two elements
     * of the type of the first parameter, a SYMBOL's as text.
     */
    private static ObjList<Shape> shapes(ObjList<FunctionFactoryDescriptor> overloads) {
        final ObjList<Shape> shapes = new ObjList<>();
        for (int i = 0, n = overloads.size(); i < n; i++) {
            final FunctionFactoryDescriptor overload = overloads.getQuick(i);
            if (!isScalar(overload)) {
                continue;
            }
            final int sigCount = overload.getSigArgCount();
            final boolean isVariadic = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(sigCount - 1)) == ColumnType.VAR_ARG;
            if (isVariadic && sigCount == 1) {
                // a list without a first argument: no NULL value is declared for one
                continue;
            }
            final int fixed = isVariadic ? sigCount - 1 : sigCount;
            for (int shape = 0, count = isVariadic ? 2 : 1; shape < count; shape++) {
                final IntList parameterTypes = new IntList();
                for (int a = 0; a < fixed; a++) {
                    parameterTypes.add(overload.getArgTypeWithFlags(a));
                }
                if (isVariadic) {
                    final int first = parameterTypes.getQuick(0);
                    final int element = FunctionFactoryDescriptor.toTypeTag(first) == ColumnType.SYMBOL ? ColumnType.STRING : first;
                    for (int e = 0; e <= shape; e++) {
                        parameterTypes.add(element);
                    }
                }
                shapes.add(new Shape(overload, parameterTypes, fixed));
            }
        }
        return shapes;
    }

    /**
     * The type of the text of the subnet an IPv4 containment of the factory takes.
     */
    private static int subnetTextType(FunctionFactory factory) {
        return factory.getSignature().indexOf('Ø') < 0 ? ColumnType.STRING : ColumnType.VARCHAR;
    }

    /**
     * The signatures, with argument values, that declare a value but build over no sample text.
     */
    private static String unbuilt(TreeSet<String> declared, TreeSet<String> built) {
        final TreeSet<String> unbuilt = new TreeSet<>(declared);
        unbuilt.removeAll(built);
        return unbuilt.isEmpty() ? "" : unbuilt.toString();
    }

    /**
     * The value of an argument of a call over a NULL-extended row as the parameter of {@code typeWithFlags} reads it,
     * see {@link NullValue#ofArgument}: an element of a variadic list and an array read as their own type, as the
     * optimiser reads them.
     */
    private static int valueAsParameter(BoundExpression argument, int typeWithFlags, boolean isElement) {
        final int value = argument instanceof ColumnExpression column
                ? NullValue.ofNullColumn(column.getDataType())
                : NullValue.of((ConstantExpression) argument);
        final int parameterType = isElement || FunctionFactoryDescriptor.isArray(typeWithFlags)
                ? argument.getDataType()
                : FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
        return NullValue.ofArgument(argument, value, parameterType);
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

    private static String[] withSentinelTexts(String... texts) {
        final String[] all = new String[texts.length + SENTINEL_TEXTS.length];
        System.arraycopy(texts, 0, all, 0, texts.length);
        System.arraycopy(SENTINEL_TEXTS, 0, all, texts.length, SENTINEL_TEXTS.length);
        return all;
    }

    /**
     * A shape of a call of the overload: the types of its parameters, of which those from {@code firstElement} on are
     * the elements of a variadic list.
     */
    private record Shape(FunctionFactoryDescriptor overload, IntList parameterTypes, int firstElement) {
    }
}
