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

package io.questdb.test.griffin.engine.functions;

import io.questdb.PropertyKey;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkSPI;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.FunctionExtension;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TypeConstant;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.BinFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.ByteFunction;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.DateFunction;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.FloatFunction;
import io.questdb.griffin.engine.functions.GeoShortFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.IntervalFunction;
import io.questdb.griffin.engine.functions.Long128Function;
import io.questdb.griffin.engine.functions.Long256Function;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.ShortFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UuidFunction;
import io.questdb.griffin.engine.functions.columns.ArrayColumn;
import io.questdb.griffin.engine.functions.columns.CharColumn;
import io.questdb.griffin.engine.functions.columns.DecimalColumn;
import io.questdb.griffin.engine.functions.columns.IPv4Column;
import io.questdb.griffin.engine.functions.columns.RecordColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.Decimal64Constant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.GeoShortConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.IntervalConstant;
import io.questdb.griffin.engine.functions.constants.Long128Constant;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.table.ReadParquetFunctionFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.CharSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.Closeable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Checks every registered function factory against the argument closing rule of
 * {@link FunctionFactory#newInstance}. Each argument is a probe that counts the calls to its
 * {@link Function#close()}. When newInstance() throws or returns NULL, the test closes what args
 * holds, as FunctionParser does. When it returns a function, the test closes that function. Either
 * way, every probe must then be closed exactly once.
 * <p>
 * Before newInstance(), the test calls {@link FunctionFactory#resolveResultType} and
 * {@link FunctionFactory#bindCall} with corresponding bound arguments, as the binder does, and
 * checks that neither mutates the argument list or positions.
 * <p>
 * Before it closes a returned function, the test calls its {@link Function#init} and then its
 * {@link Function#cursorClosed()}. Each must reach every non-constant probe that the function keeps,
 * that is, every one still open when newInstance() returns: such an argument may build cursor state
 * in init(), which it needs before it can be evaluated, and cursorClosed() releases that state. A
 * constant keeps no cursor state, and the arguments of a {@link CursorFunction} belong to its
 * factory, whose cursor initializes them. The probes skip the state that some functions read in
 * their own init(), such as a symbol table, so a combination whose init() throws is not checked
 * against the init() rule.
 * <p>
 * Each argument is tried as a column, as a runtime constant such as a bind variable, as a constant
 * with a value, as a NULL constant of its type, and as the NULL literal, which FunctionParser passes
 * to a parameter of any type. A window function is tried with and without ORDER BY and PARTITION BY.
 * <p>
 * Every checked signature must return a function for at least one combination of arguments, so
 * that the rule is checked on it, unless {@link #NEVER_RETURNING_SIGNATURES} names it.
 */
public class FunctionFactoryArgumentClosingTest extends AbstractCairoTest {
    private static final String ALTERED_BY_BIND_CHECK = "resolveResultType() or bindCall() replaces or moves an argument";
    private static final String CLOSED_ON_THROW = "closes an argument that it leaves in args, and fails";
    private static final String CLOSED_TWICE = "closes an argument more than once";
    private static final String CLOSE_THROWS = "the returned function throws from close()";
    private static final String CURSOR_CLOSED_THROWS = "the returned function throws from cursorClosed()";
    private static final String CURSOR_CLOSED_UNREACHED = "keeps an argument that its cursorClosed() does not reach";
    private static final String DROPPED_COLUMN = "drops a non-constant argument";
    private static final String DROPPED_CONSTANT = "drops a constant argument";
    private static final String DROPPED_ON_THROW = "takes an argument out of args without closing it, and fails";
    private static final String INIT_UNREACHED = "keeps an argument that its init() does not reach";
    private static final int MAX_COMBINATIONS = 4096;
    private static final String NEVER_RETURNS = "throws for every combination of arguments";
    // the probes answer init() themselves, so the functions under test find no symbol tables
    private static final SymbolTableSource NO_SYMBOL_TABLES = new SymbolTableSource() {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }
    };
    // signature -> why it throws for every combination of the probes
    private static final Map<String, String> NEVER_RETURNING_SIGNATURES = Map.of(
            "test_worker_clone(TD)", "it builds only in dev mode, on a thread a test armed"
    );
    private static final String STALE_EXEMPTION = "returns a function, but NEVER_RETURNING_SIGNATURES names it";
    // grouping() and grouping_id() keep their arguments only to print them in the plan, and read
    // their value from the grouping set of the row, so they never evaluate the arguments
    private static final Set<String> UNEVALUATED_ARGUMENT_SIGNATURES = Set.of("grouping(V)", "grouping_id(V)");
    private static final int[] VAR_ARG_TYPES = {
            ColumnType.INT,
            ColumnType.LONG,
            ColumnType.DOUBLE,
            ColumnType.STRING,
            ColumnType.VARCHAR,
            ColumnType.SYMBOL,
            ColumnType.TIMESTAMP,
            ColumnType.BOOLEAN,
            ColumnType.CHAR,
            ColumnType.GEOHASH,
            ColumnType.encodeArrayType(ColumnType.DOUBLE, 1)
    };
    private final IntList argPositions = new IntList();
    private final ObjList<Function> args = new ObjList<>();
    private final ObjList<BoundExpression> boundArgs = new ObjList<>();
    private final ObjList<BoundExpression> builtBoundArgs = new ObjList<>();
    private final ObjectPool<ConstantExpression> constantPool = new ObjectPool<>(ConstantExpression.FACTORY, 8);
    private final Decimal128 decimal128 = new Decimal128();
    private final Decimal256 decimal256 = new Decimal256();
    private final IntList scratchArgTypes = new IntList();
    private final BindCallContext bindCallContext = new BindCallContext() {
        @Override
        public SqlExecutionContext getExecutionContext() {
            return sqlExecutionContext;
        }

        @Override
        public IntList getScratchArgTypes() {
            return scratchArgTypes;
        }

        @Override
        public boolean hasEqualityOverload(int leftType, int rightType) {
            final ObjList<FunctionFactoryDescriptor> overloads = engine.getFunctionFactoryCache().getOverloadList("=");
            if (overloads == null) {
                return false;
            }
            final short leftTag = ColumnType.tagOf(leftType);
            final short rightTag = ColumnType.tagOf(rightType);
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                if (overload.getSigArgCount() == 2
                        && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0)) == leftTag
                        && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(1)) == rightTag) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean isSymbolTableStatic(BoundExpression expression) {
            return false;
        }

        @Override
        public ConstantExpression nextConstant() {
            return constantPool.next();
        }
    };
    private final ArrayColumnTypes partitionByKeyTypes = new ArrayColumnTypes().add(ColumnType.INT);
    private final RecordSink partitionBySink = new RecordSink() {
        @Override
        public void copy(Record r, RecordSinkSPI w) {
        }

        @Override
        public void setFunctions(ObjList<Function> keyFunctions) {
        }
    };
    private final ObjList<Probe> probes = new ObjList<>();
    // kind -> "signature [factory]" -> "argument N" or "close()" -> example call
    private final Map<String, Map<String, Map<String, String>>> violations = new TreeMap<>();
    private int checkedSignatures;
    private int coveredSignatures;
    // the first error of the signature being checked, for the report of a signature that never returns
    private String firstError;
    private boolean isSignatureCovered;
    private boolean isWindowOrdered;
    private boolean isWindowPartitioned;
    private int skippedSignatures;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        // glob() and import_files() need the copy root
        inputRoot = TestUtils.unchecked(() -> temp.newFolder("copy_root").getAbsolutePath());
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_ROOT, inputRoot);
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testFactoriesCloseArgumentsTheyDrop() throws Exception {
        assertMemoryLeak(() -> {
            // the table functions find this table under the name of a STRING probe
            execute("CREATE TABLE bbb (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");

            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            engine.getFunctionFactoryCache().getFactories().forEach((name, list) -> descriptors.addAll(list));
            for (int i = 0, n = descriptors.size(); i < n; i++) {
                checkFactory(descriptors.getQuick(i));
            }

            final StringBuilder report = new StringBuilder();
            report.append("checked ").append(checkedSignatures).append(" signatures, ")
                    .append(coveredSignatures).append(" returned a function at least once, ")
                    .append(skippedSignatures).append(" skipped\n");
            for (Map.Entry<String, Map<String, Map<String, String>>> kind : violations.entrySet()) {
                report.append('\n').append(kind.getKey()).append(": ").append(kind.getValue().size()).append(" signatures\n");
                for (Map.Entry<String, Map<String, String>> factory : kind.getValue().entrySet()) {
                    report.append("  ").append(factory.getKey()).append('\n');
                    for (Map.Entry<String, String> arg : factory.getValue().entrySet()) {
                        report.append("    ").append(arg.getKey()).append(", e.g. ").append(arg.getValue()).append('\n');
                    }
                }
            }
            System.out.println(report);
            if (!violations.isEmpty()) {
                Assert.fail(report.toString());
            }
        });
    }

    private static Function arrayColumn(Probe p, int arrayType) {
        return new ArrayColumn(1, arrayType) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }

            @Override
            public boolean isRuntimeConstant() {
                return p.isRuntimeConstant;
            }
        };
    }

    // the probe owns the array and frees it after the check
    private static Function arrayConstant(Probe p, ArrayConstant array) {
        p.own(array);
        return new ArrayFunction() {
            {
                this.type = array.getType();
            }

            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }

            @Override
            public ArrayView getArray(Record rec) {
                return array.getArray(rec);
            }

            @Override
            public boolean isConstant() {
                return true;
            }
        };
    }

    private static Function binFunction(Probe p, boolean isConstant) {
        return new BinFunction() {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }

            @Override
            public BinarySequence getBin(Record rec) {
                return null;
            }

            @Override
            public long getBinLen(Record rec) {
                return -1;
            }

            @Override
            public boolean isConstant() {
                return isConstant;
            }

            @Override
            public boolean isNullConstant() {
                return isConstant;
            }

            @Override
            public boolean isRuntimeConstant() {
                return p.isRuntimeConstant;
            }
        };
    }

    private static Function booleanConstant(Probe p, boolean value) {
        return new BooleanFunction() {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }

            @Override
            public boolean getBool(Record rec) {
                return value;
            }

            @Override
            public boolean isConstant() {
                return true;
            }
        };
    }

    private static Function charConstant(Probe p, char value) {
        return new CharConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Variant column(ProbeMaker maker) {
        return new Variant("column", false, false, maker);
    }

    private static Variant columnOf(short typeTag) {
        final Variant column = typedVariantsOf(typeTag, false).getQuick(0);
        assert !column.isConstant;
        return column;
    }

    private static int combinations(ObjList<ObjList<Variant>> slots) {
        int combinations = 1;
        for (int i = 0, n = slots.size(); i < n; i++) {
            combinations *= slots.getQuick(i).size();
        }
        return combinations;
    }

    private static Variant constant(String label, ProbeMaker maker) {
        return new Variant(label, true, false, maker);
    }

    // Arguments the generated probes cannot form: constants of a specific value, var-arg lists of
    // mixed types, and the INT parameter that rnd_ipv4() reads as a subnet string.
    private static ObjList<ObjList<Variant>> customSlots(String signature) {
        return switch (signature) {
            case "array_build(lV)" -> slotsOf(
                    one(constant("1", p -> longConstant(p, 1))),
                    one(constant("3", p -> intConstant(p, 3))),
                    one(constant("1.0", p -> doubleConstant(p, 1)))
            );
            case "avg(DSD)" -> slotsOf(
                    variantsOf(ColumnType.DOUBLE, false),
                    one(constant("'period'", p -> strConstant(p, "period"))),
                    one(constant("2.0", p -> doubleConstant(p, 2)))
            );
            case "avg(DSDD)" -> slotsOf(
                    variantsOf(ColumnType.DOUBLE, false),
                    one(constant("'period'", p -> strConstant(p, "period"))),
                    one(constant("2.0", p -> doubleConstant(p, 2))),
                    variantsOf(ColumnType.DOUBLE, false)
            );
            // the cast of the NULL branch closes it, then the SYMBOL branch fails: SYMBOL, STRING and
            // IPv4 branches have the common type IPv4, which SYMBOL has no cast to
            case "case(V)" -> slotsOf(
                    one(columnOf(ColumnType.BOOLEAN)),
                    one(constant("NULL", FunctionFactoryArgumentClosingTest::nullLiteral)),
                    one(columnOf(ColumnType.BOOLEAN)),
                    one(columnOf(ColumnType.SYMBOL)),
                    one(columnOf(ColumnType.BOOLEAN)),
                    one(columnOf(ColumnType.STRING)),
                    one(columnOf(ColumnType.BOOLEAN)),
                    one(columnOf(ColumnType.IPv4))
            );
            case "hydrate_table_metadata(V)" -> slotsOf(one(constant("'bbb'", p -> strConstant(p, "bbb"))));
            case "lttb(NDLs)" -> slotsOf(
                    variantsOf(ColumnType.TIMESTAMP, false),
                    variantsOf(ColumnType.DOUBLE, false),
                    one(constant("4", p -> longConstant(p, 4))),
                    one(constant("'1h'", p -> strConstant(p, "1h")))
            );
            case "rnd_ipv4(ii)" -> slotsOf(
                    one(constant("'1.1.1.1/24'", p -> strConstant(p, "1.1.1.1/24"))),
                    one(constant("0", p -> intConstant(p, 0)))
            );
            case "rnd_symbol_weighted(V)" -> slotsOf(
                    one(constant("'a'", p -> strConstant(p, "a"))),
                    one(constant("1.5", p -> doubleConstant(p, 1.5))),
                    one(constant("'b'", p -> strConstant(p, "b"))),
                    one(constant("2.5", p -> doubleConstant(p, 2.5)))
            );
            case "rnd_symbol_zipf(V)" -> slotsOf(
                    one(constant("'a'", p -> strConstant(p, "a"))),
                    one(constant("'b'", p -> strConstant(p, "b"))),
                    one(constant("1.5", p -> doubleConstant(p, 1.5)))
            );
            // the cast of the CHAR ELSE to STRING, the common type, closes the ELSE; then a repeated
            // key fails with "duplicate branch", and a distinct key succeeds
            case "switch(V)" -> {
                final ObjList<Variant> secondKey = one(constant("1", p -> intConstant(p, 1)));
                secondKey.add(constant("2", p -> intConstant(p, 2)));
                yield slotsOf(
                        one(columnOf(ColumnType.INT)),
                        one(constant("1", p -> intConstant(p, 1))),
                        one(constant("'aa'", p -> strConstant(p, "aa"))),
                        secondKey,
                        one(constant("'bb'", p -> strConstant(p, "bb"))),
                        one(constant("'c'", p -> charConstant(p, 'c')))
                );
            }
            default -> null;
        };
    }

    private static Function dateConstant(Probe p, long value) {
        return new DateConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function decimal64Constant(Probe p, long value, int type) {
        return new Decimal64Constant(value, type) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function doubleConstant(Probe p, double value) {
        return new DoubleConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static String factoryName(FunctionFactory factory) {
        return factory.getSignature() + " [" + factory.getClass().getSimpleName() + "]";
    }

    private static Function floatConstant(Probe p, float value) {
        return new FloatConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function geoShortConstant(Probe p, short value, int type) {
        return new GeoShortConstant(value, type) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function intConstant(Probe p, int value) {
        return new IntConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function intervalConstant(Probe p, long lo, long hi) {
        return new IntervalConstant(lo, hi, ColumnType.INTERVAL_TIMESTAMP_MICRO) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function ipv4Constant(Probe p, int value) {
        return new IPv4Constant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function long128Constant(Probe p, long lo, long hi) {
        return new Long128Constant(lo, hi) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function long256Constant(Probe p, long l0, long l1, long l2, long l3) {
        return new Long256Constant(l0, l1, l2, l3) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function longConstant(Probe p, long value) {
        return new LongConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function nullArray(Probe p, int arrayType) {
        return new ArrayFunction() {
            {
                this.type = arrayType;
            }

            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }

            @Override
            public ArrayView getArray(Record rec) {
                return ArrayConstant.NULL;
            }

            @Override
            public boolean isConstant() {
                return true;
            }
        };
    }

    // NullConstant is final, so the probe is a proxy that answers like NullConstant.NULL
    private static Function nullLiteral(Probe p) {
        return (Function) Proxy.newProxyInstance(
                Function.class.getClassLoader(),
                new Class<?>[]{ConstantFunction.class, FunctionExtension.class},
                (proxy, method, methodArgs) -> {
                    if ("close".equals(method.getName()) && method.getParameterCount() == 0) {
                        p.onClose();
                        return null;
                    }
                    if ("cursorClosed".equals(method.getName()) && method.getParameterCount() == 0) {
                        p.onCursorClosed();
                        return null;
                    }
                    if ("init".equals(method.getName()) && method.getParameterCount() == 2) {
                        p.onInit();
                        return null;
                    }
                    try {
                        return method.invoke(NullConstant.NULL, methodArgs);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }
        );
    }

    private static ObjList<Variant> one(Variant variant) {
        final ObjList<Variant> variants = new ObjList<>();
        variants.add(variant);
        return variants;
    }

    // the first two variants and the last two, which are the NULL constants for types that have one
    private static ObjList<Variant> reduced(ObjList<Variant> variants) {
        if (variants.size() <= 4) {
            return variants;
        }
        final ObjList<Variant> reduced = new ObjList<>();
        reduced.add(variants.getQuick(0));
        reduced.add(variants.getQuick(1));
        reduced.add(variants.getQuick(variants.size() - 2));
        reduced.add(variants.getLast());
        return reduced;
    }

    @SafeVarargs
    private static ObjList<ObjList<Variant>> slotsOf(ObjList<Variant>... slotVariants) {
        final ObjList<ObjList<Variant>> slots = new ObjList<>();
        for (ObjList<Variant> variants : slotVariants) {
            slots.add(variants);
        }
        return slots;
    }

    private static Function strConstant(Probe p, String value) {
        return new StrConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function symbolConstant(Probe p, String value, int index) {
        return new SymbolConstant(value, index) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function timestampConstant(Probe p, long value) {
        return new TimestampConstant(value, ColumnType.TIMESTAMP_MICRO) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static ObjList<Variant> typedVariantsOf(short typeTag, boolean isArray) {
        final ObjList<Variant> v = new ObjList<>();
        if (isArray) {
            if (typeTag != ColumnType.DOUBLE) {
                return null;
            }
            final int vectorType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
            final int matrixType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
            v.add(new Variant("column[]", false, false, p -> arrayColumn(p, vectorType)));
            v.add(new Variant("column[][]", false, false, p -> arrayColumn(p, matrixType)));
            v.add(constant("[1]", p -> arrayConstant(p, new ArrayConstant(new double[]{1}))));
            v.add(constant("[[1],[1]]", p -> arrayConstant(p, new ArrayConstant(new double[][]{{1}, {1}}))));
            v.add(constant("null::double[][]", p -> nullArray(p, matrixType)));
            v.add(constant("null::double[]", p -> nullArray(p, vectorType)));
            return v;
        }
        switch (typeTag) {
            case ColumnType.BOOLEAN -> {
                v.add(column(p -> new BooleanFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public boolean getBool(Record rec) {
                        return false;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("true", p -> booleanConstant(p, true)));
                v.add(constant("false", p -> booleanConstant(p, false)));
            }
            case ColumnType.BYTE -> {
                v.add(column(p -> new ByteFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public byte getByte(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("1", p -> new ByteConstant((byte) 1) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }
                }));
            }
            case ColumnType.SHORT -> {
                v.add(column(p -> new ShortFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public short getShort(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("2", p -> new ShortConstant((short) 2) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }
                }));
            }
            case ColumnType.CHAR -> {
                v.add(column(p -> new CharColumn(1) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("'a'", p -> charConstant(p, 'a')));
                v.add(constant("null", p -> charConstant(p, (char) 0)));
            }
            case ColumnType.INT -> {
                v.add(column(p -> new IntFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public int getInt(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("3", p -> intConstant(p, 3)));
                v.add(constant("0", p -> intConstant(p, 0)));
                v.add(constant("10", p -> intConstant(p, 10)));
                v.add(constant("null", p -> intConstant(p, Numbers.INT_NULL)));
            }
            case ColumnType.LONG -> {
                v.add(column(p -> new LongFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public long getLong(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("4", p -> longConstant(p, 4)));
                v.add(constant("null", p -> longConstant(p, Numbers.LONG_NULL)));
            }
            case ColumnType.FLOAT -> {
                v.add(column(p -> new FloatFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public float getFloat(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("1.0f", p -> floatConstant(p, 1f)));
                v.add(constant("null", p -> floatConstant(p, Float.NaN)));
            }
            case ColumnType.DOUBLE -> {
                v.add(column(p -> new DoubleFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public double getDouble(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("1.0", p -> doubleConstant(p, 1)));
                v.add(constant("null", p -> doubleConstant(p, Double.NaN)));
            }
            case ColumnType.DATE -> {
                v.add(column(p -> new DateFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public long getDate(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("date 0", p -> dateConstant(p, 0)));
                v.add(constant("null", p -> dateConstant(p, Numbers.LONG_NULL)));
            }
            case ColumnType.TIMESTAMP -> {
                v.add(column(p -> new TimestampFunction(ColumnType.TIMESTAMP_MICRO) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public long getTimestamp(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("timestamp 86_400_000_000", p -> timestampConstant(p, 86_400_000_000L)));
                v.add(constant("null", p -> timestampConstant(p, Numbers.LONG_NULL)));
            }
            case ColumnType.STRING -> {
                v.add(column(p -> new StrColumn(1) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("'bbb'", p -> strConstant(p, "bbb")));
                v.add(constant("'1'", p -> strConstant(p, "1")));
                v.add(constant("'d'", p -> strConstant(p, "d")));
                v.add(constant("'year'", p -> strConstant(p, "year")));
                v.add(constant("'1.1.1.1/24'", p -> strConstant(p, "1.1.1.1/24")));
                v.add(constant("''", p -> strConstant(p, "")));
                v.add(constant("null", p -> strConstant(p, null)));
            }
            case ColumnType.VARCHAR -> {
                v.add(column(p -> new VarcharColumn(1) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("'bbb'", p -> varcharConstant(p, "bbb")));
                v.add(constant("'1'", p -> varcharConstant(p, "1")));
                v.add(constant("'d'", p -> varcharConstant(p, "d")));
                v.add(constant("'year'", p -> varcharConstant(p, "year")));
                v.add(constant("'1.1.1.1/24'", p -> varcharConstant(p, "1.1.1.1/24")));
                v.add(constant("''", p -> varcharConstant(p, "")));
                v.add(constant("null", p -> varcharConstant(p, null)));
            }
            case ColumnType.SYMBOL -> {
                v.add(column(p -> new SymbolColumn(1, true) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("'symbol'", p -> symbolConstant(p, "symbol", 0)));
                v.add(constant("null", p -> symbolConstant(p, null, SymbolConstant.VALUE_IS_NULL)));
            }
            case ColumnType.IPv4 -> {
                v.add(column(p -> new IPv4Column(1) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("'0.0.0.3'", p -> ipv4Constant(p, 3)));
                v.add(constant("null", p -> ipv4Constant(p, Numbers.IPv4_NULL)));
            }
            case ColumnType.UUID -> {
                v.add(column(p -> new UuidFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public long getLong128Hi(Record rec) {
                        return 0;
                    }

                    @Override
                    public long getLong128Lo(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("uuid", p -> uuidConstant(p, 0, 1)));
                v.add(constant("null", p -> uuidConstant(p, Numbers.LONG_NULL, Numbers.LONG_NULL)));
            }
            case ColumnType.LONG256 -> {
                v.add(column(p -> new Long256Function() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public void getLong256(Record rec, CharSink<?> sink) {
                    }

                    @Override
                    public Long256 getLong256A(Record rec) {
                        return null;
                    }

                    @Override
                    public Long256 getLong256B(Record rec) {
                        return null;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("long256", p -> long256Constant(p, 0, 1, 2, 3)));
                v.add(constant("null", p -> long256Constant(p, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL, Numbers.LONG_NULL)));
            }
            case ColumnType.LONG128 -> {
                v.add(column(p -> new Long128Function() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public long getLong128Hi(Record rec) {
                        return 0;
                    }

                    @Override
                    public long getLong128Lo(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("long128", p -> long128Constant(p, 0, 1)));
                v.add(constant("null", p -> long128Constant(p, Numbers.LONG_NULL, Numbers.LONG_NULL)));
            }
            case ColumnType.GEOHASH -> {
                final int geoType = ColumnType.getGeoHashTypeWithBits(15);
                v.add(column(p -> new GeoShortFunction(geoType) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public short getGeoShort(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("geohash", p -> geoShortConstant(p, (short) 1, geoType)));
                v.add(constant("null", p -> geoShortConstant(p, GeoHashes.SHORT_NULL, geoType)));
            }
            case ColumnType.BINARY -> {
                v.add(column(p -> binFunction(p, false)));
                v.add(constant("null", p -> binFunction(p, true)));
            }
            case ColumnType.INTERVAL -> {
                v.add(column(p -> new IntervalFunction(ColumnType.INTERVAL_TIMESTAMP_MICRO) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public Interval getInterval(Record rec) {
                        return Interval.NULL;
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("interval", p -> intervalConstant(p, 1231, 123_146)));
                v.add(constant("null", p -> intervalConstant(p, Numbers.LONG_NULL, Numbers.LONG_NULL)));
            }
            case ColumnType.DECIMAL -> {
                final int decimalType = ColumnType.getDecimalType(12, 2);
                v.add(column(p -> new DecimalColumn(1, decimalType) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }

                    @Override
                    public boolean isRuntimeConstant() {
                        return p.isRuntimeConstant;
                    }
                }));
                v.add(constant("123.45m", p -> decimal64Constant(p, 12_345, decimalType)));
                v.add(constant("null", p -> decimal64Constant(p, Decimals.DECIMAL64_NULL, decimalType)));
            }
            case ColumnType.CURSOR -> {
                // the comparisons with a sub-query accept a numeric column
                for (int columnType : new int[]{ColumnType.STRING, ColumnType.INT, ColumnType.LONG, ColumnType.DOUBLE}) {
                    final GenericRecordMetadata metadata = new GenericRecordMetadata();
                    metadata.add(new TableColumnMetadata("s", columnType));
                    final String label = "(SELECT " + ColumnType.nameOf(columnType) + " column)";
                    v.add(new Variant(label, false, false, p -> new CursorFunction(p.own(new EmptyTableRecordCursorFactory(metadata) {
                        @Override
                        public boolean supportsPageFrameCursor() {
                            return true;
                        }
                    })) {
                        @Override
                        public void close() {
                            p.onClose();
                        }

                        @Override
                        public void cursorClosed() {
                            p.onCursorClosed();
                        }

                        @Override
                        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                            p.onInit();
                        }
                    }));
                }
            }
            case ColumnType.RECORD -> {
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("bbb", ColumnType.INT));
                v.add(column(p -> new RecordColumn(0, metadata) {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public void cursorClosed() {
                        p.onCursorClosed();
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                        p.onInit();
                    }
                }));
            }
            default -> {
                return null;
            }
        }
        return v;
    }

    private static Function uuidConstant(Probe p, long lo, long hi) {
        return new UuidConstant(lo, hi) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static Function varcharConstant(Probe p, String value) {
        return new VarcharConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }

            @Override
            public void cursorClosed() {
                p.onCursorClosed();
            }

            @Override
            public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
                p.onInit();
            }
        };
    }

    private static ObjList<Variant> variantsOf(short typeTag, boolean isArray) {
        final ObjList<Variant> typedVariants = typedVariantsOf(typeTag, isArray);
        if (typedVariants == null) {
            return null;
        }
        final ObjList<Variant> variants = new ObjList<>();
        for (int i = 0, n = typedVariants.size(); i < n; i++) {
            final Variant variant = typedVariants.getQuick(i);
            variants.add(variant);
            if (!variant.isConstant && typeTag != ColumnType.CURSOR && typeTag != ColumnType.RECORD) {
                // the column probe, answering isRuntimeConstant() like a bind variable
                variants.add(new Variant("$1", false, true, variant.maker));
            }
        }
        variants.add(constant("NULL", FunctionFactoryArgumentClosingTest::nullLiteral));
        return variants;
    }

    private static ObjList<Variant> withoutColumns(ObjList<Variant> variants) {
        final ObjList<Variant> constants = new ObjList<>();
        for (int i = 0, n = variants.size(); i < n; i++) {
            if (variants.getQuick(i).isConstant) {
                constants.add(variants.getQuick(i));
            }
        }
        return constants;
    }

    private void addViolation(String kind, String factory, String subject, String call) {
        violations.computeIfAbsent(kind, k -> new TreeMap<>())
                .computeIfAbsent(factory, k -> new TreeMap<>())
                .putIfAbsent(subject, call);
    }

    private void checkCombination(FunctionFactory factory, String name, ObjList<ObjList<Variant>> slots, int[] choice) {
        args.clear();
        argPositions.clear();
        boundArgs.clear();
        builtBoundArgs.clear();
        constantPool.clear();
        probes.clear();
        final StringBuilder call = new StringBuilder(name).append('(');
        for (int s = 0, n = slots.size(); s < n; s++) {
            final Variant variant = slots.getQuick(s).getQuick(choice[s]);
            final Probe probe = new Probe(variant.isConstant, variant.isRuntimeConstant);
            probes.add(probe);
            final Function arg = variant.maker.make(probe);
            args.add(arg);
            final BoundExpression bound = toBoundExpression(arg, s);
            boundArgs.add(bound);
            builtBoundArgs.add(bound);
            if (s > 0) {
                call.append(", ");
            }
            call.append(variant.label);
        }
        call.append(')');
        if (factory.isWindow()) {
            call.append(" OVER (")
                    .append(isWindowPartitioned ? "PARTITION BY k" : "")
                    .append(isWindowPartitioned && isWindowOrdered ? " " : "")
                    .append(isWindowOrdered ? "ORDER BY ts" : "")
                    .append(')');
        }
        argPositions.setAll(args.size(), 0);

        final String factoryName = factoryName(factory);
        try {
            try {
                factory.resolveResultType(0, boundArgs, argPositions, engine.getConfiguration(), bindCallContext);
            } catch (Throwable ignore) {
                // validation errors are expected for invalid probe combinations; check non-mutation below
            }
            int altered = firstAlteredBoundArgument();
            if (altered > -1) {
                addViolation(ALTERED_BY_BIND_CHECK, factoryName, "argument " + altered, call.toString());
                Misc.freeObjList(args);
                return;
            }
            try {
                factory.bindCall(0, boundArgs, argPositions, engine.getConfiguration(), bindCallContext);
            } catch (Throwable ignore) {
                // validation errors are expected for invalid probe combinations; check non-mutation below
            }
            altered = firstAlteredBoundArgument();
            if (altered > -1) {
                addViolation(ALTERED_BY_BIND_CHECK, factoryName, "argument " + altered, call.toString());
                Misc.freeObjList(args);
                return;
            }

            Function function;
            String error = null;
            try {
                if (factory.isWindow()) {
                    // a partitioned window function owns its PARTITION BY functions and closes them
                    // with itself, so each one gets its own list
                    VirtualRecord partitionByRecord = null;
                    if (isWindowPartitioned) {
                        final ObjList<Function> partitionByFunctions = new ObjList<>();
                        partitionByFunctions.add(IntConstant.ZERO);
                        partitionByRecord = new VirtualRecord(partitionByFunctions);
                    }
                    sqlExecutionContext.configureWindowContext(
                            partitionByRecord,
                            isWindowPartitioned ? partitionBySink : null,
                            isWindowPartitioned ? partitionByKeyTypes : null,
                            isWindowOrdered, PageFrameRecordCursorFactory.SCAN_DIRECTION_FORWARD, -1,
                            WindowExpression.FRAMING_RANGE, Long.MIN_VALUE, (char) 0, 10, 10, 0, (char) 0, 20, 20,
                            WindowExpression.EXCLUDE_NO_OTHERS, 0, -1, ColumnType.NULL, false, 0
                    );
                }
                function = factory.newInstance(0, args, argPositions, engine.getConfiguration(), sqlExecutionContext);
                if (function == null) {
                    // FunctionParser rejects a NULL function like a throw
                    error = "returns NULL";
                }
            } catch (Throwable th) {
                function = null;
                error = th.toString();
            } finally {
                sqlExecutionContext.clearWindowContext();
            }
            if (error != null) {
                if (firstError == null) {
                    firstError = call + ": " + error;
                }
                // FunctionParser closes what args holds, which includes the functions the factory
                // put in place of the arguments it replaced
                Misc.freeObjList(args);
                for (int i = 0, n = probes.size(); i < n; i++) {
                    final int closeCount = probes.getQuick(i).closeCount;
                    if (closeCount == 0) {
                        addViolation(DROPPED_ON_THROW, factoryName, "argument " + i, call.toString());
                    } else if (closeCount > 1) {
                        addViolation(CLOSED_ON_THROW, factoryName, "argument " + i, call + " closes it " + closeCount + " times");
                    }
                }
                return;
            }
            args.clear();
            isSignatureCovered = true;

            // the probes still open here are the ones the returned function keeps
            final boolean[] isKept = new boolean[probes.size()];
            for (int i = 0, n = probes.size(); i < n; i++) {
                isKept[i] = probes.getQuick(i).closeCount == 0;
            }
            // the probes skip the state that some functions read in init(), such as a symbol table,
            // so a failing init() leaves this combination unchecked for the init() rule
            final boolean isArgumentEvaluated = !(function instanceof CursorFunction)
                    && !UNEVALUATED_ARGUMENT_SIGNATURES.contains(factory.getSignature());
            boolean isInitChecked = isArgumentEvaluated;
            if (isInitChecked) {
                try {
                    function.init(NO_SYMBOL_TABLES, sqlExecutionContext);
                } catch (Throwable th) {
                    isInitChecked = false;
                }
            }
            try {
                function.cursorClosed();
            } catch (Throwable th) {
                addViolation(CURSOR_CLOSED_THROWS, factoryName, "cursorClosed()", call + ": " + th);
            }
            try {
                Misc.free(function);
            } catch (Throwable th) {
                addViolation(CLOSE_THROWS, factoryName, "close()", call + ": " + th);
            }
            for (int i = 0, n = probes.size(); i < n; i++) {
                final Probe probe = probes.getQuick(i);
                if (probe.closeCount == 0) {
                    addViolation(probe.isConstant ? DROPPED_CONSTANT : DROPPED_COLUMN, factoryName, "argument " + i, call.toString());
                } else if (probe.closeCount > 1) {
                    addViolation(CLOSED_TWICE, factoryName, "argument " + i, call + " closes it " + probe.closeCount + " times");
                } else if (isKept[i] && !probe.isConstant && isArgumentEvaluated) {
                    // a constant keeps no cursor state, and a cursor function's factory keeps the
                    // arguments, which its cursor initializes
                    if (probe.cursorClosedCount == 0) {
                        addViolation(CURSOR_CLOSED_UNREACHED, factoryName, "argument " + i, call.toString());
                    }
                    if (isInitChecked && probe.initCount == 0) {
                        addViolation(INIT_UNREACHED, factoryName, "argument " + i, call.toString());
                    }
                }
            }
        } finally {
            for (int i = 0, n = probes.size(); i < n; i++) {
                probes.getQuick(i).release();
            }
            args.clear();
        }
    }

    private void checkFactory(FunctionFactoryDescriptor descriptor) {
        final FunctionFactory factory = descriptor.getFactory();
        if (factory instanceof ReadParquetFunctionFactory) {
            skippedSignatures++;
            return;
        }
        final String signature = factory.getSignature();
        final String name = signature.substring(0, signature.indexOf('('));
        final int sigArgCount = descriptor.getSigArgCount();

        final ObjList<ObjList<Variant>> fixed = new ObjList<>();
        boolean hasVarArg = false;
        for (int p = 0; p < sigArgCount; p++) {
            final int typeWithFlags = descriptor.getArgTypeWithFlags(p);
            final short typeTag = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
            if (typeTag == ColumnType.VAR_ARG) {
                hasVarArg = true;
                continue;
            }
            ObjList<Variant> variants = variantsOf(typeTag, FunctionFactoryDescriptor.isArray(typeWithFlags));
            if (variants == null) {
                skippedSignatures++;
                return;
            }
            if (FunctionFactoryDescriptor.isConstant(typeWithFlags)) {
                variants = withoutColumns(variants);
            }
            fixed.add(variants);
        }

        checkedSignatures++;
        isSignatureCovered = false;
        firstError = null;
        // a var-arg list may be empty
        checkSlotsInEachContext(factory, name, fixed);
        if (hasVarArg) {
            for (int varArgType : VAR_ARG_TYPES) {
                final ObjList<Variant> varArgVariants = reduced(ColumnType.isArray(varArgType)
                        ? variantsOf((short) ColumnType.decodeArrayElementType(varArgType), true)
                        : variantsOf((short) varArgType, false));
                for (int count = 1; count <= 3; count++) {
                    final ObjList<ObjList<Variant>> slots = new ObjList<>();
                    slots.addAll(fixed);
                    for (int i = 0; i < count; i++) {
                        slots.add(varArgVariants);
                    }
                    checkSlotsInEachContext(factory, name, slots);
                }
            }
        }
        final ObjList<ObjList<Variant>> customSlots = customSlots(signature);
        if (customSlots != null) {
            checkSlotsInEachContext(factory, name, customSlots);
        }

        final String exemption = NEVER_RETURNING_SIGNATURES.get(signature);
        if (isSignatureCovered) {
            coveredSignatures++;
            if (exemption != null) {
                addViolation(STALE_EXEMPTION, factoryName(factory), "exemption", exemption);
            }
        } else if (exemption == null) {
            addViolation(NEVER_RETURNS, factoryName(factory), "every call", firstError);
        }
    }

    private void checkSlots(FunctionFactory factory, String name, ObjList<ObjList<Variant>> slots) {
        // Reduce the slots with the most variants first. A slot with few variants often belongs to
        // a constant parameter, which may accept only one of its constants.
        final ObjList<ObjList<Variant>> checkedSlots = new ObjList<>();
        checkedSlots.addAll(slots);
        while (combinations(checkedSlots) > MAX_COMBINATIONS) {
            int largest = -1;
            for (int i = 0, n = checkedSlots.size(); i < n; i++) {
                final int size = checkedSlots.getQuick(i).size();
                if (size > 4 && (largest < 0 || size > checkedSlots.getQuick(largest).size())) {
                    largest = i;
                }
            }
            if (largest < 0) {
                break;
            }
            checkedSlots.setQuick(largest, reduced(checkedSlots.getQuick(largest)));
        }
        final int combinations = combinations(checkedSlots);
        final int[] choice = new int[checkedSlots.size()];
        for (int c = 0; c < combinations; c++) {
            int rest = c;
            for (int s = 0, n = checkedSlots.size(); s < n; s++) {
                final int size = checkedSlots.getQuick(s).size();
                choice[s] = rest % size;
                rest /= size;
            }
            checkCombination(factory, name, checkedSlots, choice);
        }
    }

    // A window function is checked with and without ORDER BY and PARTITION BY.
    private void checkSlotsInEachContext(FunctionFactory factory, String name, ObjList<ObjList<Variant>> slots) {
        if (!factory.isWindow()) {
            checkSlots(factory, name, slots);
            return;
        }
        for (int context = 0; context < 4; context++) {
            isWindowOrdered = (context & 1) != 0;
            isWindowPartitioned = (context & 2) != 0;
            checkSlots(factory, name, slots);
        }
    }

    /**
     * The index of the first argument that resolveResultType() or bindCall() took out of its place
     * in boundArgs or argPositions; -1 when it left them all as built.
     */
    private int firstAlteredBoundArgument() {
        final int n = builtBoundArgs.size();
        for (int i = 0; i < n; i++) {
            if (i == boundArgs.size() || boundArgs.getQuick(i) != builtBoundArgs.getQuick(i)
                    || i == argPositions.size() || argPositions.getQuick(i) != 0) {
                return i;
            }
        }
        return boundArgs.size() > n || argPositions.size() > n ? n : -1;
    }

    private BoundExpression toBoundExpression(Function arg, int index) {
        final int type = arg.getType();
        if (arg instanceof TypeConstant) {
            return new TypeExpression().of(type, 0);
        }
        if (arg.isConstant()) {
            if (arg.isNullConstant()) {
                return type == ColumnType.NULL ? constantPool.next().ofNull(0) : constantPool.next().ofNullOfType(type, 0);
            }
            return switch (ColumnType.tagOf(type)) {
                case ColumnType.BOOLEAN -> constantPool.next().ofBoolean(arg.getBool(null), 0);
                case ColumnType.BYTE -> constantPool.next().ofByte(arg.getByte(null), 0);
                case ColumnType.SHORT -> constantPool.next().ofShort(arg.getShort(null), 0);
                case ColumnType.CHAR -> constantPool.next().ofChar(arg.getChar(null), 0);
                case ColumnType.INT -> constantPool.next().ofInt(arg.getInt(null), 0);
                case ColumnType.IPv4 -> constantPool.next().ofIPv4(arg.getIPv4(null), 0);
                case ColumnType.LONG -> constantPool.next().ofLong(arg.getLong(null), 0);
                case ColumnType.DATE -> constantPool.next().ofDate(arg.getDate(null), 0);
                case ColumnType.TIMESTAMP -> constantPool.next().ofTimestamp(arg.getTimestamp(null), type, 0);
                case ColumnType.FLOAT -> constantPool.next().ofFloat(arg.getFloat(null), 0);
                case ColumnType.DOUBLE -> constantPool.next().ofDouble(arg.getDouble(null), 0);
                case ColumnType.STRING -> constantPool.next().ofString(Chars.toString(arg.getStrA(null)), 0);
                case ColumnType.SYMBOL -> constantPool.next().ofSymbol(Chars.toString(arg.getSymbol(null)), 0);
                case ColumnType.VARCHAR -> constantPool.next().ofVarchar(arg.getVarcharA(null), 0);
                case ColumnType.UUID -> constantPool.next().ofUuid(arg.getLong128Lo(null), arg.getLong128Hi(null), 0);
                case ColumnType.LONG128 ->
                        constantPool.next().ofLong128(arg.getLong128Lo(null), arg.getLong128Hi(null), 0);
                case ColumnType.LONG256 -> constantPool.next().ofLong256(arg.getLong256A(null), 0);
                case ColumnType.GEOBYTE -> constantPool.next().ofGeoHash(arg.getGeoByte(null), type, 0);
                case ColumnType.GEOSHORT -> constantPool.next().ofGeoHash(arg.getGeoShort(null), type, 0);
                case ColumnType.GEOINT -> constantPool.next().ofGeoHash(arg.getGeoInt(null), type, 0);
                case ColumnType.GEOLONG -> constantPool.next().ofGeoHash(arg.getGeoLong(null), type, 0);
                case ColumnType.INTERVAL -> {
                    final Interval interval = arg.getInterval(null);
                    yield constantPool.next().ofInterval(interval.getLo(), interval.getHi(), type, 0);
                }
                case ColumnType.DECIMAL8 -> constantPool.next().ofDecimal(type, 0, 0, 0, arg.getDecimal8(null), 0);
                case ColumnType.DECIMAL16 -> constantPool.next().ofDecimal(type, 0, 0, 0, arg.getDecimal16(null), 0);
                case ColumnType.DECIMAL32 -> constantPool.next().ofDecimal(type, 0, 0, 0, arg.getDecimal32(null), 0);
                case ColumnType.DECIMAL64 -> constantPool.next().ofDecimal(type, 0, 0, 0, arg.getDecimal64(null), 0);
                case ColumnType.DECIMAL128 -> {
                    arg.getDecimal128(null, decimal128);
                    yield constantPool.next().ofDecimal(type, 0, 0, decimal128.getHigh(), decimal128.getLow(), 0);
                }
                case ColumnType.DECIMAL256 -> {
                    arg.getDecimal256(null, decimal256);
                    yield constantPool.next().ofDecimal(type, decimal256.getHh(), decimal256.getHl(), decimal256.getLh(), decimal256.getLl(), 0);
                }
                case ColumnType.BINARY -> constantPool.next().ofBinaryNull(0);
                default -> new ColumnExpression().of(index, type, 0);
            };
        }
        if (arg.isRuntimeConstant()) {
            return new BindVariableExpression().of("$1", type, BoundExpression.RUNTIME_CONSTANT, 0);
        }
        return new ColumnExpression().of(index, type, 0);
    }

    private static final class Probe {
        private final boolean isConstant;
        private final boolean isRuntimeConstant;
        private int closeCount;
        private int cursorClosedCount;
        private int initCount;
        private Closeable resource;

        private Probe(boolean isConstant, boolean isRuntimeConstant) {
            this.isConstant = isConstant;
            this.isRuntimeConstant = isRuntimeConstant;
        }

        private void onClose() {
            closeCount++;
        }

        private void onCursorClosed() {
            cursorClosedCount++;
        }

        private void onInit() {
            initCount++;
        }

        private <T extends Closeable> T own(T resource) {
            this.resource = resource;
            return resource;
        }

        private void release() {
            resource = Misc.free(resource);
        }
    }

    @FunctionalInterface
    private interface ProbeMaker {
        Function make(Probe probe);
    }

    private record Variant(String label, boolean isConstant, boolean isRuntimeConstant, ProbeMaker maker) {
    }
}
