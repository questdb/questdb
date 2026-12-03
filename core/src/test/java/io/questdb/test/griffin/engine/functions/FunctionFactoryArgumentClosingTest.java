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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.FunctionExtension;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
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
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.io.Closeable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.TreeMap;

/**
 * Checks every registered function factory against the argument closing rule of
 * {@link FunctionFactory#newInstance}. Each argument is a probe that counts the calls to its
 * {@link Function#close()}. When newInstance() throws, no probe may be closed. When it returns,
 * the test closes the returned function, and then every probe must be closed exactly once.
 * <p>
 * Each argument is tried as a column, as a constant with a value, as a NULL constant of its type,
 * and as the NULL literal, which FunctionParser passes to a parameter of any type.
 */
public class FunctionFactoryArgumentClosingTest extends AbstractCairoTest {
    private static final String CLOSED_ON_THROW = "closes an argument and throws";
    private static final String CLOSED_TWICE = "closes an argument more than once";
    private static final String CLOSE_THROWS = "the returned function throws from close()";
    private static final String DROPPED_COLUMN = "drops a non-constant argument";
    private static final String DROPPED_CONSTANT = "drops a constant argument";
    private static final int MAX_COMBINATIONS = 4096;
    private static final short[] VAR_ARG_TYPES = {
            ColumnType.INT,
            ColumnType.LONG,
            ColumnType.DOUBLE,
            ColumnType.STRING,
            ColumnType.VARCHAR,
            ColumnType.SYMBOL,
            ColumnType.TIMESTAMP,
            ColumnType.BOOLEAN,
            ColumnType.CHAR
    };
    private final IntList argPositions = new IntList();
    private final ObjList<Function> args = new ObjList<>();
    private final ObjList<Probe> probes = new ObjList<>();
    // kind -> "signature [factory]" -> "argument N" or "close()" -> example call
    private final Map<String, Map<String, Map<String, String>>> violations = new TreeMap<>();
    private int checkedSignatures;
    private int coveredSignatures;
    private boolean isSignatureCovered;
    private int skippedSignatures;

    @Test
    public void testFactoriesCloseArgumentsTheyDrop() throws Exception {
        assertMemoryLeak(() -> {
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

    private static Function binFunction(Probe p, boolean isConstant) {
        return new BinFunction() {
            @Override
            public void close() {
                p.onClose();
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
        };
    }

    private static Function booleanConstant(Probe p, boolean value) {
        return new BooleanFunction() {
            @Override
            public void close() {
                p.onClose();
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
        };
    }

    private static Variant column(ProbeMaker maker) {
        return new Variant("column", false, maker);
    }

    private static int combinations(ObjList<ObjList<Variant>> slots) {
        int combinations = 1;
        for (int i = 0, n = slots.size(); i < n; i++) {
            combinations *= slots.getQuick(i).size();
        }
        return combinations;
    }

    private static Variant constant(String label, ProbeMaker maker) {
        return new Variant(label, true, maker);
    }

    private static Function dateConstant(Probe p, long value) {
        return new DateConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function decimal64Constant(Probe p, long value, int type) {
        return new Decimal64Constant(value, type) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function doubleConstant(Probe p, double value) {
        return new DoubleConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function floatConstant(Probe p, float value) {
        return new FloatConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function geoShortConstant(Probe p, short value, int type) {
        return new GeoShortConstant(value, type) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function intConstant(Probe p, int value) {
        return new IntConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function intervalConstant(Probe p, long lo, long hi) {
        return new IntervalConstant(lo, hi, ColumnType.INTERVAL_TIMESTAMP_MICRO) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function ipv4Constant(Probe p, int value) {
        return new IPv4Constant(value) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function long128Constant(Probe p, long lo, long hi) {
        return new Long128Constant(lo, hi) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function long256Constant(Probe p, long l0, long l1, long l2, long l3) {
        return new Long256Constant(l0, l1, l2, l3) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function longConstant(Probe p, long value) {
        return new LongConstant(value) {
            @Override
            public void close() {
                p.onClose();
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
                    try {
                        return method.invoke(NullConstant.NULL, methodArgs);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }
        );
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

    private static Function strConstant(Probe p, String value) {
        return new StrConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function symbolConstant(Probe p, String value, int index) {
        return new SymbolConstant(value, index) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static Function timestampConstant(Probe p, long value) {
        return new TimestampConstant(value, ColumnType.TIMESTAMP_MICRO) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static ObjList<Variant> typedVariantsOf(short typeTag, boolean isArray) {
        final ObjList<Variant> v = new ObjList<>();
        if (isArray) {
            if (typeTag != ColumnType.DOUBLE) {
                return null;
            }
            final int arrayType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
            v.add(column(p -> new ArrayColumn(1, arrayType) {
                @Override
                public void close() {
                    p.onClose();
                }
            }));
            v.add(constant("[[1],[1]]", p -> {
                final ArrayConstant array = p.own(new ArrayConstant(new double[][]{{1}, {1}}));
                return new ArrayFunction() {
                    {
                        this.type = array.getType();
                    }

                    @Override
                    public void close() {
                        p.onClose();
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
            }));
            v.add(constant("null", p -> new ArrayFunction() {
                {
                    this.type = arrayType;
                }

                @Override
                public void close() {
                    p.onClose();
                }

                @Override
                public ArrayView getArray(Record rec) {
                    return ArrayConstant.NULL;
                }

                @Override
                public boolean isConstant() {
                    return true;
                }
            }));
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
                    public boolean getBool(Record rec) {
                        return false;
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
                    public byte getByte(Record rec) {
                        return 0;
                    }
                }));
                v.add(constant("1", p -> new ByteConstant((byte) 1) {
                    @Override
                    public void close() {
                        p.onClose();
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
                    public short getShort(Record rec) {
                        return 0;
                    }
                }));
                v.add(constant("2", p -> new ShortConstant((short) 2) {
                    @Override
                    public void close() {
                        p.onClose();
                    }
                }));
            }
            case ColumnType.CHAR -> {
                v.add(column(p -> new CharColumn(1) {
                    @Override
                    public void close() {
                        p.onClose();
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
                    public int getInt(Record rec) {
                        return 0;
                    }
                }));
                v.add(constant("3", p -> intConstant(p, 3)));
                v.add(constant("0", p -> intConstant(p, 0)));
                v.add(constant("null", p -> intConstant(p, Numbers.INT_NULL)));
            }
            case ColumnType.LONG -> {
                v.add(column(p -> new LongFunction() {
                    @Override
                    public void close() {
                        p.onClose();
                    }

                    @Override
                    public long getLong(Record rec) {
                        return 0;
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
                    public float getFloat(Record rec) {
                        return 0;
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
                    public double getDouble(Record rec) {
                        return 0;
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
                    public long getDate(Record rec) {
                        return 0;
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
                    public long getTimestamp(Record rec) {
                        return 0;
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
                }));
                v.add(constant("'bbb'", p -> strConstant(p, "bbb")));
                v.add(constant("'1'", p -> strConstant(p, "1")));
                v.add(constant("'d'", p -> strConstant(p, "d")));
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
                }));
                v.add(constant("'bbb'", p -> varcharConstant(p, "bbb")));
                v.add(constant("'1'", p -> varcharConstant(p, "1")));
                v.add(constant("'d'", p -> varcharConstant(p, "d")));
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
                    public long getLong128Hi(Record rec) {
                        return 0;
                    }

                    @Override
                    public long getLong128Lo(Record rec) {
                        return 0;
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
                    public long getLong128Hi(Record rec) {
                        return 0;
                    }

                    @Override
                    public long getLong128Lo(Record rec) {
                        return 0;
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
                    public short getGeoShort(Record rec) {
                        return 0;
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
                    public Interval getInterval(Record rec) {
                        return Interval.NULL;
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
                }));
                v.add(constant("123.45m", p -> decimal64Constant(p, 12_345, decimalType)));
                v.add(constant("null", p -> decimal64Constant(p, Decimals.DECIMAL64_NULL, decimalType)));
            }
            case ColumnType.CURSOR -> {
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("s", ColumnType.STRING));
                v.add(new Variant("cursor", false, p -> new CursorFunction(p.own(new EmptyTableRecordCursorFactory(metadata) {
                    @Override
                    public boolean supportsPageFrameCursor() {
                        return true;
                    }
                })) {
                    @Override
                    public void close() {
                        p.onClose();
                    }
                }));
            }
            case ColumnType.RECORD -> {
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                metadata.add(new TableColumnMetadata("bbb", ColumnType.INT));
                v.add(column(p -> new RecordColumn(0, metadata) {
                    @Override
                    public void close() {
                        p.onClose();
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
        };
    }

    private static Function varcharConstant(Probe p, String value) {
        return new VarcharConstant(value) {
            @Override
            public void close() {
                p.onClose();
            }
        };
    }

    private static ObjList<Variant> variantsOf(short typeTag, boolean isArray) {
        final ObjList<Variant> variants = typedVariantsOf(typeTag, isArray);
        if (variants != null) {
            variants.add(constant("NULL", FunctionFactoryArgumentClosingTest::nullLiteral));
        }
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
        probes.clear();
        final StringBuilder call = new StringBuilder(name).append('(');
        for (int s = 0, n = slots.size(); s < n; s++) {
            final Variant variant = slots.getQuick(s).getQuick(choice[s]);
            final Probe probe = new Probe(variant.isConstant);
            probes.add(probe);
            args.add(variant.maker.make(probe));
            if (s > 0) {
                call.append(", ");
            }
            call.append(variant.label);
        }
        call.append(')');
        argPositions.setAll(args.size(), 0);

        final String factoryName = factory.getSignature() + " [" + factory.getClass().getSimpleName() + "]";
        try {
            Function function;
            try {
                if (factory.isWindow()) {
                    sqlExecutionContext.configureWindowContext(
                            null, null, null, false, PageFrameRecordCursorFactory.SCAN_DIRECTION_FORWARD, -1, true,
                            WindowExpression.FRAMING_RANGE, Long.MIN_VALUE, (char) 0, 10, 10, 0, (char) 0, 20, 20,
                            WindowExpression.EXCLUDE_NO_OTHERS, 0, -1, ColumnType.NULL, false, 0
                    );
                }
                function = factory.newInstance(0, args, argPositions, engine.getConfiguration(), sqlExecutionContext);
            } catch (Throwable th) {
                for (int i = 0, n = probes.size(); i < n; i++) {
                    if (probes.getQuick(i).closeCount > 0) {
                        addViolation(CLOSED_ON_THROW, factoryName, "argument " + i, call.toString());
                    }
                }
                return;
            } finally {
                sqlExecutionContext.clearWindowContext();
            }
            args.clear();
            isSignatureCovered = true;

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
        if (!hasVarArg) {
            checkSlots(factory, name, fixed);
        } else {
            for (short varArgType : VAR_ARG_TYPES) {
                final ObjList<Variant> varArgVariants = reduced(variantsOf(varArgType, false));
                for (int count = 1; count <= 3; count++) {
                    final ObjList<ObjList<Variant>> slots = new ObjList<>();
                    slots.addAll(fixed);
                    for (int i = 0; i < count; i++) {
                        slots.add(varArgVariants);
                    }
                    checkSlots(factory, name, slots);
                }
            }
        }
        if (isSignatureCovered) {
            coveredSignatures++;
        }
    }

    private void checkSlots(FunctionFactory factory, String name, ObjList<ObjList<Variant>> slots) {
        if (combinations(slots) > MAX_COMBINATIONS) {
            final ObjList<ObjList<Variant>> reducedSlots = new ObjList<>();
            for (int i = 0, n = slots.size(); i < n; i++) {
                reducedSlots.add(reduced(slots.getQuick(i)));
            }
            slots = reducedSlots;
        }
        final int combinations = combinations(slots);
        final int[] choice = new int[slots.size()];
        for (int c = 0; c < combinations; c++) {
            int rest = c;
            for (int s = 0, n = slots.size(); s < n; s++) {
                final int size = slots.getQuick(s).size();
                choice[s] = rest % size;
                rest /= size;
            }
            checkCombination(factory, name, slots, choice);
        }
    }

    private static final class Probe {
        private final boolean isConstant;
        private int closeCount;
        private Closeable resource;

        private Probe(boolean isConstant) {
            this.isConstant = isConstant;
        }

        private void onClose() {
            closeCount++;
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

    private record Variant(String label, boolean isConstant, ProbeMaker maker) {
    }
}
