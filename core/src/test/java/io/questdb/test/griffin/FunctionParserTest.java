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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.PostOrderTreeTraversalAlgo;
import io.questdb.griffin.SqlCodeGenerator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.BinFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.ByteFunction;
import io.questdb.griffin.engine.functions.DateFunction;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.FloatFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.ShortFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.array.ArrayCreateFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InStrFunctionFactory;
import io.questdb.griffin.engine.functions.bool.NotFunctionFactory;
import io.questdb.griffin.engine.functions.bool.OrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.CursorDereferenceFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.Decimal128Constant;
import io.questdb.griffin.engine.functions.constants.Decimal16Constant;
import io.questdb.griffin.engine.functions.constants.Decimal256Constant;
import io.questdb.griffin.engine.functions.constants.Decimal32Constant;
import io.questdb.griffin.engine.functions.constants.Decimal64Constant;
import io.questdb.griffin.engine.functions.constants.Decimal8Constant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.GeoIntConstant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.date.SysdateFunctionFactory;
import io.questdb.griffin.engine.functions.date.ToStrDateFunctionFactory;
import io.questdb.griffin.engine.functions.date.ToStrTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqDateFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqDoubleFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqIntFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqLongFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqStrFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountDistinctLong256GroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.CountLongConstGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.MinDateGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MinFloatGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.math.AbsShortFunctionFactory;
import io.questdb.griffin.engine.functions.math.AddDoubleFunctionFactory;
import io.questdb.griffin.engine.functions.math.AddFloatFunctionFactory;
import io.questdb.griffin.engine.functions.math.AddIntFunctionFactory;
import io.questdb.griffin.engine.functions.math.AddLongFunctionFactory;
import io.questdb.griffin.engine.functions.math.NegShortFunctionFactory;
import io.questdb.griffin.engine.functions.math.SubIntFunctionFactory;
import io.questdb.griffin.engine.functions.rnd.RndIntervalFunctionFactory;
import io.questdb.griffin.engine.functions.str.LengthStrFunctionFactory;
import io.questdb.griffin.engine.functions.str.LengthSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.str.ToCharBinFunctionFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.std.BinarySequence;
import io.questdb.std.IntList;
import io.questdb.std.Long256Impl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TestRecord;
import io.questdb.test.cairo.security.NoSystemAdminSecurityContext;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assume;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.cairo.ColumnType.OVERLOAD_NONE;
import static org.junit.Assert.*;

public class FunctionParserTest extends BaseFunctionFactoryTest {

    @Test
    public void overloadFromCharToDoubleDoesNotExist() {
        assertEquals(7, ColumnType.overloadDistance(ColumnType.CHAR, ColumnType.DOUBLE));
    }

    @Test
    public void overloadFromShortToIntIsLikelyThanToDouble() {
        assertTrue(ColumnType.overloadDistance(ColumnType.SHORT, ColumnType.INT) <
                ColumnType.overloadDistance(ColumnType.SHORT, ColumnType.DOUBLE));
    }

    @Test
    public void overloadToUndefinedDoesNotExist() {
        boolean assertsEnabled = false;
        //noinspection AssertWithSideEffects
        assert assertsEnabled = true;

        // test asserts that an assert statement in production code will fail
        Assume.assumeTrue(assertsEnabled);

        try {
            ColumnType.overloadDistance(ColumnType.INT, ColumnType.UNDEFINED);
            fail();
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), "Undefined not supported in overloads");
        }
    }

    @Test
    public void testAmbiguousFunctionInvocation() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "+(DD)"; // double,double
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return new DoubleFunction() {
                    @Override
                    public double getDouble(Record rec) {
                        return 123.123;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }

                };
            }
        });
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "+(FF)"; // float,float
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return new FloatFunction() {
                    @Override
                    public float getFloat(Record rec) {
                        return 123.123f;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BYTE));
        metadata.add(new TableColumnMetadata("c", ColumnType.SHORT));
        FunctionParser functionParser = createFunctionParser();
        Function f = parseFunction("a + c", metadata, functionParser);
        assertEquals(123.123f, f.getFloat(null), 0.0001);
    }

    @Test
    public void testArrayFunctionInvalid() {
        functions.add(new ArrayCreateFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        FunctionParser functionParser = createFunctionParser();
        try (Function f = parseFunction("ARRAY[[1.0], 2]", metadata, functionParser)) {
            f.getArray(null);
            fail();
        } catch (SqlException e) {
            assertEquals("[13] mixed array and non-array elements", e.getMessage());
        }
        try (Function f = parseFunction("ARRAY[1.0, [2.0]]", metadata, functionParser)) {
            f.getArray(null);
            fail();
        } catch (SqlException e) {
            assertEquals("[11] mixed array and non-array elements", e.getMessage());
        }
        try (Function f = parseFunction("ARRAY[[1.0], [[2.0]]]", metadata, functionParser)) {
            f.getArray(null);
            fail();
        } catch (SqlException e) {
            assertEquals("[13] sub-arrays don't match in number of dimensions", e.getMessage());
        }
    }

    @Test
    public void testArrayFunctionWithLiterals() throws SqlException {
        functions.add(new ArrayCreateFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        FunctionParser functionParser = createFunctionParser();
        //TODO: Add more types as we support them
        try (Function f = parseFunction("ARRAY[1.0, 2]", metadata, functionParser)) {
            ArrayView array = f.getArray(null);
            assertEquals(ColumnType.DOUBLE, array.getElemType());
            assertEquals(2, array.getFlatViewLength());
            assertEquals(1, array.getDimCount());
            assertEquals(1.0, array.getDouble(0), 0.0001);
            assertEquals(2.0, array.getDouble(1), 0.0001);
        }
        try (Function f = parseFunction("ARRAY[[1.0], [2.0]]", metadata, functionParser)) {
            ArrayView array = f.getArray(null);
            assertEquals(ColumnType.DOUBLE, array.getElemType());
            assertEquals(2, array.getDimLen(0));
            assertEquals(1, array.getDimLen(1));
            assertEquals(2, array.getFlatViewLength());
            assertEquals(1.0, array.getDouble(0), 0.0001);
            assertEquals(2.0, array.getDouble(1), 0.0001);
        }
    }

    @Test
    public void testArrayFunctionWithRecord() throws SqlException {
        functions.add(new ArrayCreateFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final Record record = new Record() {
            @Override
            public double getDouble(int col) {
                return col + 1;
            }
        };

        metadata.add(new TableColumnMetadata("a", ColumnType.DOUBLE));
        metadata.add(new TableColumnMetadata("b", ColumnType.DOUBLE));
        metadata.add(new TableColumnMetadata("c", ColumnType.DOUBLE));
        metadata.add(new TableColumnMetadata("d", ColumnType.DOUBLE));
        FunctionParser functionParser = createFunctionParser();
        try (Function f = parseFunction("ARRAY[a]", metadata, functionParser)) {
            ArrayView array = f.getArray(record);
            assertEquals(1, array.getDimCount());
            assertEquals(1, array.getFlatViewLength());
            assertEquals(1.0, array.getDouble(0), 1e-11);
        }
        try (Function f = parseFunction("ARRAY[a, b]", metadata, functionParser)) {
            ArrayView array = f.getArray(record);
            assertEquals(2, array.getFlatViewLength());
            assertEquals(1, array.getDimCount());
            assertEquals(1.0, array.getDouble(0), 1e-11);
            assertEquals(2.0, array.getDouble(1), 1e-11);
        }
        try (Function f = parseFunction("ARRAY[[a]]", metadata, functionParser)) {
            ArrayView array = f.getArray(record);
            assertEquals(2, array.getDimCount());
            assertEquals(1, array.getDimLen(0));
            assertEquals(1, array.getDimLen(1));
            assertEquals(1, array.getFlatViewLength());
            assertEquals(1.0, array.getDouble(0), 1e-11);
        }
        try (Function f = parseFunction("ARRAY[[a], [b]]", metadata, functionParser)) {
            ArrayView array = f.getArray(record);
            assertEquals(2, array.getDimLen(0));
            assertEquals(1, array.getDimLen(1));
            assertEquals(2, array.getFlatViewLength());
            assertEquals(1.0, array.getDouble(0), 1e-11);
            assertEquals(2.0, array.getDouble(1), 1e-11);
        }
        try (Function f = parseFunction("ARRAY[[a, b], [c, d]]", metadata, functionParser)) {
            ArrayView array = f.getArray(record);
            assertEquals(2, array.getDimLen(0));
            assertEquals(2, array.getDimLen(1));
            assertEquals(4, array.getFlatViewLength());
            assertEquals(1.0, array.getDouble(0), 1e-11);
            assertEquals(2.0, array.getDouble(1), 1e-11);
            assertEquals(3.0, array.getDouble(2), 1e-11);
            assertEquals(4.0, array.getDouble(3), 1e-11);
        }
    }

    @Test
    public void testBooleanConstants() throws SqlException {
        functions.add(new NotFunctionFactory());
        functions.add(new OrFunctionFactory());

        final Record record = new Record() {
            @Override
            public boolean getBool(int col) {
                // col0 = false
                return false;
            }
        };

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BOOLEAN));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("a or not false", metadata, functionParser);
        assertEquals(ColumnType.BOOLEAN, function.getType());
        assertTrue(function.getBool(record));

        Function function2 = parseFunction("a or true", metadata, functionParser);
        assertTrue(function2.getBool(record));
    }

    @Test
    public void testBooleanFunctions() throws SqlException {

        functions.add(new NotFunctionFactory());
        functions.add(new OrFunctionFactory());

        final Record record = new Record() {
            @Override
            public boolean getBool(int col) {
                // col0 = false
                // col1 = true
                return col != 0;
            }
        };

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BOOLEAN));
        metadata.add(new TableColumnMetadata("b", ColumnType.BOOLEAN));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("a or not b", metadata, functionParser);
        assertEquals(ColumnType.BOOLEAN, function.getType());
        assertFalse(function.getBool(record));
    }

    @Test
    public void testByteAndLongToDoubleCast() throws SqlException {
        assertCastToDouble(363, ColumnType.BYTE, ColumnType.LONG, new Record() {

            @Override
            public byte getByte(int col) {
                return 18;
            }

            @Override
            public long getLong(int col) {
                return 345;
            }
        });
    }

    @Test
    public void testByteAndShortToFloatCast() throws SqlException {
        assertCastToFloat(new Record() {
            @Override
            public byte getByte(int col) {
                return 12;
            }

            @Override
            public short getShort(int col) {
                return 21;
            }
        });
    }

    @Test
    public void testByteAndShortToIntCast() throws SqlException {
        functions.add(new AddIntFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BYTE));
        metadata.add(new TableColumnMetadata("b", ColumnType.SHORT));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("a+b", metadata, functionParser);
        assertEquals(ColumnType.INT, function.getType());
        assertEquals(33, function.getInt(new Record() {
            @Override
            public byte getByte(int col) {
                return 12;
            }

            @Override
            public short getShort(int col) {
                return 21;
            }
        }));
    }

    @Test
    public void testByteToDoubleCast() throws SqlException {
        assertCastToDouble(131, ColumnType.BYTE, ColumnType.BYTE, new Record() {
            @Override
            public byte getByte(int col) {
                if (col == 0) {
                    return 41;
                }
                return 90;
            }
        });
    }

    @Test
    public void testByteToLongCast() throws SqlException {
        assertCastToLong(131, ColumnType.BYTE, ColumnType.BYTE, new Record() {
            @Override
            public byte getByte(int col) {
                if (col == 0) {
                    return 41;
                }
                return 90;
            }
        });
    }

    @Test
    public void testByteToShortCast() throws SqlException {
        functions.add(new NegShortFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BYTE));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("-a", metadata, functionParser);
        assertEquals(ColumnType.SHORT, function.getType());
        assertEquals(-90, function.getShort(new Record() {
            @Override
            public byte getByte(int col) {
                return 90;
            }
        }));
    }

    @Test
    public void testConstGeoHashFunctionConvertedByte() throws SqlException {
        int type = ColumnType.getGeoHashTypeWithBits(5);
        assertGeoConstFunctionTypeAndValue(
                dummyGeoHashFunctionFactory(type, 1),
                "io.questdb.griffin.engine.functions.constants.GeoByteConstant",
                type,
                1
        );
    }

    @Test
    public void testConstGeoHashFunctionConvertedInt() throws SqlException {
        int type = ColumnType.getGeoHashTypeWithBits(22);
        assertGeoConstFunctionTypeAndValue(
                dummyGeoHashFunctionFactory(type, 3),
                "io.questdb.griffin.engine.functions.constants.GeoIntConstant",
                type,
                3
        );
    }

    @Test
    public void testConstGeoHashFunctionConvertedLong() throws SqlException {
        int type = ColumnType.getGeoHashTypeWithBits(43);
        assertGeoConstFunctionTypeAndValue(
                dummyGeoHashFunctionFactory(type, 4),
                "io.questdb.griffin.engine.functions.constants.GeoLongConstant",
                type,
                4
        );
    }

    @Test
    public void testConstGeoHashFunctionConvertedShort() throws SqlException {
        int type = ColumnType.getGeoHashTypeWithBits(10);
        assertGeoConstFunctionTypeAndValue(
                dummyGeoHashFunctionFactory(type, 2),
                "io.questdb.griffin.engine.functions.constants.GeoShortConstant",
                type,
                2
        );
    }

    @Test
    public void testConstStrToDateCast() throws SqlException {
        functions.add(new EqDateFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.DATE));

        FunctionParser parser = createFunctionParser();
        Function function = parseFunction("a='2020-01-01'", metadata, parser);
        assertEquals(ColumnType.BOOLEAN, function.getType());
        assertTrue(function.getBool(new Record() {
            @Override
            public long getDate(int col) {
                return 1577836800000L;
            }
        }));

        function = parseFunction("'2020-01-01'=a", metadata, parser);
        assertEquals(ColumnType.BOOLEAN, function.getType());
        assertTrue(function.getBool(new Record() {
            @Override
            public long getDate(int col) {
                return 1577836800000L;
            }
        }));
    }

    @Test
    public void testConstVarArgFunction() throws SqlException {
        functions.add(new InStrFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.STRING));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("a in ('xu', 'yk')", metadata, functionParser);
        assertEquals(ColumnType.BOOLEAN, function.getType());
        assertTrue(function.getBool(new Record() {
            @Override
            public CharSequence getStrA(int col) {
                return "yk";
            }
        }));
    }

    @Test
    public void testCountUpperCase() throws SqlException {
        functions.add(new CountGroupByFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.INT));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("COUNT()", metadata, functionParser);
        assertEquals(ColumnType.LONG, function.getType());
        assertEquals(CountLongConstGroupByFunction.class, function.getClass());
    }

    @Test
    public void testDecimalConstantLargePrecision() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("12345678901234567890m", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal128Constant);
        }
    }

    @Test
    public void testDecimalConstantLeadingDecimalPoint() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction(".123m", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal16Constant);
            assertEquals(123, result.getDecimal16(null));
        }
    }

    @Test
    public void testDecimalConstantSmallPrecision() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("12m", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal8Constant);
            assertEquals(12, result.getDecimal8(null));
        }
    }

    @Test
    public void testDecimalConstantTrailingDecimalPoint() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("123.m", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal16Constant);
            assertEquals(123, result.getDecimal16(null));
        }
    }

    @Test
    public void testDecimalConstantVeryLargePrecision() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        String largeNumber = "1234567890123456789012345678901234567890m";
        try (Function result = parseFunction(largeNumber, new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal256Constant);
        }
    }

    @Test
    public void testDecimalConstantWithCapitalMSuffix() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("123.45M", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal32Constant);
            assertEquals(12345, result.getDecimal32(null));
        }
    }

    @Test
    public void testDecimalConstantWithMSuffix() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("123.45m", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal32Constant);
            assertEquals(12345, result.getDecimal32(null));
        }
    }

    @Test
    public void testDecimalConstantWithoutSuffix() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("123.45", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof DoubleConstant);
            assertEquals(123.45, result.getDouble(null), 0.001);
        }
    }

    @Test
    public void testDecimalConstantZeroValue() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("0.0m", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal8Constant);
            assertEquals(0, result.getDecimal8(null));
        }
    }

    @Test
    public void testDecimalInvalidPrecision() {
        assertFail(8, "The precision ('abc') must be a number", "decimal(abc, 3)", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalInvalidPrecisionTooBig() {
        assertFail(0, "The precision (80) must be less than 76", "decimal(80, 3)", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalInvalidPrecisionTooSmall() {
        assertFail(0, "The precision (0) must be greater than zero", "decimal(0, 3)", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalInvalidScale() {
        assertFail(12, "The scale ('abc') must be a number", "decimal(18, abc)", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalInvalidScaleTooBig() {
        assertFail(0, "The precision (18) must be greater than or equal to the scale (19)", "decimal(18, 19)", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalInvalidScaleTooSmall() {
        assertFail(12, "The scale ('-') must be a number", "decimal(18, -1)", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalType() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("decimal(5, 3)", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal32Constant);
            assertEquals(5, ColumnType.getDecimalPrecision(result.getType()));
            assertEquals(3, ColumnType.getDecimalScale(result.getType()));
        }
    }

    @Test
    public void testDecimalTypePrecisionOnly() throws SqlException {
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("decimal(5)", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal32Constant);
            assertEquals(5, ColumnType.getDecimalPrecision(result.getType()));
            assertEquals(0, ColumnType.getDecimalScale(result.getType()));
        }
    }

    @Test
    public void testDecimalTypeRaw() throws SqlException {
        functions.add(new CastIntToDecimalFunctionFactory());
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("123::decimal", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal64Constant);
            assertEquals(18, ColumnType.getDecimalPrecision(result.getType()));
            assertEquals(3, ColumnType.getDecimalScale(result.getType()));
        }
    }

    @Test
    public void testDecimalTypeRawInvalidPrecision() {
        assertFail(5, "The precision ('abc') must be a number", "123::decimal_abc_3", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalTypeRawInvalidPrecisionTooBig() {
        assertFail(5, "The precision (80) must be less than 76", "123::decimal_80_3", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalTypeRawInvalidPrecisionTooSmall() {
        assertFail(5, "The precision (0) must be greater than zero", "123::decimal_0_3", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalTypeRawInvalidScale() {
        assertFail(5, "The scale ('abc') must be a number", "123::decimal_18_abc", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalTypeRawInvalidScaleTooBig() {
        assertFail(5, "The precision (18) must be greater than or equal to the scale (19)", "123::decimal_18_19", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalTypeRawInvalidScaleTooSmall() {
        assertFail(5, "The scale ('') must be a number", "123::decimal_18_-1", new GenericRecordMetadata());
    }

    @Test
    public void testDecimalTypeRawScaleDefault() throws SqlException {
        functions.add(new CastIntToDecimalFunctionFactory());
        FunctionParser functionParser = createFunctionParser();
        try (Function result = parseFunction("123::decimal_10", new GenericRecordMetadata(), functionParser)) {
            assertTrue(result instanceof Decimal64Constant);
            assertEquals(10, ColumnType.getDecimalPrecision(result.getType()));
            assertEquals(0, ColumnType.getDecimalScale(result.getType()));
        }
    }

    @Test
    public void testEnterpriseSecurityContextRequirementClosesArgsBeforeConstruction() {
        final AtomicInteger closeCount = new AtomicInteger();
        final AtomicInteger constructionCount = new AtomicInteger();
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "tracked_arg()";
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext sqlExecutionContext
            ) {
                return new BooleanFunction() {
                    @Override
                    public void close() {
                        closeCount.incrementAndGet();
                    }

                    @Override
                    public boolean getBool(Record rec) {
                        return true;
                    }
                };
            }
        });
        functions.add(new FunctionFactory() {
            @Override
            public int getExecutionRequirements() {
                return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
            }

            @Override
            public String getSignature() {
                return "ent_secure(T)";
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext sqlExecutionContext
            ) {
                constructionCount.incrementAndGet();
                return BooleanConstant.TRUE;
            }
        });

        final boolean isAllowed = sqlExecutionContext.allowNonDeterministicFunctions();
        sqlExecutionContext.setAllowNonDeterministicFunction(false);
        try {
            try {
                parseFunction("ent_secure(tracked_arg())", new GenericRecordMetadata(), createFunctionParser());
                fail("expected enterprise security context rejection");
            } catch (SqlException e) {
                TestUtils.assertContains(
                        e.getFlyweightMessage(),
                        "administrative function cannot be used in materialized view: ent_secure"
                );
            }
            assertEquals(0, constructionCount.get());
            assertEquals(1, closeCount.get());
        } finally {
            sqlExecutionContext.setAllowNonDeterministicFunction(isAllowed);
        }
    }

    @Test
    public void testEnterpriseSecurityContextRequirementRejectedAtRefresh() throws Exception {
        // Unlike a function that discloses objects, an administrative function is rejected at refresh too:
        // it needs the Enterprise security context of a caller, which the refresh does not have.
        final AtomicInteger constructionCount = new AtomicInteger();
        functions.add(countingFactory("ent_secure()", SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT, constructionCount));
        try (SqlExecutionContext refreshContext = new MatViewRefreshLikeContext(new NoSystemAdminSecurityContext())) {
            assertParseFails(
                    "ent_secure()",
                    refreshContext,
                    0,
                    "administrative function cannot be used in materialized view: ent_secure"
            );
        }
        assertEquals(0, constructionCount.get());
    }

    @Test
    public void testEnterpriseSecurityContextRequirementRejectedBeforeConstruction() throws Exception {
        final AtomicInteger constructionCount = new AtomicInteger();
        functions.add(new FunctionFactory() {
            @Override
            public int getExecutionRequirements() {
                return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
            }

            @Override
            public String getSignature() {
                return "ent_secure()";
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext sqlExecutionContext
            ) {
                constructionCount.incrementAndGet();
                return BooleanConstant.TRUE;
            }
        });

        final boolean isAllowed = sqlExecutionContext.allowNonDeterministicFunctions();
        sqlExecutionContext.setAllowNonDeterministicFunction(false);
        try {
            try {
                parseFunction("ent_secure()", new GenericRecordMetadata(), createFunctionParser());
                fail("expected enterprise security context rejection");
            } catch (SqlException e) {
                assertEquals(0, e.getPosition());
                TestUtils.assertContains(
                        e.getFlyweightMessage(),
                        "administrative function cannot be used in materialized view: ent_secure"
                );
            }
            assertEquals(0, constructionCount.get());

            sqlExecutionContext.setLiveViewCompile(true);
            try {
                try {
                    parseFunction("ent_secure()", new GenericRecordMetadata(), createFunctionParser());
                    fail("expected enterprise security context rejection");
                } catch (SqlException e) {
                    assertEquals(0, e.getPosition());
                    TestUtils.assertContains(
                            e.getFlyweightMessage(),
                            "administrative function cannot be used in live view: ent_secure"
                    );
                }
                assertEquals(0, constructionCount.get());
            } finally {
                sqlExecutionContext.setLiveViewCompile(false);
            }
        } finally {
            sqlExecutionContext.setAllowNonDeterministicFunction(isAllowed);
        }
    }

    @Test
    public void testExplicitConstantBoolean() throws SqlException {
        testConstantPassThru(BooleanConstant.TRUE);
    }

    @Test
    public void testExplicitConstantByte() throws SqlException {
        testConstantPassThru(new ByteConstant((byte) 200));
    }

    @Test
    public void testExplicitConstantDate() throws SqlException {
        testConstantPassThru(new DateConstant(123));
    }

    @Test
    public void testExplicitConstantDouble() throws SqlException {
        testConstantPassThru(new DoubleConstant(200));
    }

    @Test
    public void testExplicitConstantFloat() throws SqlException {
        testConstantPassThru(new FloatConstant(200));
    }

    @Test
    public void testExplicitConstantGeoHash() throws SqlException, NumericException {
        int bits = 6 * 5;
        int hash = (int) GeoHashes.fromCoordinatesDeg(39.9830487269087, 0.02405432769681642, bits);
        testConstantPassThru(new GeoIntConstant(hash, ColumnType.getGeoHashTypeWithBits(bits)));
        functions.clear();
        sink.clear();
        GeoHashes.appendChars(hash, 6, sink);
    }

    @Test
    public void testExplicitConstantInt() throws SqlException {
        testConstantPassThru(new IntConstant(200));
    }

    @Test
    public void testExplicitConstantLong() throws SqlException {
        testConstantPassThru(new LongConstant(200));
    }

    @Test
    public void testExplicitConstantLong256() throws SqlException {
        CharSequence tok = "0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7";
        testConstantPassThru(new Long256Constant(Numbers.parseLong256(tok, new Long256Impl())));
    }

    @Test
    public void testExplicitConstantNull() throws SqlException {
        testConstantPassThru(NullConstant.NULL);
    }

    @Test
    public void testExplicitConstantShort() throws SqlException {
        testConstantPassThru(new ShortConstant((short) 200));
    }

    @Test
    public void testExplicitConstantStr() throws SqlException {
        testConstantPassThru(new StrConstant("abc"));
    }

    @Test
    public void testExplicitConstantTimestamp() throws SqlException {
        testConstantPassThru(new TimestampConstant(123, ColumnType.TIMESTAMP_MICRO));
    }

    @Test
    public void testFloatAndLongToDoubleCast() throws SqlException {
        assertCastToDouble(468.3, ColumnType.FLOAT, ColumnType.LONG, new Record() {
            @Override
            public float getFloat(int col) {
                return 123.3f;
            }

            @Override
            public long getLong(int col) {
                return 345;
            }
        });
    }

    @Test
    public void testFunctionDoesNotExist() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BOOLEAN));
        metadata.add(new TableColumnMetadata("c", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
        assertFail(5, "unknown function name: xyz(BOOLEAN,SYMBOL)", "a or xyz(a,c)", metadata);
    }

    @Test
    public void testFunctionFactoryException() {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                throw new RuntimeException("oops");
            }
        });
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        assertFail(0, "exception in function factory", "x()", metadata);
    }

    @Test
    public void testFunctionFactoryNullFunction() {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return null;
            }
        });
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        assertFail(0, "bad function factory (NULL), check log", "x()", metadata);
    }

    // The next three tests pin the cleanup contract of FunctionParser.checkAndCreateFunction():
    // when a factory fails to construct (throwing SqlException, throwing a generic exception, or
    // returning null), every already-parsed argument must be closed and the intended validation
    // error must survive. Functions can allocate native memory, so a fail-fast cleanup that
    // strands later arguments on a throwing close() would both leak memory and replace the real
    // error with the cleanup failure.

    @Test
    public void testFactoryGenericExceptionClosesAllArgsAndKeepsError() {
        assertFactoryFailureClosesAllArgs(
                new FunctionFactory() {
                    @Override
                    public String getSignature() {
                        return "parent(TT)";
                    }

                    @Override
                    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                        throw new RuntimeException("oops");
                    }
                },
                0,
                "exception in function factory"
        );
    }

    @Test
    public void testFactoryNullFunctionClosesAllArgsAndKeepsError() {
        assertFactoryFailureClosesAllArgs(
                new FunctionFactory() {
                    @Override
                    public String getSignature() {
                        return "parent(TT)";
                    }

                    @Override
                    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                        return null;
                    }
                },
                0,
                "bad function factory (NULL), check log"
        );
    }

    @Test
    public void testFactorySqlExceptionClosesAllArgsAndKeepsError() {
        assertFactoryFailureClosesAllArgs(
                new FunctionFactory() {
                    @Override
                    public String getSignature() {
                        return "parent(TT)";
                    }

                    @Override
                    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
                        throw SqlException.position(position).put("boom from factory");
                    }
                },
                0,
                "boom from factory"
        );
    }

    // The next three tests cover the sibling cleanup paths in FunctionParser that reject arguments
    // during resolution/validation (before any factory runs): invalidFunction(), invalidArgument(),
    // and the constant var-arg check in createFunction(). Each must close every already-parsed
    // argument (best-effort, no stranding) and keep the real error instead of a masking close()
    // failure.

    @Test
    public void testUnknownFunctionClosesArgsAndKeepsError() {
        // invalidFunction(): the function name has no overloads at all.
        assertResolutionFailureClosesArgs(2, "unknown function name", "nonexistent(bad_arg(), bad_arg())", null);
    }

    @Test
    public void testArgCountMismatchClosesArgsAndKeepsError() {
        // invalidArgument(): the function exists but no overload matches the argument count.
        assertResolutionFailureClosesArgs(2, "wrong number of arguments", "parent(bad_arg(), bad_arg())", neverInvokedFactory("parent(TTT)"));
    }

    @Test
    public void testConstVarArgViolationClosesArgsAndKeepsError() {
        // createFunction(): a constant var-arg signature fed non-constant args.
        assertResolutionFailureClosesArgs(2, "constant expected", "parent(bad_arg(), bad_arg())", neverInvokedFactory("parent(v)"));
    }

    @Test
    public void testParseCleanupClosesStackedFunctionsAndKeepsError() {
        // parseFunction()'s catch block drains functions still on the parser stack. Traversal descends
        // the rhs first, so bad_arg() (rhs) builds and is left on the stack, then boom() (lhs) fails to
        // construct; bad_arg() is released by that catch block. Its throwing close() must neither mask
        // boom()'s error nor be lost.
        final AtomicInteger closeCount = addThrowingArgFactory();
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "boom()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                throw new RuntimeException("kaboom");
            }
        });
        assertParseClosesArgsWithoutMasking("boom() or bad_arg()", 1, -1, "exception in function factory", closeCount);
    }

    @Test
    public void testFailedNestedParseKeepsOuterPendingFunctions() throws SqlException {
        // A sub-query operand compiles through a nested parseFunction() on the same parser. Traversal
        // descends the rhs first, so counted() is pending when nested() parses a missing column.
        final AtomicInteger closeCount = new AtomicInteger();
        final FunctionParser[] parser = new FunctionParser[1];
        final boolean[] isFallback = new boolean[1];
        final ExpressionNode missingColumn = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, "missing", 0, 0);
        functions.add(new OrFunctionFactory());
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "counted()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return new BooleanFunction() {
                    @Override
                    public void close() {
                        closeCount.incrementAndGet();
                    }

                    @Override
                    public boolean getBool(Record rec) {
                        return false;
                    }
                };
            }
        });
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "nested()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
                try (Function ignored = parser[0].parseFunction(missingColumn, new GenericRecordMetadata(), sqlExecutionContext)) {
                    fail("expected nested parse failure");
                } catch (SqlException e) {
                    if (!isFallback[0]) {
                        throw e;
                    }
                }
                return new BooleanFunction() {
                    @Override
                    public boolean getBool(Record rec) {
                        return true;
                    }
                };
            }
        });
        for (boolean isFallbackCase : new boolean[]{true, false}) {
            closeCount.set(0);
            isFallback[0] = isFallbackCase;
            parser[0] = createFunctionParser();
            try (Function function = parseFunction("nested() or counted()", new GenericRecordMetadata(), parser[0])) {
                assertTrue("nested failure must reach the outer parse", isFallbackCase);
                assertEquals(ColumnType.BOOLEAN, function.getType());
                // The outer traversal still owns counted(), so the failed nested parse must not close it.
                assertEquals(0, closeCount.get());
            } catch (SqlException e) {
                assertFalse("fallback must not fail the outer parse", isFallbackCase);
                TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: missing");
            }
            // Both paths close counted() exactly once: with the OR function, or in the outer parse's cleanup.
            assertEquals(1, closeCount.get());
        }
    }

    @Test
    public void testFunctionFactoryNullSignature() {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return null;
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return new IntConstant(0);
            }
        });
        FunctionParser parser = createFunctionParser();
        assertEquals(0, parser.getFunctionFactoryCache().getFunctionCount());
    }

    @Test
    public void testFunctionOverload() throws SqlException {
        functions.add(new ToStrDateFunctionFactory());
        functions.add(new ToStrTimestampFunctionFactory());
        functions.add(new ToCharBinFunctionFactory());

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.DATE));
        metadata.add(new TableColumnMetadata("b", ColumnType.TIMESTAMP));
        metadata.add(new TableColumnMetadata("c", ColumnType.BINARY));

        FunctionParser functionParser = createFunctionParser();
        Record record = new TestRecord();

        Function function = parseFunction("to_str(a, 'EE, dd-MMM-yyyy hh:mm:ss')", metadata, functionParser);
        assertEquals(ColumnType.STRING, function.getType());
        TestUtils.assertEquals("Thursday, 03-Apr-150577 02:54:03", function.getStrA(record));

        Function function2 = parseFunction("to_str(b, 'EE, dd-MMM-yyyy hh:mm:ss')", metadata, functionParser);
        assertEquals(ColumnType.STRING, function2.getType());
        TestUtils.assertEquals("Tuesday, 21-Nov-2119 07:50:58", function2.getStrA(record));

        Function function3 = parseFunction("to_char(c)", metadata, functionParser);

        String expectedBin = """
                00000000 1d 15 55 8a 17 fa d8 cc 14 ce f1 59 88 c4 91 3b
                00000010 72 db f3 04 1b c7 88 de a0 79 3c 77 15 68 61 26
                00000020 af 19 c4 95 94 36 53 49 b4 59 7e 3b 08 a1 1e 38
                00000030 8d 1b 9e f4 c8 39 09 fe d8 9d 30 78 36 6a 32 de
                00000040 e4 7c d2 35 07 42 fc 31 79 5f 8b 81 2b 93 4d 1a
                00000050 8e 78 b5 b9 11 53 d0 fb 64 bb 1a d4 f0 2d 40 e2
                00000060 4b b1 3e e3 f1 f1 1e ca 9c 1d 06 ac 37 c8 cd 82
                00000070 89 2b 4d 5f f6 46 90 c3 b3 59 8e e5 61 2f 64 0e
                00000080 2c 7f d7 6f b8 c9 ae 28 c7 84 47 dc d2 85 7f a5
                00000090 b8 7b 4a 9d 46 7c 8d dd 93 e6 d0 b3 2b 07 98 cc
                000000a0 76 48 a3 bb 64 d2 ad 49 1c f2 3c ed 39 ac a8 3b
                000000b0 a6 dc 3b 7d 2b e3 92 fe 69 38 e1 77 9a e7 0c 89
                000000c0 14 58 63 b7 c2 9f 29 8e 29 5e 69 c6 eb ea c3 c9
                000000d0 73 93 46 fe c2 d3 68 79 8b 43 1d 57 34 04 23 8d
                000000e0 d8 57 91 88 28 a5 18 93 bd 0b 61 f5 5d d0 eb 67
                000000f0 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62 28 60 b0 ec
                00000100 0b 92 58 7d 24 bc 2e 60 6a 1c 0b 20 a2 86 89 37
                00000110 11 2c 14 0c 2d 20 84 52 d9 6f 04 ab 27 47 8f 23
                00000120 3f ae 7c 9f 77 04 e9 0c ea 4e ea 8b f5 0f 2d b3
                00000130 14 33 80 c9 eb a3 67 7a 1a 79 e4 35 e4 3a dc 5c
                00000140 65 ff 27 67 77 12 54 52 d0 29 26 c5 aa da 18 ce
                00000150 5f b2 8b 5c 54 90 25 c2 20 ff 70 3a c7 8a b3 14
                00000160 cd 47 0b 0c 39 12 f7 05 10 f4 6d f1 e3 ee 58 35
                00000170 61 52 8b 0b 93 e5 57 a5 db a1 76 1c 1c 26 fb 2e
                00000180 42 fa f5 6e 8f 80 e3 54 b8 07 b1 32 57 ff 9a ef
                00000190 88 cb 4b a1 cf cf 41 7d a6 d1 3e b4 48 d4 41 9d
                000001a0 fb 49 40 44 49 96 cf 2b b3 71 a7 d5 af 11 96 37
                000001b0 08 dd 98 ef 54 88 2a a2 ad e7 d4 62 e1 4e d6 b2
                000001c0 57 5b e3 71 3d 20 e2 37 f2 64 43 84 55 a0 dd 44
                000001d0 11 e2 a3 24 4e 44 a8 0d fe 27 ec 53 13 5d b2 15
                000001e0 e7 b8 35 67 9c 94 b9 8e 28 b6 a9 17 ec 0e 01 c4
                000001f0 eb 9f 13 8f bb 2a 4b af 8f 89 df 35 8f da fe 33
                00000200 98 80 85 20 53 3b 51 9d 5d 28 ac 02 2e fe 05 3b
                00000210 94 5f ec d3 dc f8 43 b2 e3 75 62 60 af 6d 8c d8
                00000220 ac c8 46 3b 47 3c e1 72 3b 9d ef c4 4a c9 cf fb
                00000230 9d 63 ca 94 00 6b dd 18 fe 71 76 bc 45 24 cd 13
                00000240 00 7c fb 01 19 ca f2 bf 84 5a 6f 38 35 15 29 83
                00000250 1f c3 2f ed b0 ba 08 e0 2c ee 41 de b6 81 df b7
                00000260 6c 4b fb 2d 16 f3 89 a3 83 64 de d6 fd c4 5b c4
                00000270 e9 19 47 8d ad 11 bc fe b9 52 dd 4d f3 f9 76 f6
                00000280 85 ab a3 ab ee 6d 54 75 10 b3 4c 0e 8f f1 0c c5
                00000290 60 b7 d1 5a 0c e9 db 51 13 4d 59 20 c9 37 a1 00
                000002a0 f8 42 23 37 03 a1 8c 47 64 59 1a d4 ab be 30 fa
                000002b0 8d ac 3d 98 a0 ad 9a 5d df dc 72 d7 97 cb f6 2c
                000002c0 23 45 a3 76 60 15 c1 8c d9 11 69 94 3f 7d ef 3b
                000002d0 b8 be f8 a1 46 87 28 92 a3 9b e3 cb c2 64 8a b0
                000002e0 35 d8 ab 3f a1 f5 4b ea 01 c9 63 b4 fc 92 60 1f
                000002f0 df 41 ec 2c 38 88 88 e7 59 40 10 20 81 c6 3d bc
                00000300 b5 05 2b 73 51 cf c3 7e c0 1d 6c a9 65 81 ad 79
                00000310 87 fc 92 83 fc 88 f3 32 27 70 c8 01 b0 dc c9 3a
                00000320 5b 7e 0e 98 0a 8a 0b 1e c4 fd a2 9e b3 77 f8 f6
                00000330 78 09 1c 5d 88 f5 52 fd 36 02 50 d9 a0 b5 90 6c
                00000340 9c 23 22 89 99 ad f7 fe 9a 9e 1b fd a9 d7 0e 39
                00000350 5a 28 ed 97 99 d8 77 33 3f b2 67 da 98 47 47 bf
                00000360 4f ea 5f 48 ed f6 bb 28 a2 3c d0 65 5e b7 95 2e
                00000370 4a af c6 d0 19 6a de 46 04 d3 81 e7 a2 16 22 35
                00000380 3b 1c 9c 1d 5c c1 5d 2d 44 ea 00 81 c4 19 a1 ec
                00000390 74 f8 10 fc 6e 23 3d e0 2d 04 86 e7 ca 29 98 07
                000003a0 69 ca 5b d6 cf 09 69 01 b1 55 38 ad b2 4a 4e 7d
                000003b0 85 f9 39 25 42 67 78 47 b3 80 69 b9 14 d6 fc ee
                000003c0 03 22 81 b8 06 c4 06 af 38 71 1f e1 e4 91 7d e9
                000003d0 5d 4b 6a cd 4e f9 17 9e cf 6a 34 2c 37 a3 6f 2a
                000003e0 12 61 3a 9a ad 98 2e 75 52 ad 62 87 88 45 b9 9d
                000003f0 20 13 51 c0 e0 b7 a4 24 40 4d 50 b1 8c 4d 66 e8""";

        TestUtils.assertEquals(expectedBin, function3.getStrA(record));
    }

    @Test
    public void testGeoHashFunction() throws SqlException {
        functions.add(new CastStrToGeoHashFunctionFactory());

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("gh", ColumnType.getGeoHashTypeWithBits(25)));

        FunctionParser functionParser = createFunctionParser();
        Record record = new Record() {
            @Override
            public int getGeoInt(int col) {
                return (int) getLong(col);
            }

            @Override
            public long getLong(int col) {
                return 847187636514L;
            }
        };

        Function function = parseFunction("cast('sp052w92' as geohash(5c))", metadata, functionParser);
        assertEquals(ColumnType.getGeoHashTypeWithBits(25), function.getType());
        assertEquals(25854114, function.getGeoInt(record));
    }

    @Test
    public void testImplicitConstantBin() throws SqlException {
        BinFunction function = new BinFunction() {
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
                return true;
            }

            @Override
            public boolean isThreadSafe() {
                return true;
            }
        };

        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return function;
            }
        });

        assertSame(function, parseFunction("x()", new GenericRecordMetadata(), createFunctionParser()));
        assertTrue(function.isConstant());
    }

    @Test
    public void testImplicitConstantBoolean() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new BooleanFunction() {
                    @Override
                    public boolean getBool(Record rec) {
                        return false;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof BooleanConstant);
    }

    @Test
    public void testImplicitConstantByte() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new ByteFunction() {
                    @Override
                    public byte getByte(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof ByteConstant);
    }

    @Test
    public void testImplicitConstantDate() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new DateFunction() {
                    @Override
                    public long getDate(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof DateConstant);
    }

    @Test
    public void testImplicitConstantDouble() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new DoubleFunction() {
                    @Override
                    public double getDouble(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof DoubleConstant);
    }

    @Test
    public void testImplicitConstantFloat() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new FloatFunction() {
                    @Override
                    public float getFloat(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof FloatConstant);
    }

    @Test
    public void testImplicitConstantInt() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new IntFunction() {
                    @Override
                    public int getInt(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof IntConstant);
    }

    @Test
    public void testImplicitConstantLong() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new LongFunction() {
                    @Override
                    public long getLong(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof LongConstant);
    }

    @Test
    public void testImplicitConstantNull() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new StrFunction() {
                    @Override
                    public CharSequence getStrA(Record rec) {
                        return null;
                    }

                    @Override
                    public CharSequence getStrB(Record rec) {
                        return null;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertSame(StrConstant.NULL, function);
    }

    @Test
    public void testImplicitConstantNullSymbol() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new SymbolConstant(null, SymbolTable.VALUE_IS_NULL);
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof SymbolConstant);
    }

    @Test
    public void testImplicitConstantShort() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new ShortFunction() {
                    @Override
                    public short getShort(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof ShortConstant);
    }

    @Test
    public void testImplicitConstantStr() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new StrFunction() {
                    private final String x = "abc";

                    @Override
                    public CharSequence getStrA(Record rec) {
                        return x;
                    }

                    @Override
                    public CharSequence getStrB(Record rec) {
                        return x;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof StrConstant);
    }

    @Test
    public void testImplicitConstantSymbol() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new SymbolConstant("xyz", 0);
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof SymbolConstant);
    }

    @Test
    public void testImplicitConstantTimestamp() throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration1, SqlExecutionContext sqlExecutionContext) {
                return new TimestampFunction(ColumnType.TIMESTAMP_MICRO) {
                    @Override
                    public long getTimestamp(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isConstant() {
                        return true;
                    }

                    @Override
                    public boolean isThreadSafe() {
                        return true;
                    }
                };
            }
        });

        Function function = parseFunction("x()", new GenericRecordMetadata(), createFunctionParser());
        assertTrue(function instanceof TimestampConstant);
    }

    @Test
    public void testIntAndShortToDoubleCast() throws SqlException {
        assertCastToDouble(33, ColumnType.INT, ColumnType.SHORT, new Record() {
            @Override
            public int getInt(int col) {
                return 12;
            }

            @Override
            public short getShort(int col) {
                return 21;
            }
        });
    }

    @Test
    public void testIntAndShortToLongCast() throws SqlException {
        assertCastToLong(33, ColumnType.INT, ColumnType.SHORT, new Record() {
            @Override
            public int getInt(int col) {
                return 12;
            }

            @Override
            public short getShort(int col) {
                return 21;
            }
        });
    }

    @Test
    public void testInvalidColumn() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.SHORT));
        metadata.add(new TableColumnMetadata("c", ColumnType.SHORT));
        assertFail(4, "Invalid column: d", "a + d", metadata);
    }

    @Test
    public void testInvalidConstant() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BOOLEAN));
        metadata.add(new TableColumnMetadata("c", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
        assertFail(4, "invalid constant: 1c", "a + 1c", metadata);
    }

    @Test
    public void testNoArgFunction() throws SqlException {
        functions.add(new SysdateFunctionFactory());
        functions.add(new ToStrDateFunctionFactory());
        FunctionParser functionParser = new FunctionParser(
                new DefaultTestCairoConfiguration(root) {
                    @Override
                    public @NotNull MillisecondClock getMillisecondClock() {
                        return () -> {
                            try {
                                return DateFormatUtils.parseUTCDate("2018-03-04T21:40:00.000Z");
                            } catch (NumericException e) {
                                fail();
                            }
                            return 0;
                        };
                    }
                },
                new FunctionFactoryCache(configuration, functions));

        Function function = parseFunction("to_str(sysdate(), 'EE, dd-MMM-yyyy HH:mm:ss')",
                new GenericRecordMetadata(),
                functionParser
        );
        TestUtils.assertEquals("Sunday, 04-Mar-2018 21:40:00", function.getStrA(null));
    }

    @Test
    public void testNoArgFunctionDoesNotExist() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BOOLEAN));
        assertFail(5, "unknown function name", "a or xyz()", metadata);
    }

    @Test
    public void testNoArgFunctionWrongSignature() {
        functions.add(new SysdateFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BOOLEAN));
        assertFail(7, "wrong number of arguments for function `sysdate`; expected: 0, provided: 1", "a or   sysdate(a)", metadata);
    }

    @Test
    public void testNonDeterministicRejectionFreesFunctionNativeMemory() throws Exception {
        // A context that forbids non-deterministic functions (e.g. materialized-view validation)
        // rejects such a function AFTER it is successfully constructed. The rejection must close the
        // returned function - not merely free its argument list - so a function that owns native
        // memory it allocated during construction (over and above its arguments) does not leak.
        //
        // No production function currently reaches this exact path: rnd_* functions allocate lazily
        // in init() (rejected before init), and the diff's InLongConstFunction derives its
        // non-determinism from its key, which is rejected at the key node before the IN function is
        // ever built. This test therefore uses a synthetic function that both allocates native memory
        // in its constructor and reports isNonDeterministic()==true, exercising the FunctionParser
        // rejection path directly and guarding it against future functions with that shape.
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "nondet_alloc()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return new NonDeterministicAllocatingFunction();
            }
        });
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        assertMemoryLeak(() -> {
            final FunctionParser functionParser = createFunctionParser();
            final boolean allowed = sqlExecutionContext.allowNonDeterministicFunctions();
            sqlExecutionContext.setAllowNonDeterministicFunction(false);
            try {
                parseFunction("nondet_alloc()", metadata, functionParser);
                fail("expected non-deterministic rejection");
            } catch (SqlException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "non-deterministic function cannot be used in materialized view");
            } finally {
                sqlExecutionContext.setAllowNonDeterministicFunction(allowed);
            }
        });
    }

    @Test
    public void testNonDeterministicFunctionIsClosedWhenRejected() throws Exception {
        final AtomicInteger closeCount = new AtomicInteger();
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "test_non_deterministic()";
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext sqlExecutionContext
            ) {
                return new BooleanFunction() {
                    @Override
                    public void close() {
                        closeCount.incrementAndGet();
                    }

                    @Override
                    public boolean getBool(Record rec) {
                        return true;
                    }

                    @Override
                    public boolean isNonDeterministic() {
                        return true;
                    }
                };
            }
        });

        final boolean isAllowed = sqlExecutionContext.allowNonDeterministicFunctions();
        sqlExecutionContext.setAllowNonDeterministicFunction(false);
        try {
            try {
                parseFunction("test_non_deterministic()", new GenericRecordMetadata(), createFunctionParser());
                fail("expected non-deterministic function rejection");
            } catch (SqlException e) {
                assertEquals(0, e.getPosition());
                TestUtils.assertContains(
                        e.getFlyweightMessage(),
                        "non-deterministic function cannot be used in materialized view: test_non_deterministic"
                );
            }
            assertEquals(1, closeCount.get());
        } finally {
            sqlExecutionContext.setAllowNonDeterministicFunction(isAllowed);
        }
    }

    @Test
    public void testObjectDisclosingRequirementChecksSystemAdminBeforeConstruction() throws Exception {
        final AtomicInteger constructionCount = new AtomicInteger();
        functions.add(countingFactory("list_objects()", SqlExecutionRequirements.DISCLOSES_OBJECTS, constructionCount));
        try (SqlExecutionContextImpl nonAdmin = new SqlExecutionContextImpl(engine, 1).with(new NoSystemAdminSecurityContext())) {
            // outside materialized and live views, the function lists what the caller may see
            Misc.free(createFunctionParser().parseFunction(expr("list_objects()"), new GenericRecordMetadata(), nonAdmin));
            assertEquals(1, constructionCount.get());

            // NoSystemAdminSecurityContext.isSystemAdmin() is true: authorizeSystemAdmin() decides
            nonAdmin.setAllowNonDeterministicFunction(false);
            assertParseFails(
                    "list_objects()",
                    nonAdmin,
                    0,
                    "catalogue function cannot be used in materialized view without SYSTEM ADMIN: list_objects"
            );
            nonAdmin.setLiveViewCompile(true);
            try {
                assertParseFails(
                        "list_objects()",
                        nonAdmin,
                        0,
                        "catalogue function cannot be used in live view without SYSTEM ADMIN: list_objects"
                );
            } finally {
                nonAdmin.setLiveViewCompile(false);
            }
            assertEquals(1, constructionCount.get());
        }

        // a SYSTEM ADMIN may write it in a materialized view
        final boolean isAllowed = sqlExecutionContext.allowNonDeterministicFunctions();
        sqlExecutionContext.setAllowNonDeterministicFunction(false);
        try {
            Misc.free(parseFunction("list_objects()", new GenericRecordMetadata(), createFunctionParser()));
        } finally {
            sqlExecutionContext.setAllowNonDeterministicFunction(isAllowed);
        }
        assertEquals(2, constructionCount.get());

        // and the refresh, which has no caller to authorize, compiles what CREATE accepted
        try (SqlExecutionContext refreshContext = new MatViewRefreshLikeContext(new NoSystemAdminSecurityContext())) {
            Misc.free(createFunctionParser().parseFunction(expr("list_objects()"), new GenericRecordMetadata(), refreshContext));
        }
        assertEquals(3, constructionCount.get());
    }

    @Test
    public void testObjectDisclosingRequirementFromViewRejectedBeforeConstruction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE VIEW v AS (SELECT 1 x)");
            drainWalAndViewQueues();
            final ViewDefinition viewDefinition = engine.getViewGraph().getViewDefinition(engine.verifyTableName("v"));
            final AtomicInteger closeCount = new AtomicInteger();
            final AtomicInteger constructionCount = new AtomicInteger();
            functions.add(new FunctionFactory() {
                @Override
                public String getSignature() {
                    return "tracked_arg()";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext sqlExecutionContext
                ) {
                    return new BooleanFunction() {
                        @Override
                        public void close() {
                            closeCount.incrementAndGet();
                        }

                        @Override
                        public boolean getBool(Record rec) {
                            return true;
                        }
                    };
                }
            });
            functions.add(countingFactory("list_objects(T)", SqlExecutionRequirements.DISCLOSES_OBJECTS, constructionCount));
            // Neither a SYSTEM ADMIN at CREATE nor the refresh may use the function when a regular view
            // writes it: the definition of the view may change after CREATE.
            try (
                    SqlExecutionContextImpl admin = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE);
                    SqlExecutionContextImpl refreshContext = new MatViewRefreshLikeContext(AllowAllSecurityContext.INSTANCE)
            ) {
                admin.setAllowNonDeterministicFunction(false);
                for (SqlExecutionContextImpl context : new SqlExecutionContextImpl[]{admin, refreshContext}) {
                    context.setTableFunctionView(new SqlExecutionContext.TableFunctionView(viewDefinition, false));
                    try {
                        assertParseFails(
                                "list_objects(tracked_arg())",
                                context,
                                0,
                                "catalogue function from view v cannot be used in materialized view: list_objects"
                        );
                    } finally {
                        context.setTableFunctionView(null);
                    }
                }
            }
            assertEquals(0, constructionCount.get());
            assertEquals(2, closeCount.get());
        });
    }

    @Test
    public void testOverloadBetweenNullAndAnyType() {
        for (short type = ColumnType.BOOLEAN; type < ColumnType.NULL; type++) {
            String msg = "type: " + ColumnType.nameOf(type) + "(" + type + ")";
            if (type == ColumnType.STRING || type == ColumnType.SYMBOL) {
                assertEquals(msg, -1, ColumnType.overloadDistance(ColumnType.NULL, type));
            } else if (type == ColumnType.CURSOR) {
                // a NULL literal is a scalar, never a cursor (scalar sub-query), so it must not overload to CURSOR
                assertEquals(msg, OVERLOAD_NONE, ColumnType.overloadDistance(ColumnType.NULL, type));
            } else {
                assertEquals(msg, 0, ColumnType.overloadDistance(ColumnType.NULL, type));
            }
            assertEquals(msg, OVERLOAD_NONE, ColumnType.overloadDistance(type, ColumnType.NULL));
        }
    }

    @Test
    public void testPassColumnToConstVarArgFunction() {
        functions.add(new InStrFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.STRING));
        metadata.add(new TableColumnMetadata("b", ColumnType.STRING));
        assertFail(6, "constant expected", "a in (b, 'y')", metadata);
    }

    @Test
    public void testPassNaNAsShort() {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x(E)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return null;
            }
        });

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        try {
            parseFunction("x(NaN)", metadata, createFunctionParser());
            fail();
        } catch (SqlException e) {
            assertEquals(0, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "bad function factory (NULL), check log");
        }
    }

    @Test
    public void testPassVarToConstArg() {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x(i)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return null;
            }
        });

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.INT));
        try {
            parseFunction("x(a)", metadata, createFunctionParser());
            fail();
        } catch (SqlException e) {
            assertEquals(2, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "argument type mismatch for function `x` at #1 expected: INT constant, actual: INT");
        }
    }

    @Test
    public void testRandomFunctionDefaultsToNonDeterministicAndUnstable() throws Exception {
        functions.add(new RndIntervalFunctionFactory());
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "random_only()";
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext sqlExecutionContext
            ) {
                return new IntFunction() {
                    @Override
                    public int getInt(Record rec) {
                        return 0;
                    }

                    @Override
                    public boolean isRandom() {
                        return true;
                    }
                };
            }
        });

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final FunctionParser parser = createFunctionParser();
        try (Function rndInterval = parseFunction("rnd_interval()", metadata, parser)) {
            assertTrue(rndInterval.isRandom());
            assertTrue(rndInterval.isNonDeterministic());
            assertFalse(rndInterval.isStableWithinExecution());
        }
        try (Function randomOnly = parseFunction("random_only()", metadata, parser)) {
            assertTrue(randomOnly.isRandom());
            assertTrue(randomOnly.isNonDeterministic());
            assertFalse(randomOnly.isStableWithinExecution());
        }
        try (Function explicitDetRandom = new IntFunction() {
            @Override
            public int getInt(Record rec) {
                return 0;
            }

            @Override
            public boolean isNonDeterministic() {
                return false;
            }

            @Override
            public boolean isRandom() {
                return true;
            }
        }) {
            assertFalse(explicitDetRandom.isStableWithinExecution());
        }

        final boolean isAllowed = sqlExecutionContext.allowNonDeterministicFunctions();
        sqlExecutionContext.setAllowNonDeterministicFunction(false);
        try {
            assertParseFails(
                    "rnd_interval()",
                    sqlExecutionContext,
                    0,
                    "non-deterministic function cannot be used in materialized view: rnd_interval"
            );
            assertParseFails(
                    "random_only()",
                    sqlExecutionContext,
                    0,
                    "non-deterministic function cannot be used in materialized view: random_only"
            );
        } finally {
            sqlExecutionContext.setAllowNonDeterministicFunction(isAllowed);
        }
    }

    @Test
    public void testSignatureBeginsWithDigit() throws SqlException {
        assertSignatureFailure("1x()");
    }

    @Test
    public void testSignatureEmptyFunctionName() throws SqlException {
        assertSignatureFailure("(B)");
    }

    @Test
    public void testSignatureIllegalArgumentType() throws SqlException {
        assertSignatureFailure("x(By)");
    }

    @Test
    public void testSignatureIllegalCharacter() throws SqlException {
        assertSignatureFailure("x'x()");
    }

    @Test
    public void testSignatureIllegalName1() throws SqlException {
        assertSignatureFailure("/*()");
    }

    @Test
    public void testSignatureIllegalName2() throws SqlException {
        assertSignatureFailure("--()");
    }

    @Test
    public void testSignatureMissingCloseBrace() throws SqlException {
        assertSignatureFailure("a(");
    }

    @Test
    public void testSignatureMissingOpenBrace() throws SqlException {
        assertSignatureFailure("x");
    }

    @Test
    public void testSimpleFunction() throws SqlException {
        assertCastToDouble(13.1, ColumnType.DOUBLE, ColumnType.DOUBLE, new Record() {
            @Override
            public double getDouble(int col) {
                if (col == 0) {
                    return 5.3;
                }
                return 7.8;
            }
        });
    }

    @Test
    public void testSymbolFunction() throws SqlException {
        functions.add(new LengthStrFunctionFactory());
        functions.add(new LengthSymbolFunctionFactory());
        functions.add(new SubIntFunctionFactory());

        FunctionParser functionParser = createFunctionParser();
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.STRING));
        metadata.add(new TableColumnMetadata("b", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));

        final Function function = parseFunction("length(b) - length(a)",
                metadata,
                functionParser
        );

        String symbolValue = "EFGHT";

        Record record = new Record() {
            @Override
            public int getInt(int col) {
                return 0;
            }

            @Override
            public CharSequence getStrA(int col) {
                return "ABC";
            }

            @Override
            public int getStrLen(int col) {
                return getStrA(col).length();
            }

            @Override
            public CharSequence getSymA(int col) {
                return symbolValue;
            }
        };

        function.init(new SymbolTableSource() {
                          @Override
                          public SymbolTable getSymbolTable(int columnIndex) {
                              return new SymbolTable() {
                                  @Override
                                  public CharSequence valueBOf(int key) {
                                      return symbolValue;
                                  }

                                  @Override
                                  public CharSequence valueOf(int key) {
                                      return symbolValue;
                                  }
                              };
                          }

                          @Override
                          public SymbolTable newSymbolTable(int columnIndex) {
                              return getSymbolTable(columnIndex);
                          }
                      }
                , sqlExecutionContext);

        assertEquals(2, function.getInt(record));

        Function function1 = parseFunction("length(null)", metadata, functionParser);
        assertEquals(-1, function1.getInt(record));

        Function function2 = parseFunction("length(NULL)", metadata, functionParser);
        assertEquals(-1, function2.getInt(record));
    }

    @Test
    public void testTooFewArguments() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.SHORT));
        assertFail(2, "too few arguments for '+' [found=1,expected=2]", "a + ", metadata);
    }

    @Test
    public void testUndefinedBindVariableAmbiguouslyMatched() throws SqlException {
        bindVariableService.clear();
        functions.add(new EqIntFunctionFactory());
        functions.add(new EqDoubleFunctionFactory());
        functions.add(new EqLongFunctionFactory());
        try (Function f = parseFunction("$2 = $1", null, createFunctionParser())) {
            TestUtils.assertContains(f.getClass().getCanonicalName(), "io.questdb.griffin.engine.functions.eq.EqDoubleFunctionFactory.Func");
        }
        assertEquals(ColumnType.DOUBLE, bindVariableService.getFunction(0).getType());
        assertEquals(ColumnType.DOUBLE, bindVariableService.getFunction(1).getType());
    }

    @Test
    public void testUndefinedBindVariableDefineBinary() throws SqlException {
        assertBindVariableTypes(
                "to_char($1)",
                new ToCharBinFunctionFactory(),
                "io.questdb.griffin.engine.functions.str.ToCharBinFunctionFactory.ToCharBinFunc",
                ColumnType.BINARY
        );
    }

    @Test
    public void testUndefinedBindVariableDefineBoolean() throws SqlException {
        assertBindVariableTypes(
                "not($1)",
                new NotFunctionFactory(),
                "io.questdb.griffin.engine.functions.bool.NotFunctionFactory.Func",
                ColumnType.BOOLEAN
        );
    }

    @Test
    public void testUndefinedBindVariableDefineCursor() {
        bindVariableService.clear();
        functions.add(new CursorDereferenceFunctionFactory());
        try (Function ignored = parseFunction("($1).n", null, createFunctionParser())) {
            fail();
        } catch (SqlException e) {
            assertEquals(1, e.getPosition());
        }
    }

    @Test
    public void testUndefinedBindVariableDefineDate() throws SqlException {
        assertBindVariableTypes(
                "min($1)",
                new MinDateGroupByFunctionFactory(),
                "io.questdb.griffin.engine.functions.groupby.MinDateGroupByFunction",
                ColumnType.DATE
        );
    }

    @Test
    public void testUndefinedBindVariableDefineFloat() throws SqlException {
        assertBindVariableTypes(
                "min($1)",
                new MinFloatGroupByFunctionFactory(),
                "io.questdb.griffin.engine.functions.groupby.MinFloatGroupByFunction",
                ColumnType.FLOAT
        );
    }

    @Test
    public void testUndefinedBindVariableDefineInt() throws SqlException {
        assertBindVariableTypes(
                "$2 = $1",
                new EqIntFunctionFactory(),
                "io.questdb.griffin.engine.functions.eq.EqIntFunctionFactory.Func",
                ColumnType.INT,
                ColumnType.INT
        );
    }

    @Test
    public void testUndefinedBindVariableDefineLong256() throws SqlException {
        assertBindVariableTypes(
                "count_distinct($1)",
                new CountDistinctLong256GroupByFunctionFactory(),
                "io.questdb.griffin.engine.functions.groupby.CountDistinctLong256GroupByFunction",
                ColumnType.LONG256
        );

        assertBindVariableTypes(
                "count(distinct $1)",
                new CountDistinctLong256GroupByFunctionFactory(),
                "io.questdb.griffin.engine.functions.groupby.CountDistinctLong256GroupByFunction",
                ColumnType.LONG256
        );

    }

    @Test
    public void testUndefinedBindVariableDefineShort() throws SqlException {
        assertBindVariableTypes(
                "abs($1)",
                new AbsShortFunctionFactory(),
                "io.questdb.griffin.engine.functions.math.AbsShortFunctionFactory.AbsFunction",
                ColumnType.SHORT
        );
    }

    @Test
    public void testUndefinedBindVariableDefineStr() throws SqlException {
        assertBindVariableTypes(
                "length($1)",
                new LengthStrFunctionFactory(),
                "io.questdb.griffin.engine.functions.str.LengthStrFunctionFactory.Func",
                ColumnType.STRING
        );
    }

    @Test
    public void testUndefinedBindVariableDefineSymbol() throws SqlException {
        assertBindVariableTypes(
                "length($1)",
                new LengthSymbolFunctionFactory(),
                "io.questdb.griffin.engine.functions.str.LengthSymbolFunctionFactory.LengthSymbolVFunc",
                ColumnType.STRING
        );
    }

    @Test
    public void testUndefinedBindVariableDefineTimestamp() throws SqlException {
        assertBindVariableTypes(
                "min($1)",
                new MinTimestampGroupByFunctionFactory(),
                "io.questdb.griffin.engine.functions.groupby.MinTimestampGroupByFunction",
                ColumnType.TIMESTAMP
        );
    }

    @Test
    public void testUndefinedBindVariableDefineVarArg() {
        // not defined
        bindVariableService.clear();
        functions.add(new SwitchFunctionFactory());
        try {
            parseFunction("case $1 when 'A' then $3 else $4 end", null, createFunctionParser());
            fail();
        } catch (SqlException e) {
            assertEquals(5, e.getPosition());
            TestUtils.assertContains("bind variable is not supported here, please use column instead", e.getFlyweightMessage());
        }
    }

    @Test
    public void testUndefinedBindVariableExactlyMatched() throws SqlException {
        bindVariableService.clear();
        functions.add(new EqIntFunctionFactory());
        functions.add(new EqDoubleFunctionFactory());
        functions.add(new EqLongFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.LONG));
        try (Function f = parseFunction("a = $1", metadata, createFunctionParser())) {
            TestUtils.assertContains(f.getClass().getCanonicalName(), "io.questdb.griffin.engine.functions.eq.EqLongFunctionFactory.Func");
        }
        assertEquals(ColumnType.LONG, bindVariableService.getFunction(0).getType());
    }

    @Test
    public void testUndefinedBindVariableFuzzyMatched() throws SqlException {
        bindVariableService.clear();
        functions.add(new EqIntFunctionFactory());
        functions.add(new EqDoubleFunctionFactory());
        functions.add(new EqLongFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.FLOAT));
        try (Function f = parseFunction("a = $1", metadata, createFunctionParser())) {
            TestUtils.assertContains(f.getClass().getCanonicalName(), "io.questdb.griffin.engine.functions.eq.EqDoubleFunctionFactory.Func");
        }
        assertEquals(ColumnType.DOUBLE, bindVariableService.getFunction(0).getType());
    }

    @Test
    public void testParseFunctionTrackingVarSizeArgumentBasicAndEdges() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
            metadata.add(new TableColumnMetadata("w", ColumnType.INT));
            metadata.add(new TableColumnMetadata("str_col", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("vch_col", ColumnType.VARCHAR));

            bindVariableService.clear();
            bindVariableService.setStr(0, "ABC");

            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());

            // null node returns null and leaves hasVarSizeArgument() false.
            assertNull(parser.parseFunctionTrackingVarSizeArgument(null, metadata, sqlExecutionContext));
            assertFalse(parser.hasVarSizeArgument());

            // argCount == 0 leaves: LITERAL, CONSTANT, BIND_VARIABLE, 0-arg FUNCTION.
            for (String leaf : new String[]{"s", "'abc'", "$1", "now()"}) {
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(expr(leaf), metadata, sqlExecutionContext)) {
                    assertNotNull(leaf, fn);
                    assertFalse(leaf, parser.hasVarSizeArgument());
                }
            }

            // Expressions without a non-boolean consumer of a column-derived var-size value.
            for (String cheap : new String[]{
                    "lower(s) = 'a'",
                    "lower(s) = upper(s)",
                    "NOT (lower(s) = 'a' OR s::VARCHAR <> 'b')",
                    "length(lower('ABC')) > 0",
                    "length(lower($1)) > 0",
                    "length(str_col) > 0",
                    "vch_col ~ 'a'",
                    "abs(w + 1) > 0",
                    "coalesce(w + 1, 0, 1) > 0",
                    "CASE WHEN 1 > 0 THEN 'aa' ELSE 'bb' END ~ 'a'",
            }) {
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(expr(cheap), metadata, sqlExecutionContext)) {
                    assertNotNull(cheap, fn);
                    assertFalse(cheap, parser.hasVarSizeArgument());
                }
            }

            // Expressions where a non-boolean operation consumes a column-derived var-size value
            // across paramCount 1, 2, and >= 3, including NODE_FLAG_HAS_COLUMN propagated through a boolean op.
            for (String expensive : new String[]{
                    "length(lower(s)) > 0",
                    "lower(s) ~ 'a'",
                    "concat('a', 'b', lower(s)) = 'aba'",
                    "CASE WHEN w > 0 THEN lower(s) ELSE 'b' END = 'a'",
                    "coalesce(length(lower(s)), 0, 1) > 0",
                    "CASE WHEN w > 0 THEN 'aa' ELSE 'bb' END ~ 'a'",
            }) {
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(expr(expensive), metadata, sqlExecutionContext)) {
                    assertNotNull(expensive, fn);
                    assertTrue(expensive, parser.hasVarSizeArgument());
                }
            }

            // Non-tracking parseFunction resets hasVarSizeArgument() to false.
            try (Function fn = parser.parseFunction(expr("length(lower(s)) > 0"), metadata, sqlExecutionContext)) {
                assertNotNull(fn);
                assertFalse(parser.hasVarSizeArgument());
            }

            // clear() resets hasVarSizeArgument() to false.
            try (Function fn = parser.parseFunctionTrackingVarSizeArgument(expr("length(lower(s)) > 0"), metadata, sqlExecutionContext)) {
                assertNotNull(fn);
                assertTrue(parser.hasVarSizeArgument());
            }
            parser.clear();
            assertFalse(parser.hasVarSizeArgument());

            // Synthetic OPERATION "||" ASTs exercising reassociateConstants:
            // Unquoted non-numeric constants (null) are reassociation-safe:
            // (s || null) || null = 'x' reassociates to s || (null || null) = 'x' (cheap: constant child);
            // Quoted literals ('a', 'b') are marked widening and do not reassociate:
            // (s || 'a') || 'b' = 'x' and (s || null) || s = 'x' stay expensive (column-derived var-size child under ||).
            functions.add(new EqStrFunctionFactory());
            functions.add(new FunctionFactory() {
                @Override
                public String getSignature() {
                    return "||(SS)";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) {
                    final Function l = args.getQuick(0);
                    final Function r = args.getQuick(1);
                    return new StrFunction() {
                        @Override
                        public CharSequence getStrA(Record rec) {
                            return String.valueOf(l.getStrA(rec)) + r.getStrA(rec);
                        }

                        @Override
                        public CharSequence getStrB(Record rec) {
                            return getStrA(rec);
                        }

                        @Override
                        public boolean isConstant() {
                            return l.isConstant() && r.isConstant();
                        }
                    };
                }
            });
            final FunctionParser synthParser = createFunctionParser();

            final ExpressionNode reassociatedEq = binaryOp("=",
                    binaryOp("||", binaryOp("||", literalNode("s"), constNode("null")), constNode("null")),
                    constNode("'x'"));
            try (Function fn = synthParser.parseFunctionTrackingVarSizeArgument(reassociatedEq, metadata, sqlExecutionContext)) {
                assertNotNull(fn);
                assertFalse(synthParser.hasVarSizeArgument());
            }

            final ExpressionNode quotedNotReassociatedEq = binaryOp("=",
                    binaryOp("||", binaryOp("||", literalNode("s"), constNode("'a'")), constNode("'b'")),
                    constNode("'x'"));
            try (Function fn = synthParser.parseFunctionTrackingVarSizeArgument(quotedNotReassociatedEq, metadata, sqlExecutionContext)) {
                assertNotNull(fn);
                assertTrue(synthParser.hasVarSizeArgument());
            }

            final ExpressionNode nonReassociatedEq = binaryOp("=",
                    binaryOp("||", binaryOp("||", literalNode("s"), constNode("null")), literalNode("s")),
                    constNode("'x'"));
            try (Function fn = synthParser.parseFunctionTrackingVarSizeArgument(nonReassociatedEq, metadata, sqlExecutionContext)) {
                assertNotNull(fn);
                assertTrue(synthParser.hasVarSizeArgument());
            }
        });
    }

    @Test
    public void testParseFunctionTrackingVarSizeArgumentFailureAndReentrancy() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
            metadata.add(new TableColumnMetadata("w", ColumnType.INT));

            final var factories = engine.getFunctionFactoryCache().getFactories();
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public String getSignature() {
                    return "test_accept_cursor(C)";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) {
                    final Function cursorArg = args.getQuick(0);
                    return new BooleanFunction() {
                        @Override
                        public void close() {
                            Misc.free(cursorArg);
                        }

                        @Override
                        public boolean getBool(Record rec) {
                            return true;
                        }
                    };
                }
            }));
            assertNull(factories.get("test_accept_cursor"));
            factories.put("test_accept_cursor", descriptors);

            final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final int[] nestedMode = {0};
            final boolean[] nestedObservedHasVarSize = {false};
            final boolean[] nestedCaughtFailure = {false};
            try (SqlCodeGenerator stubGen = new SqlCodeGenerator(
                    configuration,
                    parser,
                    new PostOrderTreeTraversalAlgo(),
                    new ObjectPool<>(QueryColumn.FACTORY, 4),
                    new ObjectPool<>(ExpressionNode.FACTORY, 4),
                    null,
                    null
            ) {
                @Override
                public RecordCursorFactory generate(@Transient IQueryModel model, @Transient SqlExecutionContext executionContext) throws SqlException {
                    switch (nestedMode[0]) {
                        case 1 -> {
                            // Succeeding inner tracking parse with var-size argument (built without touching compiler pool).
                            final ExpressionNode innerExpr = binaryOp(">", unaryFn("length", unaryFn("lower", literalNode("s"))), constNode("0"));
                            try (Function inner = parser.parseFunctionTrackingVarSizeArgument(innerExpr, metadata, executionContext)) {
                                assertNotNull(inner);
                                nestedObservedHasVarSize[0] = parser.hasVarSizeArgument();
                            }
                        }
                        case 2 -> {
                            // Succeeding inner non-tracking parse.
                            final ExpressionNode innerExpr = binaryOp(">", literalNode("w"), constNode("0"));
                            try (Function inner = parser.parseFunction(innerExpr, metadata, executionContext)) {
                                assertNotNull(inner);
                                nestedObservedHasVarSize[0] = parser.hasVarSizeArgument();
                            }
                        }
                        case 3 -> {
                            // Failing inner tracking parse that pushes partial var-size flags, then caught by caller.
                            final ExpressionNode innerExpr = binaryOp("+", unaryFn("length", unaryFn("lower", literalNode("s"))), literalNode("missing_col"));
                            try {
                                Misc.free(parser.parseFunctionTrackingVarSizeArgument(innerExpr, metadata, executionContext));
                                fail("expected inner parse failure");
                            } catch (SqlException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: missing_col");
                                assertFalse(parser.hasVarSizeArgument());
                                nestedCaughtFailure[0] = true;
                            }
                        }
                        default -> fail("unexpected nestedMode: " + nestedMode[0]);
                    }
                    return select("SELECT 1");
                }
            }) {
                parser.setSqlCodeGenerator(stubGen);

                // (1) Top-level parse failure leaves hasVarSizeArgument == false and restores stacks cleanly.
                try {
                    Misc.free(parser.parseFunctionTrackingVarSizeArgument(expr("length(lower(s)) + nonexistent"), metadata, sqlExecutionContext));
                    fail("expected SqlException");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: nonexistent");
                }
                assertFalse(parser.hasVarSizeArgument());
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(expr("length(lower(s)) > 0"), metadata, sqlExecutionContext)) {
                    assertNotNull(fn);
                    assertTrue(parser.hasVarSizeArgument());
                }
                try (Function fn = parser.parseFunction(expr("w > 0"), metadata, sqlExecutionContext)) {
                    assertNotNull(fn);
                    assertFalse(parser.hasVarSizeArgument());
                }

                // (2) Nested succeeding tracking parse (true) inside outer tracking parse (false).
                nestedMode[0] = 1;
                nestedObservedHasVarSize[0] = false;
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(
                        binaryOp("and", binaryOp(">", literalNode("w"), constNode("0")), cursorCallNode("test_accept_cursor")),
                        metadata,
                        sqlExecutionContext
                )) {
                    assertNotNull(fn);
                    assertTrue(nestedObservedHasVarSize[0]);
                    assertFalse(parser.hasVarSizeArgument());
                }

                // (3) Nested succeeding non-tracking parse inside outer tracking parse (true).
                nestedMode[0] = 2;
                nestedObservedHasVarSize[0] = true;
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(
                        binaryOp("and", binaryOp(">", unaryFn("length", unaryFn("lower", literalNode("s"))), constNode("0")), cursorCallNode("test_accept_cursor")),
                        metadata,
                        sqlExecutionContext
                )) {
                    assertNotNull(fn);
                    assertFalse(nestedObservedHasVarSize[0]);
                    assertTrue(parser.hasVarSizeArgument());
                }

                // (4) Nested failing tracking parse caught by caller, inside outer tracking parse (true).
                nestedMode[0] = 3;
                nestedCaughtFailure[0] = false;
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(
                        binaryOp("and", binaryOp(">", unaryFn("length", unaryFn("lower", literalNode("s"))), constNode("0")), cursorCallNode("test_accept_cursor")),
                        metadata,
                        sqlExecutionContext
                )) {
                    assertNotNull(fn);
                    assertTrue(nestedCaughtFailure[0]);
                    assertTrue(parser.hasVarSizeArgument());
                }

                // (5) Nested failing tracking parse caught by caller, inside outer tracking parse (false).
                nestedMode[0] = 3;
                nestedCaughtFailure[0] = false;
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(
                        binaryOp("and", binaryOp(">", literalNode("w"), constNode("0")), cursorCallNode("test_accept_cursor")),
                        metadata,
                        sqlExecutionContext
                )) {
                    assertNotNull(fn);
                    assertTrue(nestedCaughtFailure[0]);
                    assertFalse(parser.hasVarSizeArgument());
                }

                // (6) Nested succeeding tracking parse (true), followed by outer sibling failure:
                // outer throws SqlException and leaves hasVarSizeArgument == false.
                nestedMode[0] = 1;
                nestedObservedHasVarSize[0] = false;
                try {
                    Misc.free(parser.parseFunctionTrackingVarSizeArgument(
                            binaryOp("and", binaryOp(">", literalNode("nonexistent"), constNode("0")), cursorCallNode("test_accept_cursor")),
                            metadata,
                            sqlExecutionContext
                    ));
                    fail("expected outer parse failure");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: nonexistent");
                }
                assertTrue(nestedObservedHasVarSize[0]);
                assertFalse(parser.hasVarSizeArgument());

                // (7) Nested re-entrancy with non-empty nodeFlagsStack (nodeFlagsDepth > 0):
                // PostOrderTreeTraversalAlgo visits rhs before lhs, so rhs pushes outer flags onto
                // nodeFlagsStack before lhs triggers the nested parse.
                for (int mode : new int[]{1, 2, 3}) {
                    nestedMode[0] = mode;
                    nestedObservedHasVarSize[0] = mode == 2;
                    nestedCaughtFailure[0] = false;
                    try (Function fn = parser.parseFunctionTrackingVarSizeArgument(
                            binaryOp("and", cursorCallNode("test_accept_cursor"), binaryOp(">", unaryFn("length", unaryFn("lower", literalNode("s"))), constNode("0"))),
                            metadata,
                            sqlExecutionContext
                    )) {
                        assertNotNull(fn);
                        if (mode == 1) {
                            assertTrue(nestedObservedHasVarSize[0]);
                        } else if (mode == 2) {
                            assertFalse(nestedObservedHasVarSize[0]);
                        } else {
                            assertTrue(nestedCaughtFailure[0]);
                        }
                        assertTrue(parser.hasVarSizeArgument());
                    }
                }
                for (int mode : new int[]{1, 3}) {
                    nestedMode[0] = mode;
                    nestedObservedHasVarSize[0] = false;
                    nestedCaughtFailure[0] = false;
                    try (Function fn = parser.parseFunctionTrackingVarSizeArgument(
                            binaryOp("and", cursorCallNode("test_accept_cursor"), binaryOp(">", literalNode("w"), constNode("0"))),
                            metadata,
                            sqlExecutionContext
                    )) {
                        assertNotNull(fn);
                        if (mode == 1) {
                            assertTrue(nestedObservedHasVarSize[0]);
                        } else {
                            assertTrue(nestedCaughtFailure[0]);
                        }
                        assertFalse(parser.hasVarSizeArgument());
                    }
                }

                // (8) Outer non-tracking parseFunction containing a nested tracking parse that sets
                // hasVarSizeArgument = true: inner observes true, outer clears it back to false.
                nestedMode[0] = 1;
                nestedObservedHasVarSize[0] = false;
                try (Function fn = parser.parseFunction(
                        binaryOp("and", binaryOp(">", literalNode("w"), constNode("0")), cursorCallNode("test_accept_cursor")),
                        metadata,
                        sqlExecutionContext
                )) {
                    assertNotNull(fn);
                    assertTrue(nestedObservedHasVarSize[0]);
                    assertFalse(parser.hasVarSizeArgument());
                }

                // (9) Subsequent tracking and non-tracking parses still work cleanly.
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(expr("length(lower(s)) > 0"), metadata, sqlExecutionContext)) {
                    assertNotNull(fn);
                    assertTrue(parser.hasVarSizeArgument());
                }
                try (Function fn = parser.parseFunctionTrackingVarSizeArgument(expr("w > 0"), metadata, sqlExecutionContext)) {
                    assertNotNull(fn);
                    assertFalse(parser.hasVarSizeArgument());
                }
            } finally {
                parser.setSqlCodeGenerator(null);
                factories.remove("test_accept_cursor");
            }
        });
    }

    @Test
    public void testVarArgFunction() throws SqlException {
        functions.add(new InStrFunctionFactory());

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.STRING));

        FunctionParser functionParser = createFunctionParser();
        Record record = new Record() {
            @Override
            public CharSequence getStrA(int col) {
                return "YZ";
            }
        };

        Function function = parseFunction("a in ('XY', 'YZ')", metadata, functionParser);
        assertEquals(ColumnType.BOOLEAN, function.getType());
        assertTrue(function.getBool(record));
    }

    @Test
    public void testVarArgFunctionNoArg() {
        functions.add(new InStrFunctionFactory());

        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.STRING));

        FunctionParser functionParser = createFunctionParser();

        try {
            parseFunction("a in ()", metadata, functionParser);
            fail();
        } catch (SqlException e) {
            assertEquals("[2] too few arguments for 'in'", e.getMessage());
        }
    }

    private void assertBindVariableTypes(
            String expr,
            FunctionFactory factory,
            CharSequence expectedFunctionClass,
            int... expectedTypes
    ) throws SqlException {
        bindVariableService.clear();
        functions.add(factory);
        try (Function f = parseFunction(expr, null, createFunctionParser())) {
            TestUtils.assertContains(f.getClass().getCanonicalName(), expectedFunctionClass);
        }

        for (int i = 0, n = expectedTypes.length; i < n; i++) {
            final int expected = expectedTypes[i];
            if (expected > -1) {
                final int actual = bindVariableService.getFunction(i).getType();
                if (expected != actual) {
                    fail("type mismatch [expected=" + ColumnType.nameOf(expected) + ", actual=" + ColumnType.nameOf(actual) + ", i=" + i + "]");
                }
            }
        }
    }

    private void assertCastToDouble(double expected, int type1, int type2, Record record) throws SqlException {
        functions.add(new AddDoubleFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", type1));
        metadata.add(new TableColumnMetadata("b", type2));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("a+b", metadata, functionParser);
        assertEquals(ColumnType.DOUBLE, function.getType());
        assertEquals(expected, function.getDouble(record), 0.00001);
    }

    private void assertCastToFloat(Record record) throws SqlException {
        functions.add(new AddFloatFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BYTE));
        metadata.add(new TableColumnMetadata("b", ColumnType.SHORT));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("a+b", metadata, functionParser);
        assertEquals(ColumnType.FLOAT, function.getType());
        assertEquals((float) 33, function.getFloat(record), 0.00001);
    }

    private void assertCastToLong(long expected, int type1, int type2, Record record) throws SqlException {
        functions.add(new AddLongFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", type1));
        metadata.add(new TableColumnMetadata("b", type2));
        FunctionParser functionParser = createFunctionParser();
        Function function = parseFunction("a+b", metadata, functionParser);
        assertEquals(ColumnType.LONG, function.getType());
        assertEquals(expected, function.getLong(record));
    }

    private static ExpressionNode binaryOp(String token, ExpressionNode lhs, ExpressionNode rhs) {
        final ExpressionNode node = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.OPERATION, token, 0, 0);
        node.paramCount = 2;
        node.lhs = lhs;
        node.rhs = rhs;
        return node;
    }

    private static ExpressionNode constNode(String token) {
        return ExpressionNode.FACTORY.newInstance().of(ExpressionNode.CONSTANT, token, 0, 0);
    }

    private static ExpressionNode cursorCallNode(String fnName) {
        final ExpressionNode queryNode = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.QUERY, null, 0, 0);
        queryNode.queryModel = QueryModel.FACTORY.newInstance();
        final ExpressionNode callNode = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.FUNCTION, fnName, 0, 0);
        callNode.paramCount = 1;
        callNode.rhs = queryNode;
        return callNode;
    }

    private static ExpressionNode literalNode(String token) {
        return ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, token, 0, 0);
    }

    private static ExpressionNode unaryFn(String fnName, ExpressionNode arg) {
        final ExpressionNode node = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.FUNCTION, fnName, 0, 0);
        node.paramCount = 1;
        node.rhs = arg;
        return node;
    }

    // Registers a bad_arg() factory whose function's close() throws, simulating an
    // allocating/cursor argument that fails to release cleanly, and returns the shared close counter.
    private static AtomicInteger addThrowingArgFactory() {
        final AtomicInteger closeCount = new AtomicInteger();
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "bad_arg()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return new BooleanFunction() {
                    @Override
                    public void close() {
                        closeCount.incrementAndGet();
                        throw new RuntimeException("arg close boom");
                    }

                    @Override
                    public boolean getBool(Record rec) {
                        return false;
                    }
                };
            }
        });
        return closeCount;
    }

    // A factory with the given execution requirements that counts the functions it constructs.
    private static FunctionFactory countingFactory(String signature, int executionRequirements, AtomicInteger constructionCount) {
        return new FunctionFactory() {
            @Override
            public int getExecutionRequirements() {
                return executionRequirements;
            }

            @Override
            public String getSignature() {
                return signature;
            }

            @Override
            public Function newInstance(
                    int position,
                    ObjList<Function> args,
                    IntList argPositions,
                    CairoConfiguration configuration,
                    SqlExecutionContext sqlExecutionContext
            ) {
                constructionCount.incrementAndGet();
                return BooleanConstant.TRUE;
            }
        };
    }

    // A parent factory that matches on signature but must never have newInstance() invoked, used for
    // resolution/validation failures that reject arguments before the factory ever runs.
    private static FunctionFactory neverInvokedFactory(String signature) {
        return new FunctionFactory() {
            @Override
            public String getSignature() {
                return signature;
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                throw new AssertionError("newInstance() must not be called on a resolution-failure path");
            }
        };
    }

    // Shared assertion: parsing the expression must fail with expectedMessage (never replaced by an
    // arg close() failure), close exactly expectedCloses args (best-effort cleanup does not strand
    // later args), and preserve the close failure as a suppressed exception.
    private void assertParseClosesArgsWithoutMasking(String expression, int expectedCloses, int expectedPos, String expectedMessage, AtomicInteger closeCount) {
        try {
            parseFunction(expression, new GenericRecordMetadata(), createFunctionParser());
            fail("expected parse failure");
        } catch (SqlException e) {
            // the intended validation error survived rather than being replaced by the arg close() failure
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
            if (expectedPos >= 0) {
                assertEquals(expectedPos, e.getPosition());
            }
            // best-effort cleanup closed ALL args; a fail-fast cleanup would strand (leak) later ones
            assertEquals("all args must be closed", expectedCloses, closeCount.get());
            // the close() failure is preserved as a suppressed exception rather than lost
            boolean suppressedFound = false;
            for (Throwable suppressed : e.getSuppressed()) {
                if (suppressed.getMessage() != null && suppressed.getMessage().contains("arg close boom")) {
                    suppressedFound = true;
                    break;
                }
            }
            assertTrue("arg close failure must be preserved as suppressed on the primary error", suppressedFound);
        }
    }

    private void assertFactoryFailureClosesAllArgs(FunctionFactory parentFactory, int expectedPos, String expectedMessage) {
        final AtomicInteger closeCount = addThrowingArgFactory();
        functions.add(parentFactory);
        assertParseClosesArgsWithoutMasking("parent(bad_arg(), bad_arg())", 2, expectedPos, expectedMessage, closeCount);
    }

    private void assertResolutionFailureClosesArgs(int expectedCloses, String expectedMessage, String expression, FunctionFactory parentFactory) {
        final AtomicInteger closeCount = addThrowingArgFactory();
        if (parentFactory != null) {
            functions.add(parentFactory);
        }
        assertParseClosesArgsWithoutMasking(expression, expectedCloses, -1, expectedMessage, closeCount);
    }

    private void assertFail(int expectedPos, String expectedMessage, String expression, GenericRecordMetadata metadata) {
        FunctionParser functionParser = createFunctionParser();
        try {
            parseFunction(expression, metadata, functionParser);
            fail();
        } catch (SqlException e) {
            assertEquals(expectedPos, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    private void assertGeoConstFunctionTypeAndValue(
            FunctionFactory factory,
            CharSequence expectedFunctionClass,
            int expectedType,
            int expectedValue
    ) throws SqlException {
        bindVariableService.clear();
        functions.add(factory);
        try (Function f = parseFunction("geohash_func()", null, createFunctionParser())) {
            TestUtils.assertContains(f.getClass().getCanonicalName(), expectedFunctionClass);
            assertEquals(expectedType, f.getType());
            switch (ColumnType.tagOf(expectedType)) {
                case ColumnType.GEOBYTE:
                    assertEquals(expectedValue, f.getGeoByte(null));
                    break;
                case ColumnType.GEOSHORT:
                    assertEquals(expectedValue, f.getGeoShort(null));
                    break;
                case ColumnType.GEOINT:
                    assertEquals(expectedValue, f.getGeoInt(null));
                    break;
                default:
                    assertEquals(expectedValue, f.getGeoLong(null));
                    break;
            }
        }
    }

    private void assertParseFails(String expression, SqlExecutionContext context, int expectedPos, String expectedMessage) throws SqlException {
        try {
            Misc.free(createFunctionParser().parseFunction(expr(expression), new GenericRecordMetadata(), context));
            fail("expected rejection of " + expression);
        } catch (SqlException e) {
            assertEquals(expectedPos, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    private void assertSignatureFailure(String signature) throws SqlException {
        functions.add(new OrFunctionFactory());
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return signature;
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return null;
            }
        });
        functions.add(new NotFunctionFactory());
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("a", ColumnType.BOOLEAN));
        metadata.add(new TableColumnMetadata("b", ColumnType.BOOLEAN));
        FunctionParser functionParser = createFunctionParser();
        assertNotNull(parseFunction("a or not b", metadata, functionParser));
        assertEquals(2, functionParser.getFunctionFactoryCache().getFunctionCount());
    }

    @NotNull
    private FunctionFactory dummyGeoHashFunctionFactory(final int type, long hash) {
        return new FunctionFactory() {
            @Override
            public String getSignature() {
                return "geohash_func()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return Constants.getGeoHashConstantWithType(hash, type);
            }
        };
    }

    private void testConstantPassThru(Function constant) throws SqlException {
        functions.add(new FunctionFactory() {
            @Override
            public String getSignature() {
                return "x()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) {
                return constant;
            }
        });
        assertSame(constant, parseFunction("x()", new GenericRecordMetadata(), createFunctionParser()));
    }

    // compiles like the refresh of a materialized view, see MatViewRefreshSqlExecutionContext
    private static class MatViewRefreshLikeContext extends SqlExecutionContextImpl {
        private MatViewRefreshLikeContext(SecurityContext securityContext) {
            super(engine, 1);
            with(securityContext);
        }

        @Override
        public boolean allowNonDeterministicFunctions() {
            return false;
        }

        @Override
        public boolean isMatViewRefresh() {
            return true;
        }
    }

    /**
     * A non-deterministic function that allocates tracked native memory in its constructor and frees
     * it in {@link #close()}. Used to prove that FunctionParser closes the returned function when it
     * rejects a non-deterministic function, rather than leaking the memory the function owns.
     */
    private static class NonDeterministicAllocatingFunction extends LongFunction {
        private static final long ALLOC_BYTES = 1024;
        private long addr = Unsafe.malloc(ALLOC_BYTES, MemoryTag.NATIVE_DEFAULT);

        @Override
        public void close() {
            if (addr != 0) {
                addr = Unsafe.free(addr, ALLOC_BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }

        @Override
        public long getLong(Record rec) {
            return 42;
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("nondet_alloc()");
        }
    }
}
