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

package io.questdb.griffin.codegen;

import io.questdb.ParanoiaState;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.cast.CastByteToCharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastByteToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastByteToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastByteToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDateToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDateToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDateToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDecimalToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDecimalToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDecimalToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDoubleArrayToDoubleArrayFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDoubleArrayToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDoubleArrayToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDoubleToDoubleArray;
import io.questdb.griffin.engine.functions.cast.CastDoubleToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDoubleToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastFloatToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastFloatToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastGeoHashToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIPv4ToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIPv4ToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntervalMicroToNanoFunction;
import io.questdb.griffin.engine.functions.cast.CastIntervalToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLong256ToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLong256ToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastShortToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastShortToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastShortToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastSymbolToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastSymbolToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastTimestampToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastTimestampToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastTimestampToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastUuidToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastUuidToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.decimal.Decimal64LoaderFunctionFactory;
import io.questdb.griffin.engine.union.ExceptAllRecordCursorFactory;
import io.questdb.griffin.engine.union.ExceptRecordCursorFactory;
import io.questdb.griffin.engine.union.IntersectAllRecordCursorFactory;
import io.questdb.griffin.engine.union.IntersectRecordCursorFactory;
import io.questdb.griffin.engine.union.MergeUnionAllRecordCursorFactoryBuilder;
import io.questdb.griffin.engine.union.SetRecordCursorFactoryConstructor;
import io.questdb.griffin.engine.union.UnionAllRecordCursorFactory;
import io.questdb.griffin.engine.union.UnionRecordCursorFactory;
import io.questdb.griffin.engine.union.UnionSymbolCastRecordCursorFactory;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.SetOperationCasts;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.ColumnType.*;

final class SetOperationFactoryGenerator {
    private static final MergeUnionAllRecordCursorFactoryBuilder.CastFunctionFactory MERGE_CAST_FACTORY = SetOperationFactoryGenerator::generateMergeCastFunctions;
    private static final SetRecordCursorFactoryConstructor SET_EXCEPT_ALL_CONSTRUCTOR = ExceptAllRecordCursorFactory::new;
    private static final SetRecordCursorFactoryConstructor SET_EXCEPT_CONSTRUCTOR = ExceptRecordCursorFactory::new;
    private static final SetRecordCursorFactoryConstructor SET_INTERSECT_ALL_CONSTRUCTOR = IntersectAllRecordCursorFactory::new;
    private static final SetRecordCursorFactoryConstructor SET_INTERSECT_CONSTRUCTOR = IntersectRecordCursorFactory::new;
    private static final SetRecordCursorFactoryConstructor SET_UNION_CONSTRUCTOR = UnionRecordCursorFactory::new;
    private final BytecodeAssembler asm;
    private final SqlCodeGenerator codeGenerator;
    private final CairoConfiguration configuration;
    private final EntityColumnFilter entityColumnFilter;
    private final SortFactoryGenerator sortGenerator;

    SetOperationFactoryGenerator(
            CairoConfiguration configuration,
            SqlCodeGenerator codeGenerator,
            SortFactoryGenerator sortGenerator,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter
    ) {
        this.configuration = configuration;
        this.codeGenerator = codeGenerator;
        this.sortGenerator = sortGenerator;
        this.asm = asm;
        this.entityColumnFilter = entityColumnFilter;
    }

    private static Function castColumn(
            SqlExecutionContext executionContext,
            RecordMetadata castFromMetadata,
            int i,
            int fromTag,
            int fromType,
            int toTag,
            int toType
    ) throws SqlException {
        final Function column = FunctionResolver.createColumn(0, i, castFromMetadata);
        return switch (toTag) {
            case BOOLEAN, BYTE, LONG256, BINARY -> column;
            // BOOLEAN is never cast to CHAR, SHORT, INT or LONG: both sides of such a pair are cast to STRING.
            // Narrower types are cast to wider types, never the other way around.
            case SHORT -> switch (fromTag) {
                case BYTE, CHAR, SHORT -> column;
                default -> throw unvalidatedCast();
            };
            case CHAR -> switch (fromTag) {
                case BYTE -> new CastByteToCharFunctionFactory.Func(column);
                case CHAR -> column;
                default -> throw unvalidatedCast();
            };
            case INT -> switch (fromTag) {
                case BYTE, SHORT, CHAR, INT -> column;
                default -> throw unvalidatedCast();
            };
            case LONG -> switch (fromTag) {
                case BYTE, SHORT, CHAR, INT, LONG -> column;
                default -> throw unvalidatedCast();
            };
            case FLOAT -> switch (fromTag) {
                case BYTE, SHORT, INT, LONG, FLOAT -> column;
                default -> throw unvalidatedCast();
            };
            case DOUBLE -> switch (fromTag) {
                case BYTE, SHORT, INT, LONG, FLOAT, DOUBLE -> column;
                default -> throw unvalidatedCast();
            };
            case IPv4 -> {
                if (fromTag != IPv4) {
                    throw unvalidatedCast();
                }
                yield column;
            }
            case DATE -> {
                if (fromTag != DATE) {
                    throw unvalidatedCast();
                }
                yield column;
            }
            case UUID -> {
                assert fromTag == UUID;
                yield column;
            }
            case LONG128 -> {
                assert fromTag == LONG128;
                yield column;
            }
            case TIMESTAMP -> castToTimestamp(column, fromTag, fromType, toType);
            case STRING -> castToString(column, fromTag, fromType);
            case SYMBOL -> new CastSymbolToStrFunctionFactory.Func(column);
            case GEOBYTE, GEOSHORT, GEOINT, GEOLONG -> castToGeoHash(column, fromTag, fromType, toTag, toType);
            case DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256 ->
                    castToDecimal(executionContext, column, fromTag, fromType, toType);
            case VARCHAR -> castToVarchar(column, fromTag, fromType);
            case ARRAY -> castToArray(column, fromTag, fromType, toType);
            case INTERVAL -> castToInterval(column, fromTag, fromType, toType);
            default -> throw unvalidatedCast();
        };
    }

    private static Function castToArray(Function column, int fromTag, int fromType, int toType) {
        return switch (fromTag) {
            case ARRAY -> {
                assert decodeArrayElementType(fromType) == DOUBLE;
                assert decodeArrayElementType(toType) == DOUBLE;
                final int fromDims = decodeWeakArrayDimensionality(fromType);
                final int toDims = decodeWeakArrayDimensionality(toType);
                assert toDims != -1 && fromDims <= toDims;
                assert fromDims != -1 : "getUnionCastType() rejects arrays of unknown dimensionality";
                yield fromDims == toDims ? column : new CastDoubleArrayToDoubleArrayFunctionFactory.Func(column, toType, toDims - fromDims);
            }
            case DOUBLE -> {
                assert decodeArrayElementType(toType) == DOUBLE && decodeWeakArrayDimensionality(toType) != -1;
                yield new CastDoubleToDoubleArray.Func(column, toType);
            }
            default -> throw unvalidatedCast();
        };
    }

    private static Function castToDecimal(SqlExecutionContext executionContext, Function column, int fromTag, int fromType, int toType) throws SqlException {
        if (ColumnType.isDecimalType(fromTag)) {
            if (fromType == toType) {
                return column;
            }
            return CastDecimalToDecimalFunctionFactory.newInstance(0, column, toType, executionContext);
        }
        return switch (fromTag) {
            case INT -> CastIntToDecimalFunctionFactory.newInstance(0, column, toType, executionContext);
            case SHORT -> CastShortToDecimalFunctionFactory.newInstance(0, column, toType, executionContext);
            case LONG ->
                    CastLongToDecimalFunctionFactory.newInstance(0, column, toType, executionContext.getDecimal256());
            case BYTE -> CastByteToDecimalFunctionFactory.newInstance(0, column, toType, executionContext);
            case STRING ->
                    CastStrToDecimalFunctionFactory.newInstance(executionContext.getDecimal256(), 0, toType, column);
            case VARCHAR ->
                    CastVarcharToDecimalFunctionFactory.newInstance(executionContext.getDecimal256(), 0, toType, column);
            default -> throw unvalidatedCast();
        };
    }

    private static Function castToGeoHash(Function column, int fromTag, int fromType, int toTag, int toType) throws SqlException {
        return switch (fromTag) {
            case STRING -> CastStrToGeoHashFunctionFactory.newInstance(0, toType, column);
            case VARCHAR -> CastVarcharToGeoHashFunctionFactory.newInstance(0, toType, column);
            case GEOBYTE, GEOSHORT, GEOINT, GEOLONG -> {
                if (fromTag >= toTag) {
                    yield CastGeoHashToGeoHashFunctionFactory.newInstance(0, column, toType, fromType);
                }
                throw unvalidatedCast();
            }
            default -> throw unvalidatedCast();
        };
    }

    private static Function castToInterval(Function column, int fromTag, int fromType, int toType) {
        if (fromTag != INTERVAL) {
            throw unvalidatedCast();
        }
        if (fromType == toType) {
            return column;
        }
        if (fromType == INTERVAL_TIMESTAMP_MICRO && toType == INTERVAL_TIMESTAMP_NANO) {
            return new CastIntervalMicroToNanoFunction(column);
        }
        throw unvalidatedCast();
    }

    private static Function castToString(Function column, int fromTag, int fromType) {
        return switch (fromTag) {
            // CharFunction and VarcharFunction have built-in casts to String
            case BOOLEAN, CHAR, STRING, VARCHAR -> column;
            case BYTE -> new CastByteToStrFunctionFactory.Func(column);
            case SHORT -> new CastShortToStrFunctionFactory.Func(column);
            case INT -> new CastIntToStrFunctionFactory.Func(column);
            case LONG -> new CastLongToStrFunctionFactory.Func(column);
            case DATE -> new CastDateToStrFunctionFactory.Func(column);
            case TIMESTAMP -> new CastTimestampToStrFunctionFactory.Func(column);
            case FLOAT -> new CastFloatToStrFunctionFactory.Func(column);
            case DOUBLE -> new CastDoubleToStrFunctionFactory.Func(column);
            case UUID -> new CastUuidToStrFunctionFactory.Func(column);
            case SYMBOL -> new CastSymbolToStrFunctionFactory.Func(column);
            case LONG256 -> new CastLong256ToStrFunctionFactory.Func(column);
            case GEOBYTE ->
                    CastGeoHashToGeoHashFunctionFactory.getGeoByteToStrCastFunction(column, getGeoHashBits(fromType));
            case GEOSHORT ->
                    CastGeoHashToGeoHashFunctionFactory.getGeoShortToStrCastFunction(column, getGeoHashBits(fromType));
            case GEOINT ->
                    CastGeoHashToGeoHashFunctionFactory.getGeoIntToStrCastFunction(column, getGeoHashBits(fromType));
            case GEOLONG ->
                    CastGeoHashToGeoHashFunctionFactory.getGeoLongToStrCastFunction(column, getGeoHashBits(fromType));
            case DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64 ->
                    new CastDecimalToStrFunctionFactory.Func64(Decimal64LoaderFunctionFactory.getInstance(column));
            case DECIMAL128 -> new CastDecimalToStrFunctionFactory.Func128(column);
            case DECIMAL256 -> new CastDecimalToStrFunctionFactory.Func(column);
            case INTERVAL -> new CastIntervalToStrFunctionFactory.Func(column);
            case ARRAY -> {
                if (decodeArrayElementType(fromType) != DOUBLE) {
                    throw unvalidatedCast();
                }
                yield new CastDoubleArrayToStrFunctionFactory.Func(column);
            }
            case IPv4 -> new CastIPv4ToStrFunctionFactory.Func(column);
            default -> throw unvalidatedCast();
        };
    }

    private static Function castToTimestamp(Function column, int fromTag, int fromType, int toType) {
        return switch (fromTag) {
            case DATE -> new CastDateToTimestampFunctionFactory.Func(column, toType);
            case TIMESTAMP -> fromType == toType
                    ? column
                    : new CastTimestampToTimestampFunctionFactory.Func(column, fromType, toType);
            default -> throw unvalidatedCast();
        };
    }

    private static Function castToVarchar(Function column, int fromTag, int fromType) {
        return switch (fromTag) {
            // CharFunction and StrFunction have built-in casts to Varchar
            case BOOLEAN, CHAR, STRING, VARCHAR -> column;
            case BYTE -> new CastByteToVarcharFunctionFactory.Func(column);
            case SHORT -> new CastShortToVarcharFunctionFactory.Func(column);
            case INT -> new CastIntToVarcharFunctionFactory.Func(column);
            case LONG -> new CastLongToVarcharFunctionFactory.Func(column);
            case DATE -> new CastDateToVarcharFunctionFactory.Func(column);
            case TIMESTAMP -> new CastTimestampToVarcharFunctionFactory.Func(column, fromType);
            case FLOAT -> new CastFloatToVarcharFunctionFactory.Func(column);
            case DOUBLE -> new CastDoubleToVarcharFunctionFactory.Func(column);
            case UUID -> new CastUuidToVarcharFunctionFactory.Func(column);
            case IPv4 -> new CastIPv4ToVarcharFunctionFactory.Func(column);
            case SYMBOL -> new CastSymbolToVarcharFunctionFactory.Func(column);
            case LONG256 -> new CastLong256ToVarcharFunctionFactory.Func(column);
            case GEOBYTE ->
                    CastGeoHashToGeoHashFunctionFactory.getGeoByteToVarcharCastFunction(column, getGeoHashBits(fromType));
            case GEOSHORT ->
                    CastGeoHashToGeoHashFunctionFactory.getGeoShortToVarcharCastFunction(column, getGeoHashBits(fromType));
            case GEOINT ->
                    CastGeoHashToGeoHashFunctionFactory.getGeoIntToVarcharCastFunction(column, getGeoHashBits(fromType));
            case GEOLONG ->
                    CastGeoHashToGeoHashFunctionFactory.getGeoLongToVarcharCastFunction(column, getGeoHashBits(fromType));
            case DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64 ->
                    new CastDecimalToVarcharFunctionFactory.Func64(Decimal64LoaderFunctionFactory.getInstance(column));
            case DECIMAL128 -> new CastDecimalToVarcharFunctionFactory.Func128(column);
            case DECIMAL256 -> new CastDecimalToVarcharFunctionFactory.Func(column);
            // StrFunction has built-in cast to varchar
            case INTERVAL -> new CastIntervalToStrFunctionFactory.Func(column);
            case ARRAY -> {
                if (decodeArrayElementType(fromType) != DOUBLE) {
                    throw unvalidatedCast();
                }
                yield new CastDoubleArrayToVarcharFunctionFactory.Func(column);
            }
            default -> throw unvalidatedCast();
        };
    }

    private static ObjList<Function> generateCastFunctions(
            SqlExecutionContext executionContext,
            RecordMetadata castToMetadata,
            RecordMetadata castFromMetadata
    ) throws SqlException {
        final ObjList<Function> castFunctions = new ObjList<>();
        try {
            for (int i = 0, n = castToMetadata.getColumnCount(); i < n; i++) {
                final int toType = castToMetadata.getColumnType(i);
                final int fromType = castFromMetadata.getColumnType(i);
                int fromTag = tagOf(fromType);
                // VARCHAR_SLICE is a transient in-memory type (from read_parquet) accessed
                // through the same getVarcharA() interface as VARCHAR. Normalize it so that
                // the cast switch handles it identically to VARCHAR.
                if (fromTag == VARCHAR_SLICE) {
                    fromTag = VARCHAR;
                }
                if (fromTag == NULL) {
                    castFunctions.add(NullConstant.NULL);
                } else {
                    castFunctions.add(castColumn(executionContext, castFromMetadata, i, fromTag, fromType, tagOf(toType), toType));
                }
            }
            return castFunctions;
        } catch (Throwable th) {
            Misc.freeObjList(castFunctions, th);
            throw th;
        }
    }

    private static ObjList<Function> generateMergeCastFunctions(
            SqlExecutionContext executionContext,
            RecordMetadata toMetadata,
            RecordMetadata fromMetadata,
            int position
    ) throws SqlException {
        for (int i = 0, n = toMetadata.getColumnCount(); i < n; i++) {
            SetOperationCasts.validateCast(fromMetadata.getColumnType(i), toMetadata.getColumnType(i), fromMetadata.getColumnName(i), position);
        }
        return generateCastFunctions(executionContext, toMetadata, fromMetadata);
    }

    private static IllegalStateException unvalidatedCast() {
        return new IllegalStateException("set operation cast is not validated");
    }

    /**
     * Consumes both input factories on entry, including every failure path.
     */
    private RecordCursorFactory generateOperation(
            GenerationFrame frame,
            SetOperationPlan plan,
            RecordCursorFactory left,
            RecordCursorFactory right,
            SqlExecutionContext executionContext
    ) throws SqlException {
        ObjList<Function> leftCasts = null;
        ObjList<Function> rightCasts = null;
        boolean isTransferred = false;
        try {
            final RecordMetadata leftMetadata = left.getMetadata();
            final RecordMetadata rightMetadata = right.getMetadata();
            final GenericRecordMetadata metadata;
            if (plan.isCastRequired()) {
                metadata = new GenericRecordMetadata();
                for (int i = 0, n = leftMetadata.getColumnCount(); i < n; i++) {
                    metadata.add(new TableColumnMetadata(Chars.toString(plan.getOutput().getColumnName(i)), plan.getCastTypes().getQuick(i)));
                }
                leftCasts = generateCastFunctions(executionContext, metadata, leftMetadata);
                rightCasts = generateCastFunctions(executionContext, metadata, rightMetadata);
            } else {
                metadata = GenericRecordMetadata.copyOfNew(leftMetadata);
                if (plan.getOperation().isUnion()) {
                    metadata.setTimestampIndex(-1);
                }
            }

            if (plan.isMerged()) {
                metadata.setTimestampIndex(plan.getOutput().getColumnIndexById(plan.getRequestedOrderColumnId()));
            }
            isTransferred = true;
            final RecordCursorFactory result = generateSetOperation(
                    frame, plan.getOperation(), metadata, left, right, leftCasts, rightCasts,
                    plan.isMerged() ? plan.getRequestedOrderDirection() : null, plan.getPosition(), plan.getRightPosition(), executionContext
            );
            if (plan.getOperation().isUnion() && plan.isSymbolRestorationRequired()) {
                // This helper consumes the completed union on success and on failure.
                return maybeResymboliseUnion(result, plan.getSymbolColumns());
            }
            return result;
        } catch (Throwable th) {
            if (!isTransferred) {
                Misc.free(left, th);
                if (right != left) {
                    Misc.free(right, th);
                }
                Misc.freeObjList(leftCasts, th);
                Misc.freeObjList(rightCasts, th);
            }
            throw th;
        }
    }

    /**
     * Consumes both factories and cast lists on entry; a UNION ALL merges its branches in {@code mergeDirection} unless
     * it is null. Metadata outlives the compiler.
     */
    private RecordCursorFactory generateSetOperation(
            GenerationFrame frame,
            SetOperationKind operation,
            RecordMetadata metadata,
            RecordCursorFactory factoryA,
            RecordCursorFactory factoryB,
            ObjList<Function> castFunctionsA,
            ObjList<Function> castFunctionsB,
            @Nullable SortDirection mergeDirection,
            int positionA,
            int positionB,
            SqlExecutionContext executionContext
    ) throws SqlException {
        boolean isTransferred = false;
        try {
            if (operation == SetOperationKind.UNION_ALL) {
                if (mergeDirection != null) {
                    isTransferred = true;
                    return MergeUnionAllRecordCursorFactoryBuilder.build(
                            metadata, factoryA, positionA, factoryB, positionB, castFunctionsA, castFunctionsB,
                            mergeDirection == SortDirection.ASCENDING, MERGE_CAST_FACTORY, executionContext
                    );
                }
                isTransferred = true;
                return new UnionAllRecordCursorFactory(metadata, factoryA, factoryB, castFunctionsA, castFunctionsB);
            }

            final SetRecordCursorFactoryConstructor constructor = switch (operation) {
                case UNION -> SET_UNION_CONSTRUCTOR;
                case EXCEPT -> SET_EXCEPT_CONSTRUCTOR;
                case EXCEPT_ALL -> SET_EXCEPT_ALL_CONSTRUCTOR;
                case INTERSECT -> SET_INTERSECT_CONSTRUCTOR;
                case INTERSECT_ALL -> SET_INTERSECT_ALL_CONSTRUCTOR;
                case UNION_ALL -> throw new IllegalArgumentException("set operation: " + operation);
            };
            final ArrayColumnTypes keyTypes = frame.keyTypes;
            final ArrayColumnTypes valueTypes = frame.valueTypes;
            final BitSet writeSymbolAsString = frame.symbolAsString;
            keyTypes.clear();
            valueTypes.clear();
            writeSymbolAsString.clear();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                final int type = metadata.getColumnType(i);
                if (isSymbol(type)) {
                    keyTypes.add(STRING);
                    writeSymbolAsString.set(i);
                } else {
                    keyTypes.add(type);
                }
            }
            final RecordSink recordSink = CodegenSupport.wholeRowSink(
                    configuration, asm, entityColumnFilter, metadata, writeSymbolAsString
            );
            isTransferred = true;
            return constructor.create(
                    configuration, metadata, factoryA, factoryB, castFunctionsA, castFunctionsB,
                    recordSink, keyTypes, valueTypes
            );
        } catch (Throwable th) {
            if (!isTransferred) {
                Misc.free(factoryA, th);
                if (factoryB != factoryA) {
                    Misc.free(factoryB, th);
                }
                Misc.freeObjList(castFunctionsA, th);
                if (castFunctionsB != castFunctionsA) {
                    Misc.freeObjList(castFunctionsB, th);
                }
            }
            throw th;
        }
    }

    /**
     * Sorts a later UNION ALL branch into the requested timestamp order of the merge, comparing encoded keys when
     * {@code isEncoded}, as operator planning records, see {@link SetOperationPlan#isEncoded()}.
     */
    private RecordCursorFactory sortUnionBranch(GenerationFrame frame, RecordCursorFactory branch, SortPlan.Algorithm algorithm,
                                                boolean isEncoded, int orderIndex, SortDirection direction) throws SqlException {
        final ListColumnFilter branchSortKeys = frame.listColumnFilterB;
        final GenericRecordMetadata metadata;
        try {
            CodegenSupport.fillSingleSortKey(branchSortKeys, orderIndex, direction);
            metadata = GenericRecordMetadata.copyOfNew(branch.getMetadata());
        } catch (Throwable th) {
            Misc.free(branch, th);
            throw th;
        }
        return sortGenerator.generateSort(metadata, branch, branchSortKeys, algorithm, isEncoded,
                configuration.getSqlSortValueMaxBytes());
    }

    // Casts back to SYMBOL every union result column that was SYMBOL on all branches (tracked in
    // symbolUnionColumns) and that the chain downcast to STRING (see getUnionCastType). The cast
    // sits outside the union, so it builds one dictionary over the merged stream instead of trying
    // to reconcile the per-branch dictionaries the wire cannot merge.
    // Columns that are not re-symbolised pass through unchanged; maybeResymboliseUnion returns the
    // union factory as-is when there is nothing to re-symbolise.
    static RecordCursorFactory maybeResymboliseUnion(
            RecordCursorFactory unionFactory,
            @Nullable IntList symbolUnionColumns
    ) {
        if (symbolUnionColumns == null || symbolUnionColumns.size() == 0) {
            return unionFactory;
        }
        final RecordMetadata baseMetadata = unionFactory.getMetadata();
        final int columnCount = baseMetadata.getColumnCount();
        // Own unionFactory from here on: the guard assert and the metadata/list allocations below can
        // all throw (an OutOfMemoryError, say), and for a distinct UNION unionFactory already holds a
        // native OrderedMap, so the catch must free it on every failure path, not just a build-loop throw.
        ObjList<Function> functions = null;
        final GenericRecordMetadata virtualMetadata;
        final IntList columnToFunctionIndex;
        try {
            // The re-symbolising CastStrToSymbol function builds its dictionary lazily and is not
            // thread-safe (Func.isThreadSafe() == false). That is safe only because a union base is
            // serial: it supports neither page frames nor time frames.
            if (ParanoiaState.PLAN_PARANOIA_MODE && (unionFactory.supportsPageFrameCursor() || unionFactory.supportsTimeFrameCursor())) {
                throw new AssertionError("union symbol projection requires a serial base cursor");
            }
            virtualMetadata = new GenericRecordMetadata();
            columnToFunctionIndex = new IntList(columnCount);
            functions = new ObjList<>();
            int symbolColumnIndex = 0;
            int nextSymbolColumn = symbolUnionColumns.getQuick(0);
            for (int i = 0; i < columnCount; i++) {
                final String columnName = baseMetadata.getColumnName(i);
                final boolean isSymbolCastRequired = i == nextSymbolColumn;
                if (isSymbolCastRequired) {
                    assert tagOf(baseMetadata.getColumnType(i)) == STRING;
                    nextSymbolColumn = ++symbolColumnIndex < symbolUnionColumns.size()
                            ? symbolUnionColumns.getQuick(symbolColumnIndex)
                            : -1;
                    // Register baseColumn before wrapping it: the wrapper construction can throw, and the
                    // catch can only free objects already owned by this list. Once the symbol function is
                    // built it owns baseColumn, so replace the slot to avoid a double close. Only symbol
                    // columns enter this list; all other getters delegate directly to the union record in
                    // UnionSymbolCastRecordCursorFactory.
                    final int functionIndex = functions.size();
                    final Function baseColumn = new StrColumn(i);
                    functions.add(baseColumn);
                    final Function function = new CastStrToSymbolFunctionFactory.Func(baseColumn);
                    functions.setQuick(functionIndex, function);
                    // A cast-to-symbol builds its dictionary lazily, so its symbol table is not static.
                    virtualMetadata.add(new TableColumnMetadata(
                            columnName,
                            SYMBOL,
                            IndexType.NONE,
                            0,
                            false,
                            function.getMetadata()
                    ));
                    columnToFunctionIndex.add(functionIndex);
                } else {
                    virtualMetadata.add(baseMetadata.getColumnMetadata(i));
                    columnToFunctionIndex.add(-1);
                }
            }
            virtualMetadata.setTimestampIndex(baseMetadata.getTimestampIndex());
        } catch (Throwable e) {
            Misc.freeObjList(functions, e);
            Misc.free(unionFactory, e);
            throw e;
        }
        return new UnionSymbolCastRecordCursorFactory(
                virtualMetadata,
                unionFactory,
                columnToFunctionIndex,
                functions
        );
    }

    /**
     * Builds the set operation. When a source read builds it again and reads its head through a shared cursor, see
     * {@link SetOperationPlan#isHeadShared()}, the first build records the factory of the head in the frame, and a
     * build again for the read reads a shared cursor of that factory instead of building the head.
     */
    RecordCursorFactory generate(GenerationFrame frame, SetOperationPlan operation, SqlExecutionContext executionContext) throws SqlException {
        final LogicalPlan head = operation.getLeft();
        final int headEntry = operation.isHeadShared() ? frame.sharedEntry(head) : -1;
        final RecordCursorFactory left = headEntry >= 0 ? frame.shareCursor(headEntry) : codeGenerator.generate(frame, head, executionContext);
        RecordCursorFactory right = null;
        try {
            if (headEntry < 0 && operation.isHeadShared()) {
                frame.addShared(head, left);
            }
            right = codeGenerator.generate(frame, operation.getRight(), executionContext);
            if (operation.getRightBranchSort() != null) {
                final int orderIndex = operation.getOutput().getColumnIndexById(operation.getRequestedOrderColumnId());
                final RecordCursorFactory unsorted = right;
                right = null;
                right = sortUnionBranch(frame, unsorted, operation.getRightBranchSort(), operation.isEncoded(),
                        orderIndex, operation.getRequestedOrderDirection());
            }
        } catch (Throwable th) {
            Misc.free(right, th);
            Misc.free(left, th);
            throw th;
        }
        return generateOperation(frame, operation, left, right, executionContext);
    }
}
