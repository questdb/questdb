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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.PhysicalDescriptor;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TypeDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.groupby.InterpolationGroupByFunction;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;

import static io.questdb.griffin.SqlKeywords.*;

public class SampleByFillValueRecordCursorFactory extends AbstractSampleByFillRecordCursorFactory {
    private SampleByFillValueRecordCursor cursor;

    public SampleByFillValueRecordCursorFactory(
            @Transient @NotNull BytecodeAssembler asm,
            CairoConfiguration configuration,
            RecordCursorFactory base,
            @NotNull TimestampSampler timestampSampler,
            @Transient @NotNull ListColumnFilter listColumnFilter,
            @Transient @NotNull ObjList<ExpressionNode> fillValues,
            @Transient @NotNull ArrayColumnTypes keyTypes,
            @Transient @NotNull ArrayColumnTypes valueTypes,
            RecordMetadata groupByMetadata,
            ObjList<GroupByFunction> groupByFunctions,
            ObjList<Function> recordFunctions,
            @Transient IntList recordFunctionPositions,
            int timestampIndex,
            int timestampType,
            Function timezoneNameFunc,
            int timezoneNameFuncPos,
            Function offsetFunc,
            int offsetFuncPos,
            Function sampleFromFunc,
            int sampleFromFuncPos,
            Function sampleToFunc,
            int sampleToFuncPos
    ) throws SqlException {
        super(
                asm,
                configuration,
                base,
                listColumnFilter,
                keyTypes,
                valueTypes,
                groupByMetadata,
                groupByFunctions,
                recordFunctions,
                timezoneNameFunc,
                offsetFunc,
                sampleFromFunc,
                sampleToFunc
        );
        try {
            final ObjList<Function> placeholderFunctions = createPlaceholderFunctions(
                    ColumnType.getTimestampDriver(base.getMetadata().getTimestampType()),
                    groupByFunctions,
                    recordFunctions,
                    recordFunctionPositions,
                    fillValues,
                    false
            );
            final GroupByFunctionsUpdater updater = GroupByFunctionsUpdaterFactory.getInstance(asm, groupByFunctions);
            cursor = new SampleByFillValueRecordCursor(
                    configuration,
                    map,
                    mapSink,
                    groupByFunctions,
                    updater,
                    recordFunctions,
                    placeholderFunctions,
                    timestampIndex,
                    timestampType,
                    timestampSampler,
                    timezoneNameFunc,
                    timezoneNameFuncPos,
                    offsetFunc,
                    offsetFuncPos,
                    sampleFromFunc,
                    sampleFromFuncPos,
                    sampleToFunc,
                    sampleToFuncPos
            );
        } catch (Throwable e) {
            // The superclass already adopted the record functions, base factory, map, and
            // temporal parameter functions; the unreturned partial object would strand them.
            // close() frees everything except the map, which _close() reaches only through the
            // cursor - not constructed yet - so free it directly. The record functions are
            // freed by close() and must not be freed here as well.
            Misc.free(map, e);
            Misc.free(this, e);
            throw e;
        }
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Sample By");
        sink.attr("fill").val("value");
        sink.optAttr("keys", GroupByRecordCursorFactory.getKeys(recordFunctions, getMetadata()));
        sink.optAttr("values", cursor.groupByFunctions, true);
        sink.child(base);
    }

    static Function createPlaceHolderFunction(
            TimestampDriver timestampDriver,
            IntList recordFunctionPositions,
            int index,
            int type,
            ExpressionNode fillNode
    ) throws SqlException {
        final TypeDriver driver = PhysicalDescriptor.storedTypeDriverOf(type);
        // pseudo types and VARCHAR_SLICE never name an aggregate column
        if (driver == null) {
            throw SqlException.$(recordFunctionPositions.getQuick(index), "Unsupported type: ").put(ColumnType.nameOf(type));
        }
        // a type unlike its family's namesake would parse and fill as the namesake's value; the
        // calling factory's constructor frees what it holds on the throw
        final PhysicalDescriptor.Accessor accessor = PhysicalDescriptor.familyArmOf(driver, "SAMPLE BY FILL(value)");
        final CharSequence fillValue = toFillValue(fillNode);
        // parse the fill value as the type of the column's accessor family: the fill cursor reads
        // the constant through that family's getter
        try {
            return switch (accessor) {
                case INT -> IntConstant.newInstance(Numbers.parseInt(fillValue));
                case IPv4 -> IPv4Constant.newInstance(Numbers.parseIPv4(fillValue));
                case LONG -> LongConstant.newInstance(Numbers.parseLong(fillValue));
                case FLOAT -> FloatConstant.newInstance(Numbers.parseFloat(fillValue));
                case DOUBLE -> DoubleConstant.newInstance(Numbers.parseDouble(fillValue));
                // INSERT's range checks: a value outside the range fails, as on the GROUP BY path,
                // instead of wrapping
                case SHORT ->
                        ShortConstant.newInstance(SqlUtil.implicitCastAsShort(Numbers.parseInt(fillValue), ColumnType.INT));
                case BYTE ->
                        ByteConstant.newInstance(SqlUtil.implicitCastAsByte(Numbers.parseInt(fillValue), ColumnType.INT));
                // A negated literal is not a quoted timestamp, so this arm reads the raw token and
                // rejects FILL(-1) at the minus sign, as the GROUP BY path does.
                case TIMESTAMP -> {
                    if (!Chars.isQuoted(fillNode.token)) {
                        throw SqlException.position(fillNode.position).put("Invalid fill value: '").put(fillNode.token)
                                .put("'. Timestamp fill value must be in quotes. Example: '2019-01-01T00:00:00.000Z'");
                    }
                    yield TimestampConstant.newInstance(timestampDriver.parseQuotedLiteral(fillNode.token), type);
                }
                case BOOLEAN, CHAR, DATE, STRING, SYMBOL, LONG256, GEOBYTE, GEOSHORT, GEOINT, GEOLONG, BINARY, UUID,
                     LONG128, VARCHAR, ARRAY, DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256,
                     INTERVAL ->
                        throw SqlException.$(recordFunctionPositions.getQuick(index), "Unsupported type: ").put(ColumnType.nameOf(type));
            };
        } catch (NumericException e) {
            throw SqlException.position(fillNode.position).put("invalid fill value: ").put(fillValue);
        } catch (ImplicitCastException e) {
            throw SqlException.$(fillNode.position, e.getFlyweightMessage());
        }
    }

    @NotNull
    static ObjList<Function> createPlaceholderFunctions(
            TimestampDriver timestampDriver,
            ObjList<GroupByFunction> groupByFunctions,
            ObjList<Function> recordFunctions,
            @Transient IntList recordFunctionPositions,
            @NotNull @Transient ObjList<ExpressionNode> fillValues,
            boolean linearSupported
    ) throws SqlException {
        final ObjList<Function> placeholderFunctions = new ObjList<>();
        int fillIndex = 0;
        final int fillValueCount = fillValues.size();
        for (int i = 0, n = recordFunctions.size(); i < n; i++) {
            Function function = recordFunctions.getQuick(i);
            if (function instanceof GroupByFunction) {
                if (fillIndex == fillValueCount) {
                    throw SqlException.position(fillValues.getQuick(fillIndex - 1).position)
                            .put("insufficient fill values for SAMPLE BY FILL: expected ")
                            .put(groupByFunctions.size())
                            .put(" values but only ")
                            .put(fillValueCount)
                            .put(" provided");
                }
                ExpressionNode fillNode = fillValues.getQuick(fillIndex++);
                if (isNullKeyword(fillNode.token)) {
                    placeholderFunctions.add(SampleByFillNullRecordCursorFactory.createPlaceHolderFunction(recordFunctionPositions, i, function.getType()));
                } else if (isPrevKeyword(fillNode.token)) {
                    placeholderFunctions.add(function);
                } else if (isLinearKeyword(fillNode.token)) {
                    if (!linearSupported) {
                        throw SqlException.position(0).put("linear interpolation is not supported when using fill values for keyed sample by expression");
                    }
                    GroupByFunction interpolation = InterpolationGroupByFunction.newInstance((GroupByFunction) function);
                    placeholderFunctions.add(interpolation);
                    groupByFunctions.set(fillIndex - 1, interpolation);
                    recordFunctions.set(i, interpolation);
                } else {
                    placeholderFunctions.add(createPlaceHolderFunction(timestampDriver, recordFunctionPositions, i, function.getType(), fillNode));
                }
            } else {
                placeholderFunctions.add(function);
            }
        }
        return placeholderFunctions;
    }

    // The parser turns FILL(-1) into a unary minus node over the unsigned constant "1", so its
    // token is "-". This returns the signed text "-1" for that shape, which the Numbers parsers
    // read exactly as they read any negative literal, including the range checks of
    // createPlaceHolderFunction(), so FILL(-129) on a BYTE column fails. Any other node keeps its
    // own token, so FILL(-abc) still fails at the minus sign as before.
    private static CharSequence toFillValue(ExpressionNode fillNode) {
        if (fillNode.type == ExpressionNode.OPERATION
                && fillNode.paramCount == 1
                && Chars.equals(fillNode.token, '-')
                && fillNode.rhs != null
                && fillNode.rhs.type == ExpressionNode.CONSTANT) {
            return "-" + fillNode.rhs.token;
        }
        return fillNode.token;
    }

    @Override
    protected AbstractNoRecordSampleByCursor detachRawCursor() {
        final SampleByFillValueRecordCursor cursor = this.cursor;
        this.cursor = null;
        return cursor;
    }

    @Override
    protected AbstractNoRecordSampleByCursor getRawCursor() {
        return cursor;
    }
}
