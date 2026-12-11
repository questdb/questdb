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

package io.questdb.legacy.griffin;

import io.questdb.TelemetryEvent;
import io.questdb.TelemetryOrigin;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnFilter;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.IntervalPartitionFrameCursorFactory;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.ProjectableRecordCursorFactory;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.RecordSinkTemplate;
import io.questdb.cairo.SampleBySortStrategy;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.lv.LiveViewCheckpointKeyProjector;
import io.questdb.cairo.lv.LiveViewCheckpointRangePlan;
import io.questdb.cairo.lv.LiveViewCheckpointRowsPlan;
import io.questdb.cairo.lv.LiveViewWindowStatePlan;
import io.questdb.cairo.map.RecordValueSink;
import io.questdb.cairo.map.RecordValueSinkFactory;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.cairo.sql.SingleSymbolFilter;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.cairo.view.ViewRead;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.EmptyRecordMetadata;
import io.questdb.griffin.OperatorExpression;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.PriorityMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.ExplainPlanFactory;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.griffin.engine.LimitRecordCursorFactory;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.PerWorkerFunctionList;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bool.BooleanSubQueryFunction;
import io.questdb.griffin.engine.functions.cast.CastByteToCharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastByteToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastByteToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastByteToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDateToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDateToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDateToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDecimalToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDecimalToStrFunctionFactory;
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
import io.questdb.griffin.engine.functions.columns.ArrayColumn;
import io.questdb.griffin.engine.functions.columns.BinColumn;
import io.questdb.griffin.engine.functions.columns.BooleanColumn;
import io.questdb.griffin.engine.functions.columns.ByteColumn;
import io.questdb.griffin.engine.functions.columns.CharColumn;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.functions.columns.DateColumn;
import io.questdb.griffin.engine.functions.columns.DecimalColumn;
import io.questdb.griffin.engine.functions.columns.DoubleColumn;
import io.questdb.griffin.engine.functions.columns.FloatColumn;
import io.questdb.griffin.engine.functions.columns.GeoByteColumn;
import io.questdb.griffin.engine.functions.columns.GeoIntColumn;
import io.questdb.griffin.engine.functions.columns.GeoLongColumn;
import io.questdb.griffin.engine.functions.columns.GeoShortColumn;
import io.questdb.griffin.engine.functions.columns.IPv4Column;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.IntervalColumn;
import io.questdb.griffin.engine.functions.columns.Long128Column;
import io.questdb.griffin.engine.functions.columns.Long256Column;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.columns.ShortColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.columns.UuidColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.GeoByteConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.decimal.Decimal64LoaderFunctionFactory;
import io.questdb.griffin.engine.functions.memoization.ArrayFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.BooleanFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.ByteFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.CharFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.DateFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.DecimalFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.DoubleFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.FloatFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.IPv4FunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.IntFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.Long256FunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.LongFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.ShortFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.StrFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.SymbolFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.TimestampFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.UuidFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.VarcharFunctionMemoizer;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.engine.functions.window.BaseWindowFunction;
import io.questdb.griffin.engine.groupby.CountRecordCursorFactory;
import io.questdb.griffin.engine.groupby.DistinctRecordCursorFactory;
import io.questdb.griffin.engine.groupby.DistinctTimeSeriesRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.MapSymbolColumn;
import io.questdb.griffin.engine.groupby.SimpleTimestampSampler;
import io.questdb.griffin.engine.groupby.StreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.engine.groupby.vect.AvgDoubleVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.AvgIntVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.AvgLongVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.AvgShortVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.CountDoubleVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.CountIntVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.CountLongVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.CountVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.vect.KSumDoubleVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MaxDateVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MaxDoubleVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MaxIntVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MaxLongVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MaxShortVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MaxTimestampVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MinDateVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MinDoubleVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MinIntVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MinLongVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MinShortVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.MinTimestampVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.NSumDoubleVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.SumDoubleVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.SumIntVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.SumLong256VectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.SumLongVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.SumShortVectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.VectorAggregateFunction;
import io.questdb.griffin.engine.groupby.vect.VectorAggregateFunctionConstructor;
import io.questdb.griffin.engine.join.ArrayUnnestSource;
import io.questdb.griffin.engine.join.AsOfJoinLightNoKeyRecordCursorFactory;
import io.questdb.griffin.engine.join.AsOfJoinNoKeyFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.ChainedSymbolShortCircuit;
import io.questdb.griffin.engine.join.CrossJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.FilteredAsOfJoinNoKeyFastRecordCursorFactory;
import io.questdb.griffin.engine.join.JoinRecordMetadata;
import io.questdb.griffin.engine.join.JsonUnnestSource;
import io.questdb.griffin.engine.join.LtJoinNoKeyFastRecordCursorFactory;
import io.questdb.griffin.engine.join.LtJoinNoKeyRecordCursorFactory;
import io.questdb.griffin.engine.join.MarkoutHorizonRecordCursorFactory;
import io.questdb.griffin.engine.join.MaterializedRecordCursorFactory;
import io.questdb.griffin.engine.join.NestedLoopFullJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.NestedLoopLeftJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.NestedLoopRightJoinRecordCursorFactory;
import io.questdb.griffin.engine.join.NoopSymbolShortCircuit;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.engine.join.RecordAsAFieldRecordCursorFactory;
import io.questdb.griffin.engine.join.SharedRecordCursorFactory;
import io.questdb.griffin.engine.join.StringToSymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.SymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.SymbolKeyMappingRecordCopier;
import io.questdb.griffin.engine.join.SymbolShortCircuit;
import io.questdb.griffin.engine.join.SymbolToSymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.UnnestRecordCursorFactory;
import io.questdb.griffin.engine.join.UnnestSource;
import io.questdb.griffin.engine.join.VarcharToSymbolJoinKeyMapping;
import io.questdb.griffin.engine.join.WindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.WindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortRecordCursorFactory;
import io.questdb.griffin.engine.orderby.LimitedSizeSortedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.LongTopKRecordCursorFactory;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.engine.orderby.SortKeyMaterializingRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterContext;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHorizonJoinResources;
import io.questdb.griffin.engine.table.AsyncMultiHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncMultiHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncTopKRecordCursorFactory;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.DeferredSingleSymbolFilterPageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.DeferredSymbolIndexFilteredRowCursorFactory;
import io.questdb.griffin.engine.table.DeferredSymbolIndexRowCursorFactory;
import io.questdb.griffin.engine.table.FilterOnSubQueryRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinProjectionRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinRecord;
import io.questdb.griffin.engine.table.HorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinSlaveState;
import io.questdb.griffin.engine.table.LatestByAllFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByAllIndexedRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByAllSymbolsFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByCompiledFilter;
import io.questdb.griffin.engine.table.LatestByDeferredListValuesFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByLightRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestBySubQueryRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByValueDeferredFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByValueDeferredIndexedFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByValueDeferredIndexedRowCursorFactory;
import io.questdb.griffin.engine.table.LatestByValuesIndexedFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.MultiHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.MultiHorizonJoinRecord;
import io.questdb.griffin.engine.table.MultiHorizonJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRowCursorFactory;
import io.questdb.griffin.engine.table.PostingIndexDistinctRecordCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.engine.union.AbstractSetRecordCursorFactory;
import io.questdb.griffin.engine.union.ExceptAllRecordCursorFactory;
import io.questdb.griffin.engine.union.ExceptRecordCursorFactory;
import io.questdb.griffin.engine.union.IntersectAllRecordCursorFactory;
import io.questdb.griffin.engine.union.IntersectRecordCursorFactory;
import io.questdb.griffin.engine.union.SetRecordCursorFactoryConstructor;
import io.questdb.griffin.engine.union.UnionAllRecordCursorFactory;
import io.questdb.griffin.engine.union.UnionRecordCursorFactory;
import io.questdb.griffin.engine.union.UnionSymbolCastRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowLightRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowMapGroups;
import io.questdb.griffin.engine.window.CachedWindowRecordCursorFactory;
import io.questdb.griffin.engine.window.WindowAccumulatorPlan;
import io.questdb.griffin.engine.window.WindowAccumulatorPlanBuilder;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowContextImpl;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.engine.window.WindowMapSpec;
import io.questdb.griffin.engine.window.WindowMapState;
import io.questdb.griffin.engine.window.WindowRecordCursorFactory;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.jit.JitUtil;
import io.questdb.legacy.cairo.LegacyTableUtils;
import io.questdb.legacy.cairo.sql.LegacyRecordCursorFactory;
import io.questdb.legacy.griffin.engine.functions.groupby.GroupingFunction;
import io.questdb.legacy.griffin.engine.groupby.GroupByUtils;
import io.questdb.legacy.griffin.engine.groupby.GroupingSetsRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.LegacySimpleTimestampSampler;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillNoneNotKeyedRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillNoneRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillNullNotKeyedRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillNullRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillPrevNotKeyedRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillPrevRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillValueNotKeyedRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFillValueRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByFirstLastRecordCursorFactory;
import io.questdb.legacy.griffin.engine.groupby.SampleByInterpolateRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.AsOfJoinDenseRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.AsOfJoinDenseSingleSymbolRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.AsOfJoinFastRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.AsOfJoinIndexedRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.AsOfJoinLightRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.AsOfJoinMemoizedRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.AsOfJoinRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.FilteredAsOfJoinFastRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.HashJoinRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.HashOuterJoinFilteredLightRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.HashOuterJoinFilteredRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.HashOuterJoinLightRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.HashOuterJoinRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.LegacyJoinRecordMetadata;
import io.questdb.legacy.griffin.engine.join.LtJoinLightRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.LtJoinRecordCursorFactory;
import io.questdb.legacy.griffin.engine.join.SpliceJoinLightRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.AdaptiveSymbolPatternRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.AsyncGroupingSetsRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.ExtraNullColumnCursorFactory;
import io.questdb.legacy.griffin.engine.table.FilterOnExcludedValuesRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.FilterOnValuesRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.HashJoinGroupByBuildChoiceRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.LegacySelectedRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.LegacyVirtualRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.PushdownFilterExtractor;
import io.questdb.legacy.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.SymbolPatternIndexRecordCursorFactory;
import io.questdb.legacy.griffin.engine.union.MergeUnionAllRecordCursorFactory;
import io.questdb.legacy.griffin.engine.union.MergeUnionAllRecordCursorFactoryBuilder;
import io.questdb.legacy.griffin.engine.window.LiveViewCheckpointFunctionCompiler;
import io.questdb.legacy.griffin.engine.window.WindowKeyExpressionIdentity;
import io.questdb.legacy.griffin.model.ExecutionModel;
import io.questdb.legacy.griffin.model.ExplainModel;
import io.questdb.legacy.griffin.model.ExpressionNode;
import io.questdb.legacy.griffin.model.HorizonJoinContext;
import io.questdb.legacy.griffin.model.IQueryModel;
import io.questdb.legacy.griffin.model.IntrinsicModel;
import io.questdb.legacy.griffin.model.JoinContext;
import io.questdb.legacy.griffin.model.QueryColumn;
import io.questdb.legacy.griffin.model.QueryModel;
import io.questdb.legacy.griffin.model.QueryModelGenerationState;
import io.questdb.legacy.griffin.model.QueryModelWrapper;
import io.questdb.legacy.griffin.model.RuntimeIntervalModel;
import io.questdb.legacy.griffin.model.WindowExpression;
import io.questdb.legacy.griffin.model.WindowJoinContext;
import io.questdb.legacy.jit.CompiledFilterIRSerializer;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BitSet;
import io.questdb.std.BufferWindowCharSequence;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.Decimals;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.LongList;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.Transient;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.util.ArrayDeque;
import java.util.Arrays;

import static io.questdb.cairo.ColumnType.*;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.*;
import static io.questdb.griffin.codegen.SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION;
import static io.questdb.legacy.griffin.SqlKeywords.*;
import static io.questdb.legacy.griffin.model.ExpressionNode.*;
import static io.questdb.legacy.griffin.model.IQueryModel.JOIN_UNNEST;
import static io.questdb.legacy.griffin.model.IQueryModel.isWindowJoin;
import static io.questdb.legacy.griffin.model.QueryModel.CREATE_MAT_VIEW;

public class SqlCodeGenerator implements Mutable, Closeable {
    public static final int GKK_MICRO_HOUR_INT = 1;
    public static final int GKK_NANO_HOUR_INT = 2;
    public static final int GKK_VANILLA_INT = 0;
    public static final boolean[] joinsRequiringTimestamp = new boolean[IQueryModel.JOIN_MAX + 1];
    // Each grouping set needs one map for the owner and one for each worker.
    private static final int ASYNC_GROUPING_SETS_MAP_BUDGET = 256;
    private static final VectorAggregateFunctionConstructor COUNT_CONSTRUCTOR = (keyKind, _, _, _) -> new CountVectorAggregateFunction(keyKind);
    private static final FullFatJoinGenerator CREATE_FULL_FAT_AS_OF_JOIN = SqlCodeGenerator::createFullFatAsOfJoin;
    private static final FullFatJoinGenerator CREATE_FULL_FAT_LT_JOIN = SqlCodeGenerator::createFullFatLtJoin;
    private static final Log LOG = LogFactory.getLog(SqlCodeGenerator.class);
    // Upper bound on WhereClauseParser instances kept cached between top-level compilations. A deeply
    // nested scalar-subquery query grows the pool to its recursion depth on demand; without a cap one
    // such query would pin O(maxDepth) parsers (and their grown scratch pools) for the compiler
    // lifetime and pay that cost on every subsequent clear(). Typical query nesting is one or two
    // levels, so retaining a small head covers realistic reuse while releasing pathological depth.
    private static final int MAX_RETAINED_WHERE_CLAUSE_PARSERS = 8;
    private static final ModelOperator RESTORE_WHERE_CLAUSE = IQueryModel::restoreWhereClause;
    private static final SetRecordCursorFactoryConstructor SET_EXCEPT_ALL_CONSTRUCTOR = ExceptAllRecordCursorFactory::new;
    private static final SetRecordCursorFactoryConstructor SET_EXCEPT_CONSTRUCTOR = ExceptRecordCursorFactory::new;
    private static final SetRecordCursorFactoryConstructor SET_INTERSECT_ALL_CONSTRUCTOR = IntersectAllRecordCursorFactory::new;
    private static final SetRecordCursorFactoryConstructor SET_INTERSECT_CONSTRUCTOR = IntersectRecordCursorFactory::new;
    // @formatter:off
    private static final SetRecordCursorFactoryConstructor SET_UNION_CONSTRUCTOR = UnionRecordCursorFactory::new;
    /**
     * Autogenerated. See `SqlCodeGeneratorTest.testUnionCastMatrix`.
     * <p>
     * The UNION_CAST_MATRIX captures all the combinations of "left" and "right" column types
     * in a set operation (UNION etc.), providing the desired output type. Since there are many
     * special cases in the conversion logic, we decided to use a matrix of literals instead.
     * The matrix doesn't cover generic types (e.g. geohash) since they have a more complex structure.
     */
    private static final int[][] UNION_CAST_MATRIX = new int[][]{
            { 0, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  0}, //  0 = unknown
            {11,  1, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  1}, //  1 = BOOLEAN
            {11, 11,  2,  3, 11,  5,  6,  7,  8,  9, 10, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  2}, //  2 = BYTE
            {11, 11,  3,  3,  3,  5,  6,  7,  8,  9, 10, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  3}, //  3 = SHORT
            {11, 11, 11,  3,  4,  5,  6,  7,  8,  9, 10, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 11}, //  4 = CHAR
            {11, 11,  5,  5,  5,  5,  6,  7,  8,  9, 10, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  5}, //  5 = INT
            {11, 11,  6,  6,  6,  6,  6,  7,  8,  9, 10, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  6}, //  6 = LONG
            {11, 11,  7,  7,  7,  7,  7,  7,  8,  9, 10, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  7}, //  7 = DATE
            {11, 11,  8,  8,  8,  8,  8,  8,  8,  9, 10, 11,  8, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  8}, //  8 = TIMESTAMP
            {11, 11,  9,  9,  9,  9,  9,  9,  9,  9, 10, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26,  9}, //  9 = FLOAT
            {11, 11, 10, 10, 10, 10, 10, 10, 10, 10, 10, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 10}, // 10 = DOUBLE
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11}, // 11 = STRING
            {11, 11, 11, 11, 11, 11, 11, 11,  8, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 11}, // 12 = SYMBOL
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 13, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 13}, // 13 = LONG256
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 14 = GEOBYTE
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 15 = GEOSHORT
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 16 = GEOINT
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 17 = GEOLONG
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 18, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 18}, // 18 = BINARY
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 19, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 19}, // 19 = UUID
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 20, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 20}, // 20 = CURSOR
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 21, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 21}, // 21 = VARARG
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 22, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 22}, // 22 = RECORD
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 23, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 23}, // 23 = GEOHASH
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 24, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 24}, // 24 = LONG128
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 25, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 25}, // 25 = IPv4
            {26, 26, 26, 26, 26, 26, 26, 26, 26, 26, 26, 11, 26, 26, -1, -1, -1, -1, 26, 26, 26, 26, 26, 26, 26, 26, 26, 26, -1, -1, -1, -1, -1, -1, 26, 26, 26, 26, 26, 26, 26, 26}, // 26 = VARCHAR
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 27, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 26, 27}, // 27 = ARRAY
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 28 = DECIMAL8
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 29 = DECIMAL16
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 30 = DECIMAL32
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 31 = DECIMAL64
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 32 = DECIMAL128
            {-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1}, // 33 = DECIMAL256
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 34, 11, 11, 11, 11, 11, 26, 34}, // 34 = DECIMAL
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 35, 11, 11, 11, 11, 26, 35}, // 35 = regclass
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 36, 11, 11, 11, 26, 36}, // 36 = regprocedure
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 37, 11, 11, 26, 37}, // 37 = text[]
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 38, 11, 26, 38}, // 38 = PARAMETER
            {11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, 11, -1, -1, -1, -1, 11, 11, 11, 11, 11, 11, 11, 11, 26, 11, -1, -1, -1, -1, -1, -1, 11, 11, 11, 11, 11, 39, 26, 39}, // 39 = INTERVAL
            {26, 26, 26, 26, 26, 26, 26, 26, 26, 26, 26, 11, 26, 26, -1, -1, -1, -1, 26, 26, 26, 26, 26, 26, 26, 26, 26, 26, -1, -1, -1, -1, -1, -1, 26, 26, 26, 26, 26, 26, 26, 26}, // 40 = VARCHAR_SLICE
            { 0,  1,  2,  3, 11,  5,  6,  7,  8,  9, 10, 11, 11, 13, -1, -1, -1, -1, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, -1, -1, -1, -1, -1, -1, 34, 35, 36, 37, 38, 39, 26, 41}  // 41 = NULL
    };
    // @formatter:on
    private static final IntObjHashMap<VectorAggregateFunctionConstructor> avgConstructors = new IntObjHashMap<>();
    private static final ModelOperator backupWhereClauseRef = IQueryModel::backupWhereClause;
    private static final IntObjHashMap<VectorAggregateFunctionConstructor> countConstructors = new IntObjHashMap<>();
    private static final IntObjHashMap<VectorAggregateFunctionConstructor> ksumConstructors = new IntObjHashMap<>();
    private static final IntHashSet limitTypes = new IntHashSet();
    private static final IntObjHashMap<VectorAggregateFunctionConstructor> maxConstructors = new IntObjHashMap<>();
    private static final IntObjHashMap<VectorAggregateFunctionConstructor> minConstructors = new IntObjHashMap<>();
    private static final IntObjHashMap<VectorAggregateFunctionConstructor> nsumConstructors = new IntObjHashMap<>();
    private static final IntObjHashMap<VectorAggregateFunctionConstructor> sumConstructors = new IntObjHashMap<>();
    private final ArrayColumnTypes arrayColumnTypes = new ArrayColumnTypes();
    private final BytecodeAssembler asm = new BytecodeAssembler();
    private final CairoConfiguration configuration;
    private final boolean enableJitDebug;
    private final EntityColumnFilter entityColumnFilter = new EntityColumnFilter();
    private final ObjectPool<ExpressionNode> expressionNodePool;
    private final FunctionParser functionParser;
    private final IntList groupByFunctionPositions = new IntList();
    private final IntHashSet intHashSet = new IntHashSet();
    private final ObjectPool<IntList> intListPool = new ObjectPool<>(IntList::new, 4);
    private final MemoryCARW jitIRMem;
    private final CompiledFilterIRSerializer jitIRSerializer = new CompiledFilterIRSerializer();
    private final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
    // this list is used to generate record sinks
    private final ListColumnFilter listColumnFilterA = new ListColumnFilter();
    private final ListColumnFilter listColumnFilterB = new ListColumnFilter();
    private final MarkoutHorizonContext markoutHorizonContext = new MarkoutHorizonContext();
    // the compiler's scratch path, which the optimiser uses too, see generateShowQuery()
    private final Path path;
    private final LongList prefixes = new LongList();
    private final PushdownFilterExtractor pushdownFilterExtractor = new PushdownFilterExtractor();
    private final ObjectPool<QueryColumn> queryColumnPool;
    private final RecordComparatorCompiler recordComparatorCompiler;
    private final IntList recordFunctionPositions = new IntList();
    private final PageFrameReduceTaskFactory reduceTaskFactory;
    // Per generation depth: the caller's scratch state that a nested generate() call saves on entry
    // and restores on exit, see generateAttempt().
    private final ObjList<GenerationScratch> scratchSnapshots = new ObjList<>();
    // Cache of factories generated for shared models (models with shared refs).
    // Key: the delegate QueryModel; Value: the primary factory.
    // When a QueryModelWrapper is encountered, we look up its delegate here.
    private final QueryModelGenerationState generationState = new QueryModelGenerationState();
    private final ObjObjHashMap<QueryModel, RecordCursorFactory> sharedFactoryCache = new ObjObjHashMap<>();
    private final ArrayDeque<ExpressionNode> sqlNodeStack = new ArrayDeque<>();
    private final ArrayDeque<ExpressionNode> sqlNodeStack2 = new ArrayDeque<>();
    // creates the cursors of the SHOW statements the compiler defines, see generateShowQuery()
    private final SqlParserCallback sqlParserCallback;
    private final WhereClauseSymbolEstimator symbolEstimator = new WhereClauseSymbolEstimator();
    private final IntList tempAggIndex = new IntList();
    private final ObjList<QueryColumn> tempColumnsList = new ObjList<>();
    private final ObjList<ExpressionNode> tempExpressionNodeList = new ObjList<>();
    private final IntList tempKeyIndex = new IntList();
    private final IntList tempKeyIndexesInBase = new IntList();
    private final IntList tempKeyKinds = new IntList();
    private final GenericRecordMetadata tempMetadata = new GenericRecordMetadata();
    private final IntList tempSymbolSkewIndexes = new IntList();
    private final ObjList<VectorAggregateFunction> tempVaf = new ObjList<>();
    private final IntList tempVecConstructorArgIndexes = new IntList();
    private final ObjList<VectorAggregateFunctionConstructor> tempVecConstructors = new ObjList<>();
    private final PostOrderTreeTraversalAlgo traversalAlgo;
    private final boolean validateSampleByFillType;
    private final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
    // Each recursively active generate() invocation owns separate parser scratch state.
    private final ObjList<WhereClauseParser> whereClauseParsers = new ObjList<>();
    private final WindowJoinAggColumnVectorizedCheck windowJoinAggColumnVectorizedCheck = new WindowJoinAggColumnVectorizedCheck();
    private final WindowJoinColCheckVisitor windowJoinColCheckVisitor = new WindowJoinColCheckVisitor();
    // a bitset of string/symbol columns forced to be serialised as varchar
    private final BitSet writeStringAsVarcharA = new BitSet();
    private final BitSet writeStringAsVarcharB = new BitSet();
    // a bitset of symbol columns serialised as strings by UNION, INTERSECT and EXCEPT record sinks
    private final BitSet writeSymbolAsString = new BitSet();
    // bitsets of symbol join key columns serialised as strings, for the slave (A) and master (B)
    // key copiers; master and slave column indexes come from different metadata, so each side
    // needs its own bitset
    private final BitSet writeSymbolAsStringA = new BitSet();
    private final BitSet writeSymbolAsStringB = new BitSet();
    // bitsets for timestamp conversion to higher precision type
    private final BitSet writeTimestampAsNanosA = new BitSet();
    private final BitSet writeTimestampAsNanosB = new BitSet();
    private boolean enableJitNullChecks = true;
    private boolean fullFatJoins = false;
    // Only this RHS leaf must retain a time-frame-capable scan beneath its residual filter.
    private IQueryModel horizonJoinSlaveModel;
    // Set while the input of LATEST ON generates, so joins and set operations copy their stream inputs at the source.
    private boolean isLatestByInput;
    // While generateJoins() generates an operand that SPLICE JOIN or the single-threaded HORIZON JOIN reads by row
    // id: whether a parallel filter or the parallel HORIZON JOIN above rowIdOrderByModel may read the page frames its
    // rows arrive in.
    private boolean isRowIdOrderByFrameReaderAbove;
    // Used to pass ORDER BY context from outer query down to join generation for markout horizon optimization
    // Tracks the last model with non-empty ORDER BY as we descend through nested models
    private IQueryModel lastSeenOrderByModel;
    // While generateJoins() generates an operand that SPLICE JOIN or the single-threaded HORIZON JOIN reads by row
    // id: the model whose ORDER BY produces that operand's rows. generateOrderBy() keeps its sort when the rows
    // already arrive in order but only the sort can give them random access.
    private IQueryModel rowIdOrderByModel;
    private int whereClauseParserDepth;
    // Positive while compilePerWorkerInnerProjectionFunctions() or compileWorkerFiltersConditionally()
    // compiles per-worker clones of thread-unsafe functions or filters. Each clone takes sub-query
    // state from the owner via Function.offerStateTo(), so any vectorized GROUP BY inside it never
    // runs and starts with ROSTI_MINIMIZED_SIZE slots instead of cairo.sql.groupby.map.capacity.
    private int workerCopyDepth;
    @Nullable
    private UnionSymbolProjectionTestHook unionSymbolProjectionTestHook;

    public SqlCodeGenerator(
            CairoConfiguration configuration,
            FunctionParser functionParser,
            PostOrderTreeTraversalAlgo postOrderTreeTraversalAlgo,
            ObjectPool<QueryColumn> queryColumnPool,
            ObjectPool<ExpressionNode> expressionNodePool,
            SqlParserCallback sqlParserCallback,
            Path path
    ) {
        try {
            this.configuration = configuration;
            this.functionParser = functionParser;
            this.sqlParserCallback = sqlParserCallback;
            this.path = path;
            this.recordComparatorCompiler = new RecordComparatorCompiler(asm);
            this.enableJitDebug = configuration.isSqlJitDebugEnabled();
            this.traversalAlgo = postOrderTreeTraversalAlgo;
            this.queryColumnPool = queryColumnPool;
            this.jitIRMem = Vm.getCARWInstance(
                    configuration.getSqlJitIRMemoryPageSize(),
                    configuration.getSqlJitIRMemoryMaxPages(),
                    MemoryTag.NATIVE_SQL_COMPILER
            );
            // Pre-touch JIT IR memory to avoid false positive memory leak detections.
            jitIRMem.putByte((byte) 0);
            jitIRMem.truncate();
            this.expressionNodePool = expressionNodePool;
            this.reduceTaskFactory = () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
            this.validateSampleByFillType = configuration.isValidateSampleByFillType();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @TestOnly
    public static int[][] actualUnionCastMatrix() {
        return UNION_CAST_MATRIX;
    }

    @TestOnly
    public static int[][] expectedUnionCastMatrix() {
        final int[][] expected = new int[NULL + 1][NULL + 1];
        for (int typeA = 0; typeA <= NULL; typeA++) {
            for (int typeB = 0; typeB <= NULL; typeB++) {
                final int outType = (isGeoType(typeA) || isGeoType(typeB) || isDecimalType(typeA) || isDecimalType(typeB)) ? -1 : commonWideningType(typeA, typeB);
                expected[typeA][typeB] = outType;
            }
        }
        return expected;
    }

    @TestOnly
    public static void freeTableNameFunctionsForTesting(@Nullable IQueryModel queryModel, @Nullable Throwable failure) {
        freeTableNameFunctions(queryModel, failure);
    }

    public static int getUnionCastType(int typeA, int typeB) throws SqlException {
        short tagA = tagOf(typeA);
        short tagB = tagOf(typeB);

        final boolean aIsArray = tagA == ARRAY;
        final boolean bIsArray = tagB == ARRAY;
        if (aIsArray && bIsArray) {
            short elementTypeA = decodeArrayElementType(typeA);
            if (elementTypeA != decodeArrayElementType(typeB)) {
                return VARCHAR;
            }
            int dimsA = decodeWeakArrayDimensionality(typeA);
            int dimsB = decodeWeakArrayDimensionality(typeB);
            if (dimsA == -1 || dimsB == -1) {
                throw SqlException.$(0, "array bind variables are not supported in UNION queries");
            }
            return encodeArrayType(elementTypeA, Math.max(dimsA, dimsB));
        } else if (aIsArray) {
            if (tagB == DOUBLE) {
                // if B is scalar then we coarse it to array of the same dimensionality as A is
                return typeA;
            }
            return (tagB == STRING) ? STRING : VARCHAR;
        } else if (bIsArray) {
            if (tagA == DOUBLE) {
                return typeB;
            }
            return (tagA == STRING ? STRING : VARCHAR);
        }

        int geoBitsA = getGeoHashBits(typeA);
        int geoBitsB = getGeoHashBits(typeB);
        boolean isGeoHashA = ColumnType.isGeoHash(typeA);
        boolean isGeoHashB = ColumnType.isGeoHash(typeB);
        if (isGeoHashA != isGeoHashB) {
            // One type is geohash, the other isn't. Since a stringy type can be parsed
            // into geohash, output geohash when the other type is stringy. If not,
            // cast both types to string.
            return isStringyType(typeA) ? typeB
                    : isStringyType(typeB) ? typeA
                      : STRING;
        }
        if (isGeoHashA) {
            // Both types are geohash, resolve to the one with fewer geohash bits.
            return geoBitsA < geoBitsB ? typeA : typeB;
        }

        boolean isDecimalA = ColumnType.isDecimalType(tagA);
        boolean isDecimalB = ColumnType.isDecimalType(tagB);
        if (isDecimalA || isDecimalB) {
            int a = DecimalUtil.getTypePrecisionScale(typeA);
            int b = DecimalUtil.getTypePrecisionScale(typeB);
            if (a != 0 && b != 0) {
                // Both types are decimal/implicitly castable to decimal.
                int precisionA = Numbers.decodeLowShort(a);
                int scaleA = Numbers.decodeHighShort(a);
                int precisionB = Numbers.decodeLowShort(b);
                int scaleB = Numbers.decodeHighShort(b);
                final int scale = Math.max(scaleA, scaleB);
                final int precision = Math.min(Math.max(precisionA - scaleA, precisionB - scaleB) + scale, Decimals.MAX_PRECISION);
                return ColumnType.getDecimalType(precision, scale);
            }
            // We also support casting between decimal and stringy types.
            return isStringyType(typeA) ? typeB :
                    isStringyType(typeB) ? typeA :
                    ColumnType.STRING; // Fallback should be supported by any type
        }

        if (tagA == INTERVAL || tagB == INTERVAL) {
            if (tagA == INTERVAL && tagB == INTERVAL) {
                return Math.max(typeA, typeB);
            }
            if (tagA == INTERVAL && tagB == NULL) {
                return typeA;
            }
            if (tagB == INTERVAL && tagA == NULL) {
                return typeB;
            }
        }

        // Neither type is geohash, use the type cast matrix to resolve.
        int result = UNION_CAST_MATRIX[tagA][tagB];

        //  indicate at least one of typeA or typeB is timestamp(timestamp_ns) type
        if (result == TIMESTAMP) {
            if (isTimestamp(typeA) && isTimestamp(typeB)) {
                return getHigherPrecisionTimestampType(typeA, typeB);
            } else if (isTimestamp(typeA)) {
                return typeA;
            } else {
                return typeB;
            }
        }
        return result;
    }

    @Override
    public void clear() {
        for (int i = 0, n = whereClauseParsers.size(); i < n; i++) {
            whereClauseParsers.getQuick(i).clear();
        }
        // clear() runs only at a top-level compilation boundary (it resets the depth to 0), never
        // mid-compile, so releasing the deep parsers an earlier deeply-nested compile grew on demand
        // is safe. Each has already had its borrowed models freed by clear() above; dropping the
        // surplus references lets them be collected instead of pinning O(maxDepth) parser scratch
        // state for the compiler lifetime. The shallow head stays cached for zero-GC reuse.
        if (whereClauseParsers.size() > MAX_RETAINED_WHERE_CLAUSE_PARSERS) {
            whereClauseParsers.remove(MAX_RETAINED_WHERE_CLAUSE_PARSERS, whereClauseParsers.size() - 1);
        }
        // The per-depth scratch snapshots follow the same retention bound.
        if (scratchSnapshots.size() > MAX_RETAINED_WHERE_CLAUSE_PARSERS) {
            scratchSnapshots.remove(MAX_RETAINED_WHERE_CLAUSE_PARSERS, scratchSnapshots.size() - 1);
        }
        horizonJoinSlaveModel = null;
        rowIdOrderByModel = null;
        isRowIdOrderByFrameReaderAbove = false;
        whereClauseParserDepth = 0;
        workerCopyDepth = 0;
        symbolEstimator.clear();
        intListPool.clear();
        // `prefixes` holds the within(...) filter extracted for one query, and the extraction runs only
        // while the within-latest-by optimisation is enabled. Clearing here keeps that filter out of the
        // factories a later compilation generates.
        prefixes.clear();
        pushdownFilterExtractor.clear();
        markoutHorizonContext.clear();
        sharedFactoryCache.clear();
        generationState.clear();
    }

    @Override
    public void close() {
        generationState.setPreparationHook(null);
        generationState.clear();
        sharedFactoryCache.clear();
        Throwable failure = null;
        for (int i = 0, n = whereClauseParsers.size(); i < n; i++) {
            try {
                whereClauseParsers.getQuick(i).clear();
            } catch (Throwable th) {
                if (failure == null) {
                    failure = th;
                } else {
                    failure.addSuppressed(th);
                }
            }
        }
        // Bound the test hook by this generator's lifetime: clear() runs on every compile, so it
        // cannot own the reset, but a hook must never outlive the compiler that installed it.
        unionSymbolProjectionTestHook = null;
        Misc.free(jitIRMem);
        CairoException.rethrowCleanupFailure(failure);
    }

    @NotNull
    public Function compileBooleanFilter(
            ExpressionNode expr,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final Function filter = functionParser.parseFunction(expr, metadata, executionContext);
        if (isBoolean(filter.getType())) {
            return filter;
        }
        // a scalar boolean sub-query used directly as a predicate evaluates once per execution
        final Function coerced = BooleanSubQueryFunction.maybeWrap(filter, expr.position);
        if (coerced != null) {
            return coerced;
        }
        Misc.free(filter);
        throw SqlException.$(expr.position, "boolean expression expected");
    }

    @NotNull
    public Function compileJoinFilter(
            ExpressionNode expr,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        // Caller owns metadata cleanup. Every call site in generateJoins
        // has an outer catch that frees the relevant join metadata (or the
        // master factory whose metadata it is), so freeing it here would
        // either double-free a JoinRecordMetadata or close a master
        // factory's still-in-use metadata.
        return compileBooleanFilter(expr, metadata, executionContext);
    }

    /**
     * Compiles joined functions independently of child cursor construction and planner selection.
     */
    public HashJoinGroupByFunctions compileHashJoinGroupByFunctions(
            IQueryModel model,
            HashJoinGroupByMetadata metadata,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return new HashJoinGroupByFunctions(this, configuration, asm, functionParser,
                model, metadata, workerCount, executionContext);
    }

    /**
     * Typed whitebox seam for {@link #compilePerWorkerInnerProjectionFunctions}: it lets tests
     * pin the per-worker clone/borrow contract without reflecting private members.
     */
    @TestOnly
    public @Nullable WorkerFunctionLists compilePerWorkerInnerProjectionFunctionsForTesting(
            SqlExecutionContext executionContext,
            ObjList<QueryColumn> queryColumns,
            ObjList<Function> innerProjectionFunctions,
            int workerCount,
            RecordMetadata metadata,
            IntList projectionFunctionFlags
    ) throws SqlException {
        return compilePerWorkerInnerProjectionFunctions(
                executionContext,
                queryColumns,
                innerProjectionFunctions,
                workerCount,
                metadata,
                projectionFunctionFlags
        );
    }

    /**
     * Typed whitebox seam for {@link #compileWorkerGroupByFunctionsConditionally}: it lets tests
     * pin the dedicated not-keyed aggregate clone contract without reflecting private members.
     */
    @TestOnly
    public @Nullable ObjList<ObjList<GroupByFunction>> compileWorkerGroupByFunctionsConditionallyForTesting(
            SqlExecutionContext executionContext,
            ObjList<QueryColumn> queryColumns,
            ObjList<Function> innerProjectionFunctions,
            int workerCount,
            RecordMetadata metadata,
            IntList projectionFunctionFlags
    ) throws SqlException {
        return compileWorkerGroupByFunctionsConditionally(
                executionContext,
                queryColumns,
                innerProjectionFunctions,
                workerCount,
                metadata,
                projectionFunctionFlags
        );
    }

    /**
     * Closes table-function factories that the optimizer attached to a query graph but generation
     * did not transfer. Transfer sites null the model field, so detaching each remaining field
     * before close prevents duplicate ownership across shared model references.
     * <p>
     * {@code failure} carries the in-flight exception when cleanup runs on an error path: a close
     * failure attaches to it as a suppressed exception rather than masking it. Callers cleaning up
     * on a success or retry path have no such exception and pass null, which lets a close failure
     * propagate.
     */
    static void freeTableNameFunctions(@Nullable IQueryModel queryModel, @Nullable Throwable failure) {
        if (queryModel == null) {
            return;
        }

        final ObjList<IQueryModel> pending = new ObjList<>();
        final ObjHashSet<IQueryModel> visited = new ObjHashSet<>();
        pending.add(queryModel);
        while (pending.size() > 0) {
            IQueryModel current = pending.popLast();
            if (current instanceof QueryModelWrapper wrapper) {
                current = wrapper.getDelegate();
            }
            if (current == null || !visited.add(current)) {
                continue;
            }

            final RecordCursorFactory tableNameFunction = current.getTableNameFunction();
            current.setTableNameFunction(null);
            if (failure != null) {
                Misc.free(tableNameFunction, failure);
            } else {
                Misc.free(tableNameFunction);
            }

            final ObjList<ExpressionNode> expressionModels = current.getExpressionModels();
            for (int i = 0, n = expressionModels.size(); i < n; i++) {
                final IQueryModel expressionModel = expressionModels.getQuick(i).queryModel;
                if (expressionModel != null) {
                    pending.add(expressionModel);
                }
            }

            final IQueryModel nestedModel = current.getNestedModel();
            if (nestedModel != null) {
                pending.add(nestedModel);
            }

            final ObjList<IQueryModel> joinModels = current.getJoinModels();
            for (int i = 1, n = joinModels.size(); i < n; i++) {
                pending.add(joinModels.getQuick(i));
            }

            final IQueryModel unionModel = current.getUnionModel();
            if (unionModel != null) {
                pending.add(unionModel);
            }
        }
    }

    public RecordCursorFactory generate(@Transient IQueryModel model, @Transient SqlExecutionContext executionContext) throws SqlException {
        final boolean isOutermost = whereClauseParserDepth == 0;
        try {
            return generateAttempt(model, executionContext);
        } finally {
            if (isOutermost) {
                // The cache borrows factories from the returned tree. A retry can reuse model
                // identities, so neither borrowed factories nor snapshots may survive an attempt.
                generationState.clear();
                sharedFactoryCache.clear();
            }
        }
    }

    private RecordCursorFactory generateAttempt(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final int parserIndex = whereClauseParserDepth;
        while (whereClauseParsers.size() <= parserIndex) {
            whereClauseParsers.add(new WhereClauseParser());
        }
        final WhereClauseParser parser = whereClauseParsers.getQuick(parserIndex);
        parser.clearTransientState();
        // Carry the speculative scalar sub-query bound nesting depth down to the nested parser.
        // Each generation depth uses its own parser instance, so the budget that bounds the
        // doubling compile in WhereClauseParser only survives if it is seeded from the parent.
        parser.setScalarBoundDepth(parserIndex == 0 ? 0 : whereClauseParsers.getQuick(parserIndex - 1).childScalarBoundDepth());
        // A nested call generates a sub-query, such as a cursor function's, while the caller is in the
        // middle of a generation step: GROUP BY, for example, clears its key and value types, parses
        // its functions, fills the types and only then builds its map from them. The sub-query's own
        // joins, sorts and GROUP BYs reuse the same scratch fields, so this call saves the caller's
        // contents and restores them on exit.
        final GenerationScratch callerScratch = parserIndex > 0 ? saveScratch(parserIndex - 1) : null;
        whereClauseParserDepth++;
        Throwable failure = null;
        boolean hasEntered = false;
        try {
            if (parserIndex == 0) {
                sharedFactoryCache.clear();
                generationState.begin(model, expressionNodePool);
            } else {
                hasEntered = generationState.enterRegion(model, expressionNodePool);
            }
            return generateQuery(model, executionContext, true);
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            generationState.exitRegion(hasEntered);
            whereClauseParserDepth--;
            try {
                // The borrowed models own scalar sub-query factories until buildIntervalModel() hands
                // them downstream; free them here so a throw before that handoff does not leak the
                // open factory. On the success path ownership was already transferred, so this is a
                // no-op free. Preserve the in-flight failure by suppressing any cleanup failure onto it.
                if (failure != null) {
                    try {
                        freeTableNameFunctions(model, failure);
                    } catch (Throwable cleanupFailure) {
                        if (cleanupFailure != failure) {
                            failure.addSuppressed(cleanupFailure);
                        }
                    }
                    try {
                        parser.freeBorrowedModels();
                    } catch (Throwable cleanupFailure) {
                        if (cleanupFailure != failure) {
                            failure.addSuppressed(cleanupFailure);
                        }
                    }
                    try {
                        parser.freeScalarBoundCompileCaches();
                    } catch (Throwable cleanupFailure) {
                        if (cleanupFailure != failure) {
                            failure.addSuppressed(cleanupFailure);
                        }
                    }
                } else {
                    parser.freeBorrowedModels();
                    // A speculative sub-query compile parked for a declined bound is claimed by the
                    // residual filter, which is generated inside the call above. Anything still parked
                    // here was never claimed, so release it rather than hold an open factory.
                    parser.freeScalarBoundCompileCaches();
                }
            } finally {
                // The caller gets its scratch state back after the cleanup above, also when that
                // cleanup throws, so a failure in one never skips the other. restoreScratch() copies
                // into the capacity each field already had, so it does not allocate.
                if (callerScratch != null) {
                    restoreScratch(callerScratch);
                }
            }
        }
    }

    /**
     * Wraps the plan of the explained statement's query, generated by the caller, for EXPLAIN.
     *
     * @param factory the plan of the statement's query, or null when the statement has none
     */
    public RecordCursorFactory generateExplain(@Transient ExplainModel model, @Nullable RecordCursorFactory factory) {
        final ExecutionModel innerModel = model.getInnerExecutionModel();
        if (factory == null || innerModel.getModelType() != IQueryModel.QUERY) {
            factory = new RecordCursorFactoryStub(innerModel, factory);
        }
        return new ExplainPlanFactory(factory, model.getFormat());
    }

    public RecordCursorFactory generateExplain(IQueryModel model, RecordCursorFactory factory, int format) {
        RecordCursorFactory recordCursorFactory = new RecordCursorFactoryStub(model, factory);
        return new ExplainPlanFactory(recordCursorFactory, format);
    }

    public BytecodeAssembler getAsm() {
        return asm;
    }

    public EntityColumnFilter getEntityColumnFilter() {
        return entityColumnFilter;
    }

    @TestOnly
    public QueryModelGenerationState getGenerationStateForTesting() {
        return generationState;
    }

    public ListColumnFilter getIndexColumnFilter() {
        return listColumnFilterA;
    }

    public RecordComparatorCompiler getRecordComparatorCompiler() {
        return recordComparatorCompiler;
    }

    @TestOnly
    public int getWhereClauseParserPoolSizeForTesting() {
        return whereClauseParsers.size();
    }

    @TestOnly
    public void setUnionSymbolProjectionTestHook(@Nullable UnionSymbolProjectionTestHook hook) {
        unionSymbolProjectionTestHook = hook;
    }

    public IntList toOrderIndices(RecordMetadata m, ObjList<ExpressionNode> orderBy, IntList orderByDirection) throws SqlException {
        final IntList indices = intListPool.next();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            ExpressionNode tok = orderBy.getQuick(i);
            int index = SqlUtil.getColumnIndexQuiet(m, tok.token);
            if (index == -1) {
                throw SqlException.invalidColumn(tok.position, tok.token);
            }

            // shift index by 1 to use sign as sort direction
            index++;

            // negative column index means descending order of sort
            if (orderByDirection.getQuick(i) == IQueryModel.ORDER_DIRECTION_DESCENDING) {
                index = -index;
            }

            indices.add(index);
        }
        return indices;
    }

    // A peeled HORIZON slave exposes columns its projection dropped. They keep their record
    // positions for the borrowed filter, but only the projected names may resolve.
    private static void addHorizonJoinSlaveColumns(
            LegacyJoinRecordMetadata metadata,
            CharSequence slaveAlias,
            RecordMetadata slaveMetadata,
            @Nullable RecordMetadata slaveProjectionMetadata
    ) {
        for (int i = 0, n = slaveMetadata.getColumnCount(); i < n; i++) {
            final TableColumnMetadata m = slaveMetadata.getColumnMetadata(i);
            if (slaveProjectionMetadata == null || slaveProjectionMetadata.getColumnIndexQuiet(m.getColumnName()) > -1) {
                metadata.add(slaveAlias, m);
            } else {
                metadata.addHidden(slaveAlias, m);
            }
        }
    }

    private static boolean allGroupsFirstLastWithSingleSymbolFilter(IQueryModel model, RecordMetadata metadata) {
        final ObjList<QueryColumn> columns = model.getColumns();
        CharSequence symbolToken = null;
        int timestampIdx = metadata.getTimestampIndex();

        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            final ExpressionNode node = column.getAst();

            if (node.type == LITERAL) {
                int idx = SqlUtil.getColumnIndex(metadata, node.token);
                int columnType = metadata.getColumnType(idx);
                if (isTimestamp(columnType)) {
                    if (idx != timestampIdx) {
                        return false;
                    }
                } else if (columnType == SYMBOL) {
                    if (symbolToken == null) {
                        symbolToken = node.token;
                    } else if (!Chars.equalsIgnoreCase(symbolToken, node.token)) {
                        return false; // more than one key symbol column
                    }
                } else {
                    return false;
                }
            } else {
                ExpressionNode columnAst = column.getAst();
                CharSequence token = columnAst.token;
                if (!isFirstKeyword(token) && !isLastKeyword(token)) {
                    return false;
                }

                if (columnAst.rhs.type != LITERAL) {
                    return false;
                }
                int argColIndex = SqlUtil.getColumnIndex(metadata, columnAst.rhs.token);
                if (argColIndex < 0) {
                    return false;
                }
                // SampleByFirstLastRecord does not support variable-width
                // types; fall back to the general SAMPLE BY path for arrays.
                if (ColumnType.isArray(metadata.getColumnType(argColIndex))) {
                    return false;
                }
            }
        }

        return true;
    }

    /**
     * Checks if all selected columns can be served from the covering index
     * sidecar. Returns a mapping array (query col → include idx, or -1 for the
     * indexed symbol column) if fully covered, or null otherwise.
     */
    private static int[] buildCoveringIndexMapping(
            TableReader reader,
            int keyReaderColIdx,
            IntList columnIndexes,
            RecordMetadata queryMeta
    ) {
        IntList coveringIndices = reader.getMetadata().getColumnMetadata(keyReaderColIdx).getCoveringColumnIndices();
        if (coveringIndices == null || coveringIndices.size() == 0) {
            return null;
        }
        int queryColCount = queryMeta.getColumnCount();
        int[] mapping = new int[queryColCount];
        for (int q = 0; q < queryColCount; q++) {
            int readerColIdx = columnIndexes.getQuick(q);
            if (readerColIdx == keyReaderColIdx) {
                mapping[q] = -1; // symbol column — value known from WHERE key
                continue;
            }
            int writerColIdx = reader.getMetadata().getWriterIndex(readerColIdx);
            int includeIdx = -1;
            for (int c = 0, cn = coveringIndices.size(); c < cn; c++) {
                if (coveringIndices.getQuick(c) == writerColIdx) {
                    includeIdx = c;
                    break;
                }
            }
            if (includeIdx < 0) {
                return null; // not covered — fallback to regular scan
            }
            mapping[q] = includeIdx;
        }
        return mapping;
    }

    /**
     * Examines an optimized GROUP BY before generateSubQuery constructs the ordinary join and
     * returns the fused hash join aggregation shape, or null when the query does not qualify.
     * generateSelectGroupBy() compiles the returned candidate into the fused factory when the
     * parallel hash join GROUP BY flag is enabled, and falls back to the ordinary plan otherwise.
     */
    @Nullable
    public static HashJoinGroupByCandidate getHashJoinGroupByCandidate(
            IQueryModel groupByModel,
            FunctionParser functionParser,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return HashJoinGroupByCandidate.analyse(groupByModel, functionParser, executionContext);
    }

    /**
     * Whether a covering scan on this key may have to answer the NULL key, and therefore needs
     * a backup plan for partitions that carry a column top. True for a literal {@code null},
     * which resolves to {@code VALUE_IS_NULL} at compile time, and for a runtime constant,
     * whose value is not known until it is bound. A literal that names a real symbol -- or one
     * that names no symbol at all -- can never be NULL and needs nothing.
     */
    private static boolean canKeyBeNull(Function symbolFunc) {
        return symbolFunc.isRuntimeConstant() || symbolFunc.getStrA(null) == null;
    }

    /**
     * Whether any element of an IN-list key can resolve to NULL, and so make the scan ask for
     * the NULL key. See {@link #canKeyBeNull}: a literal {@code null} resolves here, a runtime
     * constant does not resolve until it is bound.
     */
    private static boolean canAnyKeyBeNull(ObjList<Function> keyValueFuncs) {
        for (int i = 0, n = keyValueFuncs.size(); i < n; i++) {
            if (canKeyBeNull(keyValueFuncs.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    // WindowFunction.initRecordComparator() for the parsed ORDER BY, resolving the order indices when the caller has
    // none, as master's window functions did.
    private void initRecordComparator(
            WindowFunction function,
            RecordMetadata metadata,
            ArrayColumnTypes chainTypes,
            @Nullable IntList orderIndices,
            ObjList<ExpressionNode> orderBy,
            IntList orderByDirections
    ) throws SqlException {
        final int orderCount = orderBy.size();
        final IntList orderPositions = new IntList(orderCount);
        final ObjList<CharSequence> orderNames = new ObjList<>(orderCount);
        for (int i = 0; i < orderCount; i++) {
            final ExpressionNode node = orderBy.getQuick(i);
            orderPositions.add(node.position);
            orderNames.add(node.token);
        }
        function.initRecordComparator(
                asm,
                recordComparatorCompiler,
                getIndexColumnFilter(),
                metadata,
                chainTypes,
                orderIndices != null ? orderIndices : toOrderIndices(metadata, orderBy, orderByDirections),
                orderPositions,
                orderNames,
                orderByDirections
        );
    }

    /**
     * Whether to build a backup plan for a single covering key. A NULL key over a partition that
     * carries a column top has no posting and so no sidecar entry to decode, and only the key's
     * nullability is a compile-time fact -- see {@link #canKeyBeNull}.
     * <p>
     * {@code /*+ force_use_covering *}{@code /} suppresses the backup outright. It is a promise
     * about the COLUMN, not the key: that no partition the scan reads carries a top for it, so
     * the covering scan can answer the NULL key too. That is runtime state the planner cannot
     * check, which is why it takes the query's word for it here --
     * {@link CoveringIndexRecordCursorFactory} re-checks the promise per open and throws if it
     * was broken.
     */
    private static boolean isBackupNeeded(Function symbolFunc, IQueryModel model) {
        return canKeyBeNull(symbolFunc) && !SqlHints.hasForceUseCoveringHint(model);
    }

    /**
     * The IN-list twin of {@link #isBackupNeeded}.
     */
    private static boolean isBackupNeededForList(ObjList<Function> keyValueFuncs, IQueryModel model) {
        return canAnyKeyBeNull(keyValueFuncs) && !SqlHints.hasForceUseCoveringHint(model);
    }

    /**
     * The plain single-key index scan a covering factory falls back to: the same plan this
     * method's caller builds when {@code /*+ no_covering *}{@code /} is set, minus the filter.
     * The filter stays with the wrapper above the covering factory, which applies it to
     * whichever of the two delegates runs, so putting it here too would both double-filter and
     * double-own the function.
     * <p>
     * The returned factory OWNS {@code dfcFactory} and {@code symbolFunc}: the covering factory
     * shares both with it rather than duplicating them, and frees them through this backup. It owns
     * them from the call on, freeing them when it throws.
     */
    private static RecordCursorFactory buildSingleSymbolIndexScan(
            CairoConfiguration configuration,
            RecordMetadata queryMeta,
            PartitionFrameCursorFactory dfcFactory,
            int keyColumnIndex,
            Function symbolFunc,
            int indexDirection,
            boolean followsOrderByAdvice,
            IntList columnIndexes,
            IntList columnSizeShifts,
            boolean supportsRandomAccess
    ) {
        final RowCursorFactory rcf = new DeferredSymbolIndexRowCursorFactory(keyColumnIndex, symbolFunc, indexDirection);
        return new DeferredSingleSymbolFilterPageFrameRecordCursorFactory(
                configuration,
                keyColumnIndex,
                symbolFunc,
                rcf,
                queryMeta,
                dfcFactory,
                followsOrderByAdvice,
                columnIndexes,
                columnSizeShifts,
                supportsRandomAccess
        );
    }

    /**
     * The plain {@code LATEST ON} index scan a covering factory falls back to: the same plan its
     * caller builds when {@code /*+ no_covering *}{@code /} is set.
     * <p>
     * The returned factory owns {@code dfcFactory}, {@code filter} and {@code symbolFunc}.
     */
    private static RecordCursorFactory buildLatestByIndexScan(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            PartitionFrameCursorFactory dfcFactory,
            int latestByIndex,
            Function symbolFunc,
            @Nullable Function filter,
            IntList columnIndexes,
            IntList columnSizeShifts
    ) {
        if (filter == null) {
            final RowCursorFactory rcf = new LatestByValueDeferredIndexedRowCursorFactory(latestByIndex, symbolFunc);
            return new PageFrameRecordCursorFactory(
                    configuration,
                    metadata,
                    dfcFactory,
                    rcf,
                    false,
                    null,
                    false,
                    columnIndexes,
                    columnSizeShifts,
                    true,
                    false,
                    true
            );
        }
        return new LatestByValueDeferredIndexedFilteredRecordCursorFactory(
                configuration,
                metadata,
                dfcFactory,
                latestByIndex,
                symbolFunc,
                filter,
                columnIndexes,
                columnSizeShifts
        );
    }

    private static void buildHorizonColumnMappings(
            RecordMetadata innerMetadata,
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            CharSequence horizonAlias,
            CharSequence slaveAlias,
            RecordMetadata slaveMetadata,
            int[] columnSources,
            int[] columnIndices,
            int queryPosition
    ) throws SqlException {
        for (int i = 0, n = innerMetadata.getColumnCount(); i < n; i++) {
            final CharSequence fullName = innerMetadata.getColumnName(i);

            // Parse "tableAlias.columnName" format
            int dotIndex = Chars.indexOfLastUnquoted(fullName, '.');
            if (dotIndex > 0) {
                CharSequence tableAlias = fullName.subSequence(0, dotIndex);
                CharSequence columnName = fullName.subSequence(dotIndex + 1, fullName.length());
                if (masterAlias != null && Chars.equalsIgnoreCase(tableAlias, masterAlias)) {
                    int colIdx = SqlUtil.getColumnIndexQuiet(masterMetadata, columnName);
                    if (colIdx < 0) {
                        throw SqlException.$(queryPosition, "failed to resolve table.column: ").put(fullName);
                    }
                    columnSources[i] = HorizonJoinRecord.SOURCE_MASTER;
                    columnIndices[i] = colIdx;
                    continue;
                }
                if (Chars.equalsIgnoreCase(tableAlias, horizonAlias)) {
                    columnSources[i] = HorizonJoinRecord.SOURCE_SEQUENCE;
                    if (Chars.equalsIgnoreCase(columnName, "offset")) {
                        columnIndices[i] = 0;
                    } else if (Chars.equalsIgnoreCase(columnName, "timestamp")) {
                        columnIndices[i] = 1;
                    } else {
                        throw SqlException.$(queryPosition, "unknown horizon column: ").put(columnName);
                    }
                    continue;
                }
                if (slaveAlias != null && Chars.equalsIgnoreCase(tableAlias, slaveAlias)) {
                    int colIdx = SqlUtil.getColumnIndexQuiet(slaveMetadata, columnName);
                    if (colIdx < 0) {
                        throw SqlException.$(queryPosition, "failed to resolve table.column: ").put(fullName);
                    }
                    columnSources[i] = HorizonJoinRecord.SOURCE_SLAVE;
                    columnIndices[i] = colIdx;
                    continue;
                }
                throw SqlException.$(queryPosition, "failed to resolve table.column: ").put(fullName);
            }
            // No alias prefix - try matching by name in priority order
            // Horizon columns first (offset, timestamp)
            if (Chars.equalsIgnoreCase(fullName, "offset")) {
                columnSources[i] = HorizonJoinRecord.SOURCE_SEQUENCE;
                columnIndices[i] = 0;
                continue;
            }
            if (Chars.equalsIgnoreCase(fullName, "timestamp")) {
                columnSources[i] = HorizonJoinRecord.SOURCE_SEQUENCE;
                columnIndices[i] = 1;
                continue;
            }
            int idx = SqlUtil.getColumnIndexQuiet(slaveMetadata, fullName);
            if (idx >= 0) {
                columnSources[i] = HorizonJoinRecord.SOURCE_SLAVE;
                columnIndices[i] = idx;
                continue;
            }
            idx = SqlUtil.getColumnIndexQuiet(masterMetadata, fullName);
            if (idx >= 0) {
                columnSources[i] = HorizonJoinRecord.SOURCE_MASTER;
                columnIndices[i] = idx;
                continue;
            }
            throw SqlException.$(queryPosition, "failed to resolve column: ").put(fullName);
        }
    }

    private static void buildMultiHorizonColumnMappings(
            RecordMetadata innerMetadata,
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            CharSequence horizonAlias,
            CharSequence[] slaveAliases,
            RecordMetadata[] slaveMetadatas,
            int[] columnSources,
            int[] columnIndices,
            int queryPosition
    ) throws SqlException {
        for (int i = 0, n = innerMetadata.getColumnCount(); i < n; i++) {
            final CharSequence fullName = innerMetadata.getColumnName(i);

            int dotIndex = Chars.indexOfLastUnquoted(fullName, '.');
            if (dotIndex > 0) {
                CharSequence tableAlias = fullName.subSequence(0, dotIndex);
                CharSequence columnName = fullName.subSequence(dotIndex + 1, fullName.length());

                if (masterAlias != null && Chars.equalsIgnoreCase(tableAlias, masterAlias)) {
                    int colIdx = SqlUtil.getColumnIndexQuiet(masterMetadata, columnName);
                    if (colIdx < 0) {
                        throw SqlException.$(queryPosition, "failed to resolve table.column: ").put(fullName);
                    }
                    columnSources[i] = MultiHorizonJoinRecord.SOURCE_MASTER;
                    columnIndices[i] = colIdx;
                    continue;
                }
                if (Chars.equalsIgnoreCase(tableAlias, horizonAlias)) {
                    columnSources[i] = MultiHorizonJoinRecord.SOURCE_SEQUENCE;
                    if (Chars.equalsIgnoreCase(columnName, "offset")) {
                        columnIndices[i] = 0;
                    } else if (Chars.equalsIgnoreCase(columnName, "timestamp")) {
                        columnIndices[i] = 1;
                    } else {
                        throw SqlException.$(queryPosition, "unknown horizon column: ").put(columnName);
                    }
                    continue;
                }
                boolean found = false;
                for (int s = 0; s < slaveAliases.length; s++) {
                    if (slaveAliases[s] != null && Chars.equalsIgnoreCase(tableAlias, slaveAliases[s])) {
                        int colIdx = SqlUtil.getColumnIndexQuiet(slaveMetadatas[s], columnName);
                        if (colIdx < 0) {
                            throw SqlException.$(queryPosition, "failed to resolve table.column: ").put(fullName);
                        }
                        columnSources[i] = MultiHorizonJoinRecord.SOURCE_SLAVE_BASE + s;
                        columnIndices[i] = colIdx;
                        found = true;
                        break;
                    }
                }
                if (found) {
                    continue;
                }
                throw SqlException.$(queryPosition, "failed to resolve table.column: ").put(fullName);
            }

            // No alias prefix - try matching by name
            if (Chars.equalsIgnoreCase(fullName, "offset")) {
                columnSources[i] = MultiHorizonJoinRecord.SOURCE_SEQUENCE;
                columnIndices[i] = 0;
                continue;
            }
            if (Chars.equalsIgnoreCase(fullName, "timestamp")) {
                columnSources[i] = MultiHorizonJoinRecord.SOURCE_SEQUENCE;
                columnIndices[i] = 1;
                continue;
            }
            boolean found = false;
            for (int s = 0; s < slaveMetadatas.length; s++) {
                int idx = SqlUtil.getColumnIndexQuiet(slaveMetadatas[s], fullName);
                if (idx >= 0) {
                    columnSources[i] = MultiHorizonJoinRecord.SOURCE_SLAVE_BASE + s;
                    columnIndices[i] = idx;
                    found = true;
                    break;
                }
            }
            if (found) {
                continue;
            }
            int idx = SqlUtil.getColumnIndexQuiet(masterMetadata, fullName);
            if (idx >= 0) {
                columnSources[i] = MultiHorizonJoinRecord.SOURCE_MASTER;
                columnIndices[i] = idx;
                continue;
            }
            throw SqlException.$(queryPosition, "failed to resolve column: ").put(fullName);
        }
    }

    // Both the streaming and the cached window path decide whether the model's ORDER BY already
    // delivers the window's. They used to carry hand-copied loops, which is how one of the two came
    // to index the key list past its end; one implementation now serves both call sites.
    private static boolean canDismissWindowOrder(LowerCaseCharSequenceIntHashMap orderHash, WindowExpression windowExpr) {
        // Reads the window order's length here rather than taking it as a parameter: the bug this
        // method exists to prevent was a length that disagreed with the list it indexed, and a
        // caller-supplied one is the same hazard one step removed.
        final int windowOrderSize = windowExpr.getOrderBy().size();
        // The loop walks both orders positionally and indexes keys(), so bound on keys().size().
        // A window order longer than the model's asks for a finer sort than the model delivers and
        // could not be dismissed anyway.
        if (windowOrderSize == 0 || windowOrderSize > orderHash.keys().size()) {
            return false;
        }
        for (int j = 0; j < windowOrderSize; j++) {
            ExpressionNode node = windowExpr.getOrderBy().getQuick(j);
            int direction = windowExpr.getOrderByDirection().getQuick(j);
            if (!Chars.equalsIgnoreCase(node.token, orderHash.keys().get(j))
                    || orderHash.get(node.token) != direction) {
                return false;
            }
        }
        return true;
    }

    // The cap master's parallel HORIZON JOIN projection put on the slots of a master row: the offsets times the slaves.
    private static boolean isWithinHorizonSlotCap(int offsetCount, int slaveCount) {
        return (long) offsetCount * slaveCount <= 100;
    }

    private static TimestampSampler newTimestampSampler(TimestampDriver driver, long interval, CharSequence units, int position) throws SqlException {
        if (units.length() == 1) {
            return LegacySimpleTimestampSampler.of(TimestampSamplerFactory.getInstance(driver, interval, units.charAt(0), position));
        }
        // Just in case SqlParser will allow this in the future
        throw SqlException.$(position, "expected one character interval qualifier");
    }

    // When a materialized view refreshes, restricts the reads of its base table to the timestamp range the previous
    // transactions updated, as master's MatViewRefreshSqlExecutionContext did.
    private static void overrideWhereIntrinsics(SqlExecutionContext executionContext, TableToken tableToken, IntrinsicModel intrinsicModel, int timestampType) {
        if (!executionContext.isOverriddenIntrinsics(tableToken)) {
            return;
        }
        // The refresh range always narrows the base table scan, so its boundaries go in as a
        // positive BETWEEN. A NOT BETWEEN on the designated timestamp in the view query leaves
        // the model's BETWEEN polarity negated, which would subtract the range instead.
        intrinsicModel.setBetweenNegated(false);
        // Cannot re-use function instances, they will be cached in the query plan
        // and then can be re-used in another execution context.
        intrinsicModel.setBetweenBoundary(new IndexedParameterLinkFunction(1, timestampType, 0), 0);
        intrinsicModel.setBetweenBoundary(new IndexedParameterLinkFunction(2, timestampType, 0), 0);
    }

    private static SqlException fillTypeMismatch(int position, int fillType, int targetColType) {
        return SqlException.$(position, "fill value of type ").put(ColumnType.nameOf(fillType))
                .put(" cannot fill column of type ").put(ColumnType.nameOf(targetColType));
    }

    // Folds a constant fill value into a constant of the aggregate's type with the conversion
    // INSERT applies, throwing ImplicitCastException where INSERT rejects the value; null when
    // no conversion exists. Text sources convert through their own getters, which are INSERT's
    // implicitCastStrAs* / implicitCastVarcharAs* parsers.
    private static Function foldFillConstant(Function fn, int fromType, int toType) {
        final short fromTag = ColumnType.tagOf(fromType);
        final boolean isText = isTextType(fromType);
        final boolean isFloat = fromTag == ColumnType.FLOAT;
        final boolean isDouble = fromTag == ColumnType.DOUBLE;
        final boolean isString = fromTag == ColumnType.STRING || fromTag == ColumnType.VARCHAR;
        // FLOAT and DOUBLE use INSERT's separate helpers, which range-check differently.
        // Integer sources (BYTE to LONG, DATE, TIMESTAMP) read through getLong, where NULL is
        // LONG_NULL; BYTE and SHORT have no NULL, so INSERT stores 0 there.
        return switch (ColumnType.tagOf(toType)) {
            case ColumnType.BYTE -> ByteConstant.newInstance(isText ? fn.getByte(null)
                    : isFloat ? SqlUtil.implicitCastFloatAsByte(fn.getFloat(null))
                      : isDouble ? SqlUtil.implicitCastDoubleAsByte(fn.getDouble(null))
                        : SqlUtil.implicitCastAsByte(nullAsZero(fn.getLong(null)), fromType));
            case ColumnType.SHORT -> ShortConstant.newInstance(isText ? fn.getShort(null)
                    : isFloat ? SqlUtil.implicitCastFloatAsShort(fn.getFloat(null))
                      : isDouble ? SqlUtil.implicitCastDoubleAsShort(fn.getDouble(null))
                        : SqlUtil.implicitCastAsShort(nullAsZero(fn.getLong(null)), fromType));
            case ColumnType.INT -> IntConstant.newInstance(isText ? fn.getInt(null)
                    : isFloat ? SqlUtil.implicitCastFloatAsInt(fn.getFloat(null))
                      : isDouble ? SqlUtil.implicitCastDoubleAsInt(fn.getDouble(null))
                        : longAsInt(fn.getLong(null), fromType));
            // Integer sources widen to LONG and FLOAT without a fold.
            case ColumnType.LONG -> LongConstant.newInstance(isText ? fn.getLong(null)
                    : isFloat ? SqlUtil.implicitCastFloatAsLong(fn.getFloat(null))
                      : SqlUtil.implicitCastDoubleAsLong(fn.getDouble(null)));
            case ColumnType.FLOAT -> FloatConstant.newInstance(isText ? fn.getFloat(null)
                    : SqlUtil.implicitCastDoubleAsFloat(fn.getDouble(null)));
            case ColumnType.DOUBLE -> DoubleConstant.newInstance(fn.getDouble(null));
            // BYTE -> CHAR has no INSERT conversion to mirror, so only text folds.
            case ColumnType.CHAR -> isString ? CharConstant.newInstance(fn.getChar(null)) : null;
            // A FLOAT, a digit CHAR and an integer are milliseconds: '5' is 5 ms. DOUBLE does not
            // convert to DATE.
            case ColumnType.DATE -> DateConstant.newInstance(
                    isString || ColumnType.isTimestamp(fromType) ? fn.getDate(null)
                            : isFloat ? SqlUtil.implicitCastFloatAsLong(fn.getFloat(null))
                              : fromTag == ColumnType.CHAR ? SqlUtil.implicitCastCharAsType(fn.getChar(null), toType)
                                : fn.getLong(null));
            // Only text converts to IPv4 and LONG256. Only CHAR reaches GEOBYTE: createImplicitCast
            // takes STRING and VARCHAR.
            case ColumnType.IPv4 -> IPv4Constant.newInstance(fn.getIPv4(null));
            case ColumnType.LONG256 -> SqlUtil.implicitCastStrAsLong256(fn.getStrA(null));
            case ColumnType.GEOBYTE ->
                    new GeoByteConstant(SqlUtil.implicitCastCharAsGeoHash(fn.getChar(null), toType), toType);
            default -> null;
        };
    }

    private static boolean isTextType(int columnType) {
        final short tag = ColumnType.tagOf(columnType);
        return tag == ColumnType.STRING || tag == ColumnType.VARCHAR || tag == ColumnType.CHAR;
    }

    private static int longAsInt(long value, int fromType) {
        return value == Numbers.LONG_NULL ? Numbers.INT_NULL : SqlUtil.implicitCastAsInt(value, fromType);
    }

    private static long nullAsZero(long value) {
        return value == Numbers.LONG_NULL ? 0 : value;
    }

    private static void prepareMergeUnionAllFactory(RecordCursorFactory factory) {
        if (factory instanceof MergeUnionAllRecordCursorFactory mergeFactory) {
            mergeFactory.prepareCursor();
        }
    }

    private boolean canMergeUnionAll(
            IQueryModel model,
            RecordCursorFactory factoryA,
            RecordCursorFactory factoryB,
            RecordMetadata metadataA,
            RecordMetadata metadataB
    ) {
        final int timestampIndex = metadataA.getTimestampIndex();
        final int scanDirection = factoryA.getScanDirection();

        // timestamp order is requested directly via order-by advice on this union model or transitively
        final boolean isTsOrderRequested =
                isTimestampOrderRequested(model, metadataA, timestampIndex, scanDirection)
                        || factoryA instanceof MergeUnionAllRecordCursorFactory
                        || (factoryA instanceof UnionSymbolCastRecordCursorFactory symbolCastFactory
                        && symbolCastFactory.getBaseFactory() instanceof MergeUnionAllRecordCursorFactory);
        return timestampIndex != -1
                && timestampIndex == metadataB.getTimestampIndex()
                && metadataA.getColumnType(timestampIndex) == metadataB.getColumnType(timestampIndex)
                && scanDirection == factoryB.getScanDirection()
                && (scanDirection == RecordCursorFactory.SCAN_DIRECTION_FORWARD
                || scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD)
                && isTsOrderRequested;
    }

    // Cheap structural predicate for the parallel top-K gate. Returns true when
    // the outer factory, or a single projection wrapper above it, can reach a
    // page-frame leaf that feeds AsyncTopKRecordCursorFactory. The unified
    // generateOrderBy branch relies on this predicate to decide whether to
    // attempt the gate at all; a negative answer falls through to Sort light
    // without any translation or wrapper inspection.
    //
    // Only a single projection layer is peeled. Two or more stacked projection
    // wrappers above the filter (rare today) silently fall through to Sort
    // light rather than recursing; that keeps the predicate O(1) and the
    // wrapper overrides for translateOrderByColumnToBase / rewrapOverTopK
    // still chain correctly when they run.
    private static boolean canReachPageFrameLeafForTopK(RecordCursorFactory f) {
        if (f.supportsPageFrameCursor() || LegacyRecordCursorFactory.supportsFilterStealing(f)) {
            return true;
        }
        if (LegacyRecordCursorFactory.canPeelForTopK(f)) {
            RecordCursorFactory base = f.getBaseFactory();
            return base != null && !LegacyRecordCursorFactory.canPeelForTopK(base) && (base.supportsPageFrameCursor() || LegacyRecordCursorFactory.supportsFilterStealing(base));
        }
        return false;
    }

    // A table that took the name of the one a model was optimised on, even with the same metadata version, has
    // columns the model does not know of, so the statement compiles again, as it does for a table whose metadata
    // changed. A model that names no table it enumerated has no table id.
    private static void checkTableOfModel(IQueryModel model, TableToken tableToken) {
        final int tableId = model.getTableId();
        if (tableId > -1 && tableId != tableToken.getTableId()) {
            throw TableReferenceOutOfDateException.ofReplacedTable(tableToken, tableId, tableToken.getTableId());
        }
    }

    private static void coerceRuntimeConstantType(Function func, int type, SqlExecutionContext context, CharSequence message, int pos) throws SqlException {
        if (isUndefined(func.getType())) {
            func.assignType(type, context.getBindVariableService());
        } else if ((!func.isConstant() && !func.isRuntimeConstant()) || !ColumnType.isConvertibleFrom(func.getType(), type)) {
            throw SqlException.$(pos, message);
        }
    }

    private static void collectColumnIndexes(
            ArrayDeque<ExpressionNode> sqlNodeStack,
            RecordMetadata metadata,
            ExpressionNode node,
            IntHashSet outIndexes
    ) {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.type == LITERAL) {
                    int index = SqlUtil.getColumnIndexQuiet(metadata, node.token);
                    if (index < 0) {
                        int dot = Chars.indexOfLastUnquoted(node.token, '.');
                        if (dot > -1) {
                            final int len = node.token.length();
                            index = metadata.getColumnIndexQuiet(node.token, dot + 1, len);
                            // Strip the protective quotes off the column part only against verbatim
                            // metadata: a split-on-dot join would re-split a stripped dotted interior
                            // and mis-bind, and it already resolved the composed reference above.
                            if (index < 0 && !metadata.splitsOnDot() && SqlUtil.isQuoteProtectedAlias(node.token, dot + 1, len)) {
                                index = metadata.getColumnIndexQuiet(node.token, dot + 2, len - 1);
                            }
                        }
                    }
                    if (index >= 0) {
                        outIndexes.add(index);
                    }
                    node = null;
                    continue;
                } else {
                    for (int i = 0, n = node.args.size(); i < n; i++) {
                        sqlNodeStack.add(node.args.getQuick(i));
                    }
                    if (node.rhs != null) {
                        sqlNodeStack.push(node.rhs);
                    }
                }
                node = node.lhs;
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    private static RecordCursorFactory createFullFatAsOfJoin(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes mapKeyTypes,
            @Transient ColumnTypes mapValueTypes,
            @Transient ColumnTypes slaveColumnTypes,
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
            int columnSplit,
            RecordValueSink slaveValueSink,
            IntList columnIndex,
            JoinContext joinContext,
            ColumnFilter masterTableKeyColumns,
            long toleranceInterval,
            int slaveValueTimestampIndex
    ) {
        return new AsOfJoinRecordCursorFactory(
                configuration,
                metadata,
                masterFactory,
                slaveFactory,
                mapKeyTypes,
                mapValueTypes,
                slaveColumnTypes,
                masterKeySink,
                slaveKeySink,
                columnSplit,
                slaveValueSink,
                columnIndex,
                joinContext,
                masterTableKeyColumns,
                toleranceInterval,
                slaveValueTimestampIndex
        );
    }

    private static RecordCursorFactory createFullFatLtJoin(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            @Transient ColumnTypes mapKeyTypes,
            @Transient ColumnTypes mapValueTypes,
            @Transient ColumnTypes slaveColumnTypes,
            RecordSink masterKeySink,
            RecordSink slaveKeySink,
            int columnSplit,
            RecordValueSink slaveValueSink,
            IntList columnIndex,
            JoinContext joinContext,
            ColumnFilter masterTableKeyColumns,
            long toleranceInterval,
            int slaveValueTimestampIndex
    ) {
        return new LtJoinRecordCursorFactory(
                configuration,
                metadata,
                masterFactory,
                slaveFactory,
                mapKeyTypes,
                mapValueTypes,
                slaveColumnTypes,
                masterKeySink,
                slaveKeySink,
                columnSplit,
                slaveValueSink,
                columnIndex,
                joinContext,
                masterTableKeyColumns,
                toleranceInterval,
                slaveValueTimestampIndex
        );
    }

    private static boolean directionMatchesScan(int orderDirection, int scanDirection) {
        return (orderDirection == IQueryModel.ORDER_DIRECTION_ASCENDING
                && scanDirection == RecordCursorFactory.SCAN_DIRECTION_FORWARD)
                || (orderDirection == IQueryModel.ORDER_DIRECTION_DESCENDING
                && scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD);
    }

    private static ExpressionNode findBindVariable(ExpressionNode node) {
        if (node == null || node.type == BIND_VARIABLE) {
            return node;
        }
        ExpressionNode bindVariable = findBindVariable(node.lhs);
        if (bindVariable == null) {
            bindVariable = findBindVariable(node.rhs);
        }
        for (int i = 0, n = node.args.size(); bindVariable == null && i < n; i++) {
            bindVariable = findBindVariable(node.args.getQuick(i));
        }
        return bindVariable;
    }

    /**
     * Returns the index of the SAMPLE BY bucket key in the group-by output, or -1 when
     * the output does not carry it. SqlOptimiser.rewriteSampleBy records the bucket key
     * node on the model that holds the fill parameters, and the group-by column that
     * carries that very node is the bucket, under whatever alias the optimizer gave it.
     * The lookup never identifies the bucket by name, so a user column that shares the
     * timestamp's name or collides with the bucket's alias cannot be taken for the
     * bucket (#7838).
     * The TIMESTAMP check guards getTimestampDriver downstream.
     */
    private static int findFillBucketIndex(IQueryModel model, RecordMetadata metadata, IQueryModel fillModel) {
        final ExpressionNode bucketKey = fillModel.getFillBucketKey();
        assert bucketKey != null : "rewriteSampleBy records fillBucketKey together with fillStride";
        if (bucketKey == null) {
            return -1;
        }
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            if (column.getAst() == bucketKey) {
                final int index = SqlUtil.getColumnIndexQuiet(metadata, column.getAlias());
                return index >= 0 && ColumnType.isTimestamp(metadata.getColumnType(index)) ? index : -1;
            }
        }
        return -1;
    }

    /**
     * Finds the position of the leftmost column in a rejected HORIZON JOIN WHERE clause that
     * does not belong to the left-hand side, so that the error points at the offending token
     * rather than at the root of the clause.
     *
     * @param sqlNodeStack reusable traversal stack
     * @param model        the parent model containing join models
     * @param clause       the rejected filter clause
     * @return the position of the leftmost right-hand or offset column, or the clause position
     * when no column resolves to the right-hand side
     */
    private static int findHorizonFilterColumnPosition(
            ArrayDeque<ExpressionNode> sqlNodeStack,
            IQueryModel model,
            ExpressionNode clause
    ) {
        int position = Integer.MAX_VALUE;
        ExpressionNode node = clause;
        sqlNodeStack.clear();
        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.type == LITERAL) {
                    if (node.position < position && isHorizonRightHandLiteral(model, node.token)) {
                        position = node.position;
                    }
                    node = null;
                    continue;
                }
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    sqlNodeStack.add(node.args.getQuick(i));
                }
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                node = node.lhs;
            } else {
                node = sqlNodeStack.poll();
            }
        }
        return position != Integer.MAX_VALUE ? position : clause.position;
    }

    /**
     * Finds the HorizonJoinContext from the synthetic offset model that precedes the HORIZON JOIN model.
     * The synthetic offset model is identified by having no table name and a non-null HorizonJoinContext alias.
     *
     * @param model            the parent model containing join models
     * @param horizonJoinIndex the index of the HORIZON JOIN model
     * @return the HorizonJoinContext or null if not found
     */
    private static HorizonJoinContext findHorizonOffsetContext(IQueryModel model, int horizonJoinIndex) {
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        // Look for the synthetic offset model before the HORIZON JOIN model
        for (int i = horizonJoinIndex - 1; i >= 0; i--) {
            IQueryModel jm = joinModels.getQuick(i);
            if (isHorizonOffsetModel(jm)) {
                return jm.getHorizonJoinContext();
            }
        }
        return null;
    }

    private static int findUnsupportedFullFatJoinColumn(RecordMetadata metadata, ListColumnFilter keyColumns) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (!RecordValueSinkFactory.isSupportedColumnType(metadata.getColumnType(i))) {
                boolean isKey = false;
                for (int k = 0, m = keyColumns.getColumnCount(); k < m; k++) {
                    if (keyColumns.getColumnIndexFactored(k) == i) {
                        isKey = true;
                        break;
                    }
                }
                if (!isKey) {
                    return i;
                }
            }
        }
        return -1;
    }

    private static int getLimitPosition(IQueryModel model) {
        final ExpressionNode limitLo = model.getLimitLo();
        return limitLo != null ? limitLo.position : model.getLimitHi().position;
    }

    private static int getOrderByDirectionOrDefault(IQueryModel model, int index) {
        final IntList direction = model.getOrderByDirectionAdvice();
        return index >= direction.size() ? IQueryModel.ORDER_DIRECTION_ASCENDING : direction.getQuick(index);
    }

    /**
     * Returns the key type in which two join key pairs that share a column compare: the wider of
     * their key types. Such pairs hold types of one family, SYMBOL, STRING and VARCHAR, or timestamps
     * of either unit, so the wider type holds the keys of both.
     */
    private static int getSharedKeyType(int keyTypeA, int keyTypeB) {
        if (keyTypeA == VARCHAR || keyTypeB == VARCHAR) {
            return VARCHAR;
        }
        if (keyTypeA == STRING || keyTypeB == STRING) {
            return STRING;
        }
        if (keyTypeA == TIMESTAMP_NANO || keyTypeB == TIMESTAMP_NANO) {
            return TIMESTAMP_NANO;
        }
        return keyTypeA;
    }

    private static boolean hasColumnAlias(ObjList<QueryColumn> columns, CharSequence alias) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (Chars.equalsIgnoreCaseNc(alias, columns.getQuick(i).getAlias())) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasColumnAst(ObjList<QueryColumn> columns, ExpressionNode ast) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).getAst() == ast) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasFillValues(IQueryModel fillModel) {
        final ObjList<ExpressionNode> fill = fillModel.getFillValues();
        return fill != null && fill.size() > 0 && (fill.size() > 1 || !isNoneKeyword(fill.getQuick(0).token));
    }

    // True when this model owns a SAMPLE BY fill that emits gap rows. FILL(NONE) emits none.
    // Like findFillBucketIndex, ownership means this model's columns carry the fill's bucket key,
    // so an outer GROUP BY over a SAMPLE BY ... FILL sub-query does not own the inner fill.
    private static boolean hasNonNoneFill(IQueryModel model) {
        IQueryModel curr = model;
        while (curr != null && curr.getFillStride() == null) {
            curr = curr.getNestedModel();
        }
        if (curr == null) {
            return false;
        }
        // SqlOptimiser.rewriteSampleBy records the bucket key and the fill values with the stride.
        assert curr.getFillBucketKey() != null && curr.getFillValues() != null;
        if (!hasColumnAst(model.getBottomUpColumns(), curr.getFillBucketKey())) {
            return false;
        }
        final ObjList<ExpressionNode> fillValues = curr.getFillValues();
        for (int i = 0, n = fillValues.size(); i < n; i++) {
            if (!isNoneKeyword(fillValues.getQuick(i).token)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns true when the base factory delivers rows in ascending designated-timestamp order, which the
     * TWAP and sparkline aggregates require: their single-batch step-function integration trusts each page
     * frame to already be sorted by the designated timestamp. A forward scan alone is not enough. A sort by
     * a non-timestamp column also reports SCAN_DIRECTION_FORWARD, yet it drops the designated timestamp from
     * its metadata (so getTimestampIndex() no longer matches the timestampIndex that an outer timestamp(col)
     * clause re-attaches by name). Requiring the metadata timestamp to equal timestampIndex rejects such
     * reordered bases, which would otherwise feed the aggregates rows out of timestamp order.
     */
    private static boolean isBaseTimestampAscending(RecordCursorFactory factory, int timestampIndex) {
        return factory.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_FORWARD
                && factory.getMetadata().getTimestampIndex() == timestampIndex;
    }

    private static boolean isStreamGroupByFillSupported(IQueryModel model, int keyCount, RecordMetadata metadata) {
        for (IQueryModel current = model; current != null; current = current.getNestedModel()) {
            if (current.getFillStride() == null || keyCount > 1 || !hasFillValues(current)) {
                continue;
            }
            final ObjList<ExpressionNode> fill = current.getFillValues();
            for (int i = 0, n = fill.size(); i < n; i++) {
                if (isPrevKeyword(fill.getQuick(i).token)) {
                    for (int col = 0, count = metadata.getColumnCount(); col < count; col++) {
                        if (!isFixedSizePrevSlotEligible(ColumnType.tagOf(metadata.getColumnType(col)))) {
                            return false;
                        }
                    }
                }
            }
        }
        return true;
    }

    // FunctionParser resolves a column literal through SqlUtil.getColumnIndexQuiet(), which ignores
    // letter case and accepts every table alias the base metadata knows. This check resolves the
    // literal the same way and reports whether it reads the designated timestamp column of the base,
    // rather than a projection column or another base column, such as a same-named column of a
    // joined table.
    private static boolean isBaseTimestampLiteral(ExpressionNode node, PriorityMetadata metadata, int baseTimestampIndex) {
        return baseTimestampIndex > -1
                && node.type == LITERAL
                && metadata.getBaseColumnIndex(SqlUtil.getColumnIndexQuiet(metadata, node.token)) == baseTimestampIndex;
    }

    /**
     * Checks that {@code ast} is {@code dateadd(unit, stride, ts)} where {@code unit} adds a fixed duration and
     * {@code ts} resolves to the designated timestamp of {@code baseMetadata}. The lookup is the one the function
     * parser uses, so a projection alias can't shadow the base column.
     */
    private static boolean isDateaddOverBaseTimestamp(ExpressionNode ast, RecordMetadata baseMetadata) {
        final int baseTimestampIndex = baseMetadata.getTimestampIndex();
        if (baseTimestampIndex < 0 || ast == null || ast.type != FUNCTION || ast.paramCount != 3 || !isDateaddKeyword(ast.token)) {
            return false;
        }
        // args are reversed: args[0] is the timestamp, args[2] is the unit
        final ExpressionNode timestampArg = ast.args.getQuick(0);
        return isFixedDurationDateaddUnit(ast.args.getQuick(2))
                && timestampArg.type == LITERAL
                && SqlUtil.getColumnIndexQuiet(baseMetadata, timestampArg.token) == baseTimestampIndex;
    }

    /**
     * Checks that {@code unitArg} is a quoted single-character constant that names a {@code dateadd()} unit
     * adding the same duration to every timestamp, so the result follows the order of the timestamp argument.
     * Months ({@code 'M'}) and years ({@code 'y'}) don't: they clamp the day of month and keep the time of day,
     * so January 29, 30 and 31 plus one month all land on the last day of February. The unit is case-sensitive,
     * {@code 'm'} is minutes.
     * <p>
     * The list holds every unit {@link TimestampDriver#getAddMethod(char)} accepts except those two. A unit
     * missing from it costs the projection its designated timestamp, never the row order.
     */
    private static boolean isFixedDurationDateaddUnit(ExpressionNode unitArg) {
        final CharSequence token = unitArg.token;
        if (unitArg.type != CONSTANT || token == null || token.length() != 3 || token.charAt(0) != '\'' || token.charAt(2) != '\'') {
            return false;
        }
        return switch (token.charAt(1)) {
            case 'n', 'u', 'U', 'T', 's', 'm', 'h', 'H', 'd', 'w' -> true;
            default -> false;
        };
    }

    // Fixed-size scalars and wide types that MapValue can put/get directly.
    // SYMBOL is cached as the int symbol id. UUID, INTERVAL, and variable-width
    // types fall back to the recordAt path -- MapValue lacks symmetric put APIs
    // for those.
    private static boolean isFixedSizePrevSlotEligible(int srcTag) {
        return switch (srcTag) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.CHAR, ColumnType.DATE, ColumnType.DECIMAL128,
                 ColumnType.DECIMAL16, ColumnType.DECIMAL256, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL8, ColumnType.DOUBLE, ColumnType.FLOAT, ColumnType.GEOBYTE, ColumnType.GEOINT,
                 ColumnType.GEOLONG, ColumnType.GEOSHORT, ColumnType.INT, ColumnType.IPv4, ColumnType.LONG,
                 ColumnType.LONG128, ColumnType.LONG256, ColumnType.SHORT, ColumnType.SYMBOL,
                 ColumnType.TIMESTAMP -> true;
            default -> false;
        };
    }

    private static boolean isGroupingFunctionNode(ExpressionNode node) {
        return node.type == FUNCTION
                && (Chars.equalsIgnoreCase(node.token, "grouping") || Chars.equalsIgnoreCase(node.token, "grouping_id"));
    }

    /**
     * Checks if the model is a synthetic horizon offset model.
     * This model is created by the parser for HORIZON JOIN and represents the virtual
     * table with offset/timestamp columns. It has no table name and has a non-empty HorizonJoinContext.
     */
    private static boolean isHorizonOffsetModel(IQueryModel model) {
        return model.getTableNameExpr() == null
                && model.getNestedModel() == null
                && model.getHorizonJoinContext().getAlias() != null;
    }

    // The left-hand side of a HORIZON JOIN is always join model 0, since SqlParser rejects
    // HORIZON JOIN combined with other join types. The optimiser has already rejected
    // ambiguous unqualified names, so an unqualified name present in any later join model,
    // the synthetic offset model included, belongs to the right-hand side.
    private static boolean isHorizonRightHandLiteral(IQueryModel model, CharSequence token) {
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        if (dot > -1) {
            return model.getModelAliasIndex(token, 0, dot) > 0;
        }
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            if (joinModels.getQuick(i).getAliasToColumnMap().contains(token)) {
                return true;
            }
        }
        return false;
    }

    // Whether a lax copy sits between the factory and the stream GROUP BY that a rewind of its cursor reruns; a stream
    // GROUP BY reads a table, so the copy is never under it. A LIMIT or FILL that rewinds the cursor then needs no copy of
    // its own: the copy under it already spares the rerun while memory allows, which is all a second lax copy could do.
    private static boolean isOverLaxCopy(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null && !f.recordCursorSupportsRandomAccess(); f = f.getBaseFactory()) {
            if (f instanceof MaterializedRecordCursorFactory) {
                return true;
            }
        }
        return false;
    }

    // Over a hash GROUP BY, only these factories pass random access through to a light join or sort.
    private static boolean isOverStreamGroupBy(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; !f.recordCursorSupportsRandomAccess();
             f = f instanceof AbstractSetRecordCursorFactory set ? set.getFactoryA() : f.getBaseFactory()) {
            if (f instanceof StreamGroupByRecordCursorFactory || f instanceof AsyncStreamGroupByRecordCursorFactory) {
                return true;
            }
            if (!(f instanceof SelectedRecordCursorFactory || f instanceof VirtualRecordCursorFactory
                    || f instanceof FilteredRecordCursorFactory || f instanceof LimitRecordCursorFactory
                    || f instanceof RuntimeConstGateRecordCursorFactory || f instanceof MaterializedRecordCursorFactory
                    || f instanceof ExceptRecordCursorFactory || f instanceof ExceptAllRecordCursorFactory
                    || f instanceof IntersectRecordCursorFactory || f instanceof IntersectAllRecordCursorFactory)) {
                return false;
            }
        }
        return false;
    }

    private static boolean isRandomAccessLostToStream(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null && !f.recordCursorSupportsRandomAccess(); f = f.getBaseFactory()) {
            if (f.isRewindRecomputing()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isSingleColumnFunction(ExpressionNode ast, CharSequence name) {
        return ast.type == FUNCTION && ast.paramCount == 1 && Chars.equalsIgnoreCase(ast.token, name) && ast.rhs.type == LITERAL;
    }

    private static boolean isSingleSymbolJoin(SymbolShortCircuit symbolShortCircuit, ListColumnFilter joinColumns) {
        return joinColumns.getColumnCount() == 1 &&
                symbolShortCircuit != NoopSymbolShortCircuit.INSTANCE &&
                !(symbolShortCircuit instanceof ChainedSymbolShortCircuit);
    }

    private static boolean isCopySupported(RecordMetadata metadata) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final int type = metadata.getColumnType(i);
            final boolean isSupported = RecordValueSinkFactory.isSupportedColumnType(type) || switch (ColumnType.tagOf(type)) {
                case STRING, VARCHAR, BINARY, ARRAY, INTERVAL, NULL -> true;
                default -> false;
            };
            if (!isSupported) {
                // RecordChain cannot retain pseudo-types such as nested RECORD values.
                return false;
            }
        }
        return true;
    }

    private static boolean isTimestampOrderRequested(
            IQueryModel model,
            RecordMetadata metadataA,
            int timestampIndex,
            int scanDirection
    ) {
        final ObjList<ExpressionNode> advice = model.getOrderByAdvice();
        return advice.size() == 1
                && metadataA.getColumnIndexQuiet(advice.getQuick(0).token) == timestampIndex
                && directionMatchesScan(getOrderByDirectionOrDefault(model, 0), scanDirection);
    }

    private static RecordMetadata removeTimestamp(RecordMetadata that) {
        if (that.getTimestampIndex() != -1) {
            if (that instanceof GenericRecordMetadata) {
                ((GenericRecordMetadata) that).setTimestampIndex(-1);
                return that;
            }
            return GenericRecordMetadata.copyOfSansTimestamp(that);
        }
        return that;
    }

    // the view a scan reads through, and whether the statement sets an OVERRIDABLE variable of it, see SqlParser
    private static @Nullable ViewRead viewRead(@Nullable ExpressionNode viewExpr) {
        if (viewExpr == null) {
            return null;
        }
        // SqlParser.compileViewQuery() stamps the name of every view it expands, and only it creates the name of a view
        // a model reads through, which SqlOptimiser.optimiseExpressionModels() hands to the sub-queries the view writes
        assert viewExpr.tableFunctionView != null;
        return new ViewRead(Chars.toString(viewExpr.token), viewExpr.position, null, viewExpr.tableFunctionView.isReadOverridden(), null);
    }

    /**
     * Reports the stream group-by key as the designated timestamp only where a hash group-by gains one
     * through a sort: for the SAMPLE BY bucket, which the rewrite orders by and the fill requires in
     * order, and for an ORDER BY that leads with the key, held by the model or advised by an enclosing
     * one. An ORDER BY that leads with the key descending turns the stream group-by into a backward
     * scan when the caller supports one and no fill reads the buckets. generateFill and generateOrderBy
     * then skip the sort. Any other GROUP BY reports no designated timestamp, so the schema that
     * INSERT ... SELECT and CREATE TABLE AS see does not depend on which group-by implementation the
     * aggregates select.
     *
     * @return true when the stream group-by scans backward
     */
    private static boolean setStreamGroupByTimestampIndex(
            IQueryModel model,
            GenericRecordMetadata metadata,
            ObjList<Function> functions,
            int keyIndex,
            boolean isBackwardScanSupported
    ) {
        final int timestampIndex = GroupByUtils.getStreamGroupByTimestampIndex(metadata, functions, keyIndex);
        if (timestampIndex < 0) {
            return false;
        }
        IQueryModel fillModel = model;
        while (fillModel != null && fillModel.getFillStride() == null) {
            fillModel = fillModel.getNestedModel();
        }
        final boolean isSampleByBucket = fillModel != null && findFillBucketIndex(model, metadata, fillModel) == timestampIndex;
        ObjList<ExpressionNode> orderBy = model.getOrderBy();
        IntList orderByDirection = model.getOrderByDirection();
        if (orderBy.size() == 0) {
            orderBy = model.getOrderByAdvice();
            orderByDirection = model.getOrderByDirectionAdvice();
        }
        final boolean isOrderedByKey = orderBy.size() > 0 && SqlUtil.getColumnIndexQuiet(metadata, orderBy.getQuick(0).token) == timestampIndex;
        final boolean isDescending = isOrderedByKey
                && orderByDirection.size() > 0
                && orderByDirection.getQuick(0) == IQueryModel.ORDER_DIRECTION_DESCENDING;
        final boolean isBackward = isDescending && isBackwardScanSupported && !(isSampleByBucket && hasFillValues(fillModel));
        if (isSampleByBucket || isBackward || (isOrderedByKey && !isDescending)) {
            metadata.setTimestampIndex(timestampIndex);
        }
        return isBackward;
    }

    // Names a master column of the constant-false WINDOW JOIN splice under a reordering projection.
    // The splice holds every master column next to the aggregates, and a projection alias may repeat
    // the name of a master column it does not stand for. Such a master column takes its own alias
    // when the projection lists it. Otherwise it takes a name that neither the projection nor the
    // master uses, since nothing reads an unprojected column by name.
    private static TableColumnMetadata spliceMasterColumnMetadata(
            RecordMetadata masterMetadata,
            int masterIndex,
            RecordMetadata projectionMetadata,
            IntList projectionColumnIndex
    ) {
        final TableColumnMetadata column = masterMetadata.getColumnMetadata(masterIndex);
        final String name = column.getColumnName();
        final int aliasIndex = projectionMetadata.getColumnIndexQuiet(name);
        if (aliasIndex < 0 || projectionColumnIndex.getQuick(aliasIndex) == masterIndex) {
            return column;
        }
        final int projectedIndex = projectionColumnIndex.indexOf(masterIndex, 0, projectionColumnIndex.size());
        if (projectedIndex > -1) {
            return projectionMetadata.getColumnMetadata(projectedIndex);
        }
        String freeName;
        int suffix = 1;
        do {
            freeName = name + '_' + suffix++;
        } while (projectionMetadata.getColumnIndexQuiet(freeName) > -1 || masterMetadata.getColumnIndexQuiet(freeName) > -1);
        return new TableColumnMetadata(freeName, column.getColumnType(), column.getIndexType(),
                column.getIndexValueBlockCapacity(), column.isSymbolTableStatic(), column.getMetadata());
    }

    private static long tolerance(IQueryModel slaveModel, int leftTimestamp, int rightTimestampType) throws SqlException {
        ExpressionNode tolerance = slaveModel.getAsOfJoinTolerance();
        long toleranceInterval = Numbers.LONG_NULL;
        if (tolerance != null) {
            int k = CommonUtils.findPositiveIntervalEndIndex(tolerance.token, tolerance.position, "tolerance");
            assert tolerance.token.length() > k;
            char unit = tolerance.token.charAt(k);
            TimestampDriver timestampDriver = getTimestampDriver(getHigherPrecisionTimestampType(leftTimestamp, rightTimestampType));
            long multiplier;
            switch (unit) {
                case 'n':
                    toleranceInterval = CommonUtils.parsePositiveInterval(tolerance.token, k, tolerance.position, "tolerance", Integer.MAX_VALUE, unit);
                    return timestampDriver.fromNanos(toleranceInterval);
                case 'U':
                    multiplier = timestampDriver.fromMicros(1);
                    break;
                case 'T':
                    multiplier = timestampDriver.fromMillis(1);
                    break;
                case 's':
                    multiplier = timestampDriver.fromSeconds(1);
                    break;
                case 'm':
                    multiplier = timestampDriver.fromMinutes(1);
                    break;
                case 'h':
                    multiplier = timestampDriver.fromHours(1);
                    break;
                case 'd':
                    multiplier = timestampDriver.fromDays(1);
                    break;
                case 'w':
                    multiplier = timestampDriver.fromWeeks(1);
                    break;
                default:
                    throw SqlException.$(tolerance.position, "unsupported TOLERANCE unit [unit=").put(unit).put(']');
            }
            int maxValue = (int) Math.min(Long.MAX_VALUE / multiplier, Integer.MAX_VALUE);
            toleranceInterval = CommonUtils.parsePositiveInterval(tolerance.token, k, tolerance.position, "tolerance", maxValue, unit);
            toleranceInterval *= multiplier;
        }
        return toleranceInterval;
    }

    /**
     * The error for a join's right-hand side that cannot provide time frames. A materialized view whose
     * EXPIRE ROWS policy is anything other than a cutoff on its designated timestamp reads through a row
     * filter, and a row-filtered read has no time frames. The caller wrote the view's name, not a
     * sub-query, so in that case the error names the view and points at its reference.
     * <p>
     * A join that steals a per-row filter off its right-hand side accepts a value WHEN policy, so the cause
     * it reports is a KEEP or window-function policy, which has no per-row filter to steal. Any other join,
     * and a filter-stealing join over a view without such a policy, reports the missing timestamp cutoff.
     */
    private static SqlException unsupportedTimeFrameSlave(
            IQueryModel slaveModel,
            String sideName,
            boolean isFilterStealingJoin,
            String genericMessage
    ) {
        final ExpressionNode expiryViewNameExpr = slaveModel.getExpiryViewNameExpr();
        if (expiryViewNameExpr != null) {
            final SqlException e = SqlException.position(expiryViewNameExpr.position)
                    .put(sideName)
                    .put(" cannot be materialized view '").put(expiryViewNameExpr.token)
                    .put("' because its EXPIRE ROWS policy ");
            return isFilterStealingJoin && slaveModel.isExpiryStructuralPolicy()
                    ? e.put("uses KEEP or a window function")
                    : e.put("is not a cutoff on the designated timestamp");
        }
        return SqlException.position(slaveModel.getJoinKeywordPosition()).put(genericMessage);
    }

    private static int validateAndGetSlaveTimestampIndex(RecordMetadata slaveMetadata, RecordCursorFactory slaveBase) {
        int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
        // LegacyRecordCursorFactory.supportsFilterStealing(slave) means slave is nothing but a filter.
        // if slave is just a filter, then it must have the same metadata as its base,
        // that includes the timestamp index.
        assert slaveBase.getMetadata().getTimestampIndex() == slaveTimestampIndex;
        return slaveTimestampIndex;
    }

    private static void validateHorizonJoinFilter(
            ArrayDeque<ExpressionNode> sqlNodeStack,
            IQueryModel model,
            int horizonJoinIndex,
            IQueryModel slaveModel
    ) throws SqlException {
        validateOuterJoinExpressions(slaveModel, "HORIZON");
        // HORIZON JOIN WHERE clause can only reference master table columns.
        // Predicates on slave columns end up as postJoinWhereClause on the slave model.
        final ExpressionNode postJoinWhere = slaveModel.getPostJoinWhereClause();
        if (postJoinWhere != null) {
            throw SqlException.position(findHorizonFilterColumnPosition(sqlNodeStack, model, postJoinWhere))
                    .put("WHERE clause of HORIZON JOIN can only reference left-hand side columns");
        }

        // Predicates on offset pseudo-table columns end up as whereClause or
        // postJoinWhereClause on the synthetic offset model.
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int j = 1; j < horizonJoinIndex; j++) {
            final IQueryModel jm = joinModels.getQuick(j);
            if (isHorizonOffsetModel(jm)) {
                final ExpressionNode where = jm.getWhereClause() != null ? jm.getWhereClause() : jm.getPostJoinWhereClause();
                if (where != null) {
                    throw SqlException.position(findHorizonFilterColumnPosition(sqlNodeStack, model, where))
                            .put("WHERE clause of HORIZON JOIN can only reference left-hand side columns");
                }
            }
        }
    }

    private static void validateOuterJoinExpressions(IQueryModel model, CharSequence joinType) throws SqlException {
        if (model.getOuterJoinExpressionClause() != null) {
            throw SqlException.$(model.getOuterJoinExpressionClause().position, "unsupported ").put(joinType).put(" join expression ")
                    .put("[expr='").put(model.getOuterJoinExpressionClause()).put("']");
        }
    }

    private static RecordMetadata widenSetMetadata(RecordMetadata typesA, RecordMetadata typesB) throws SqlException {
        int columnCount = typesA.getColumnCount();
        assert columnCount == typesB.getColumnCount();

        GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0; i < columnCount; i++) {
            int typeA = typesA.getColumnType(i);
            int typeB = typesB.getColumnType(i);
            int targetType = getUnionCastType(typeA, typeB);
            metadata.add(new TableColumnMetadata(typesA.getColumnName(i), targetType));
        }
        return metadata;
    }

    /**
     * Returns the group-by model's columns plus a hidden GROUPING_ID() over every key that some
     * grouping set rolls up. FILL keys its gap rows by the output columns, and a rolled-up key reads
     * as NULL, or as false and 0 for BOOLEAN, BYTE, SHORT and CHAR, so rows of two grouping sets can
     * show equal keys. SqlOptimiser rejects duplicate grouping sets under FILL, so the bitmask is
     * distinct for every set and makes the fill key unique. generateGroupingSetsFill drops the column.
     * Returns the model's own column list, unchanged, when no set rolls up a key.
     */
    private ObjList<QueryColumn> addGroupingSetFillKey(IQueryModel model) throws SqlException {
        final ObjList<ExpressionNode> groupBy = model.getGroupBy();
        final ObjList<IntList> groupingSets = model.getGroupingSets();
        final IntList rolledUpKeys = new IntList();
        for (int k = 0, n = groupBy.size(); k < n; k++) {
            for (int s = 0, sn = groupingSets.size(); s < sn; s++) {
                if (!groupingSets.getQuick(s).contains(k)) {
                    rolledUpKeys.add(k);
                    break;
                }
            }
        }
        final int argCount = rolledUpKeys.size();
        if (argCount == 0) {
            // A single grouping set, such as GROUPING SETS (()), rolls up no key and needs no
            // discriminator.
            return model.getColumns();
        }
        if (argCount > 31) {
            throw SqlException.$(groupBy.getQuick(rolledUpKeys.getQuick(31)).position,
                    "SAMPLE BY FILL with grouping sets supports at most 31 rolled-up keys");
        }
        // The arguments are the key columns as the group-by model reads them, which over a join
        // differ from the table-qualified GROUP BY nodes.
        final ExpressionNode first = GroupByUtils.findGroupingKeyColumnAst(model, rolledUpKeys.getQuick(0));
        final ExpressionNode groupingId = expressionNodePool.next().of(FUNCTION, "grouping_id", 0, first.position);
        groupingId.paramCount = argCount;
        if (argCount == 1) {
            groupingId.rhs = first;
        } else if (argCount == 2) {
            groupingId.lhs = first;
            groupingId.rhs = GroupByUtils.findGroupingKeyColumnAst(model, rolledUpKeys.getQuick(1));
        } else {
            // ExpressionNode stores three or more arguments in reverse order.
            for (int a = argCount - 1; a >= 0; a--) {
                groupingId.args.add(GroupByUtils.findGroupingKeyColumnAst(model, rolledUpKeys.getQuick(a)));
            }
        }

        final ObjList<QueryColumn> columns = model.getColumns();
        // generateFill resolves the bottom-up columns by alias, including the ones an outer
        // query pruned, so the hidden alias must differ from those too.
        final ObjList<QueryColumn> bottomUpColumns = model.getBottomUpColumns();
        String alias = "grouping_set_fill_key";
        for (int suffix = 1; hasColumnAlias(columns, alias) || hasColumnAlias(bottomUpColumns, alias); suffix++) {
            alias = "grouping_set_fill_key" + suffix;
        }
        final QueryColumn column = queryColumnPool.next().of(alias, groupingId);
        // The arguments are the keys themselves, so GROUPING_ID() needs no key lookup.
        final IntList keyPositions = column.getGroupingArgKeyPositions();
        keyPositions.clear();
        keyPositions.addAll(rolledUpKeys);

        final ObjList<QueryColumn> result = new ObjList<>(columns.size() + 1);
        result.addAll(columns);
        result.add(column);
        return result;
    }

    private VectorAggregateFunctionConstructor assembleFunctionReference(RecordMetadata metadata, ExpressionNode ast) {
        // Vector aggregation runs over base-table page frames, so every ast.rhs.token below names a
        // physical column (unquoted). getColumnIndex's protected-alias strip-retry is defensive
        // uniformity here, not reachable with a protected token, and is not exercised by a test.
        int columnIndex;
        if (ast.type == FUNCTION && ast.paramCount == 1 && isSumKeyword(ast.token) && ast.rhs.type == LITERAL) {
            columnIndex = SqlUtil.getColumnIndex(metadata, ast.rhs.token);
            tempVecConstructorArgIndexes.add(columnIndex);
            return sumConstructors.get(metadata.getColumnType(columnIndex));
        } else if (ast.type == FUNCTION && isCountKeyword(ast.token)
                && (ast.paramCount == 0 || (ast.paramCount == 1 && ast.rhs.type == CONSTANT && !isNullKeyword(ast.rhs.token)))) {
            // count() is a no-arg function, count(1) is the same as count(*)
            tempVecConstructorArgIndexes.add(-1);
            return COUNT_CONSTRUCTOR;
        } else if (isSingleColumnFunction(ast, "count")) {
            columnIndex = SqlUtil.getColumnIndex(metadata, ast.rhs.token);
            tempVecConstructorArgIndexes.add(columnIndex);
            return countConstructors.get(metadata.getColumnType(columnIndex));
        } else if (isSingleColumnFunction(ast, "ksum")) {
            columnIndex = SqlUtil.getColumnIndex(metadata, ast.rhs.token);
            tempVecConstructorArgIndexes.add(columnIndex);
            return ksumConstructors.get(metadata.getColumnType(columnIndex));
        } else if (isSingleColumnFunction(ast, "nsum")) {
            columnIndex = SqlUtil.getColumnIndex(metadata, ast.rhs.token);
            tempVecConstructorArgIndexes.add(columnIndex);
            return nsumConstructors.get(metadata.getColumnType(columnIndex));
        } else if (isSingleColumnFunction(ast, "avg")) {
            columnIndex = SqlUtil.getColumnIndex(metadata, ast.rhs.token);
            tempVecConstructorArgIndexes.add(columnIndex);
            return avgConstructors.get(metadata.getColumnType(columnIndex));
        } else if (isSingleColumnFunction(ast, "min")) {
            columnIndex = SqlUtil.getColumnIndex(metadata, ast.rhs.token);
            tempVecConstructorArgIndexes.add(columnIndex);
            return minConstructors.get(metadata.getColumnType(columnIndex));
        } else if (isSingleColumnFunction(ast, "max")) {
            columnIndex = SqlUtil.getColumnIndex(metadata, ast.rhs.token);
            tempVecConstructorArgIndexes.add(columnIndex);
            return maxConstructors.get(metadata.getColumnType(columnIndex));
        }
        return null;
    }

    private boolean assembleKeysAndFunctionReferences(
            ObjList<QueryColumn> columns,
            RecordMetadata metadata,
            int hourFunctionIndex
    ) throws SqlException {
        tempVaf.clear();
        tempMetadata.clear();
        tempSymbolSkewIndexes.clear();
        tempVecConstructors.clear();
        tempVecConstructorArgIndexes.clear();
        tempAggIndex.clear();

        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn qc = columns.getQuick(i);
            final ExpressionNode ast = qc.getAst();
            if (ast.type == LITERAL) {
                // when "hour" index is not set (-1) we assume we should be looking for
                // intrinsic cases, such as "columnRef, sum(col)"
                if (hourFunctionIndex == -1) {
                    final int columnIndex = SqlUtil.getColumnIndexQuiet(metadata, ast.token);
                    if (columnIndex < 0) {
                        throw SqlException.invalidColumn(ast.position, ast.token);
                    }
                    final int type = metadata.getColumnType(columnIndex);
                    if (isInt(type)) {
                        tempKeyIndexesInBase.add(columnIndex);
                        tempKeyIndex.add(i);
                        arrayColumnTypes.add(INT);
                        tempKeyKinds.add(GKK_VANILLA_INT);
                    } else if (isSymbol(type)) {
                        tempKeyIndexesInBase.add(columnIndex);
                        tempKeyIndex.add(i);
                        tempSymbolSkewIndexes.extendAndSet(i, columnIndex);
                        arrayColumnTypes.add(SYMBOL);
                        tempKeyKinds.add(GKK_VANILLA_INT);
                    } else {
                        return false;
                    }
                }
            } else if (i != hourFunctionIndex) { // we exclude "hour" call from aggregate lookups
                final VectorAggregateFunctionConstructor constructor = assembleFunctionReference(metadata, ast);
                if (constructor != null) {
                    tempVecConstructors.add(constructor);
                    tempAggIndex.add(i);
                } else {
                    return false;
                }
            }
        }
        return true;
    }

    private void backupWhereClause(ExpressionNode node) {
        processNodeQueryModels(node, backupWhereClauseRef);
    }

    // Builds AsyncTopKRecordCursorFactory on pageFrameLeaf. When filterFactory
    // supports filter stealing, its filter state (compiled filter, bind vars,
    // filter expr, filter function) is transferred into the new top-K factory
    // and LegacyRecordCursorFactory.halfClose(filterFactory) releases the rest; when it does not, the
    // top-K factory runs with null filter state. Callers translate ORDER BY
    // keys into base coordinates before calling, since the translation varies
    // per projection wrapper shape (identity for the direct case, cross-index
    // lookup for SelectedRecord, passthrough resolution for VirtualRecord).
    private RecordCursorFactory buildAsyncTopKOverStolenFilter(
            SqlExecutionContext executionContext,
            RecordCursorFactory filterFactory,
            RecordCursorFactory pageFrameLeaf,
            RecordMetadata baseMetadata,
            ListColumnFilter baseOrderByFilter,
            int baseFirstOrderByIdx,
            long lo
    ) throws SqlException {
        final int baseTimestampIndex = baseMetadata.getTimestampIndex();
        final int baseOrderedByTimestampIndex = isTimestamp(baseMetadata.getColumnType(baseFirstOrderByIdx))
                ? baseFirstOrderByIdx : -1;
        final GenericRecordMetadata baseOrderedMetadata;
        if (baseFirstOrderByIdx == baseTimestampIndex) {
            baseOrderedMetadata = GenericRecordMetadata.copyOf(baseMetadata);
        } else {
            baseOrderedMetadata = GenericRecordMetadata.copyOfSansTimestamp(baseMetadata);
            baseOrderedMetadata.setTimestampIndex(baseOrderedByTimestampIndex);
        }

        CompiledFilter stolenCompiledFilter = null;
        MemoryCARW stolenBindVarMemory = null;
        ObjList<Function> stolenBindVarFunctions = null;
        Function stolenFilter = null;
        ExpressionNode stolenFilterExpr = null;
        IntHashSet stolenFilterUsedColumnIndexes = null;
        // Mirror of the caller's pageFrameLeaf selection: when filterFactory itself provides
        // page frames (the runtime-const gate), it IS the leaf and its filter must stay put -
        // stealing here would apply the filter per row on top of the leaf that already gates.
        if (!filterFactory.supportsPageFrameCursor() && LegacyRecordCursorFactory.supportsFilterStealing(filterFactory)) {
            stolenCompiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
            stolenBindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
            stolenBindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
            stolenFilter = filterFactory.getFilter();
            stolenFilterExpr = LegacyRecordCursorFactory.getStealFilterExpr(filterFactory);
            stolenFilterUsedColumnIndexes = new IntHashSet();
            collectColumnIndexes(sqlNodeStack, baseMetadata, stolenFilterExpr, stolenFilterUsedColumnIndexes);
            LegacyRecordCursorFactory.halfClose(filterFactory);
        }

        // Until the top-K factory adopts them, generateOrderBy's outer catch calls
        // recordCursorFactory.close(), which cascades through the projection wrapper's _close()
        // into the still-referenced filterFactory's _close() and frees the stolen filter handles.
        final ObjList<Function> perWorkerFilters = compileWorkerFiltersConditionally(
                executionContext,
                stolenFilter,
                executionContext.getSharedQueryWorkerCount(),
                stolenFilterExpr,
                pageFrameLeaf.getMetadata()
        );

        // The top-K factory frees the stolen handles on its own failure, so filterFactory gives them up first.
        if (stolenFilter != null) {
            LegacyRecordCursorFactory.releaseStolenFilter(filterFactory);
        }
        return new AsyncTopKRecordCursorFactory(
                executionContext.getCairoEngine(),
                configuration,
                executionContext.getMessageBus(),
                baseOrderedMetadata,
                pageFrameLeaf,
                LegacyRuntimeArguments.filterResources(stolenCompiledFilter, stolenBindVarMemory, stolenBindVarFunctions, stolenFilter, stolenFilterUsedColumnIndexes, perWorkerFilters),
                recordComparatorCompiler,
                baseOrderByFilter,
                baseMetadata,
                lo,
                executionContext.getSharedQueryWorkerCount()
        );
    }

    private GenericRecordMetadata buildQueryMetadata(
            @Transient IQueryModel model,
            @Transient SqlExecutionContext executionContext,
            @Transient RecordMetadata metadata,
            int readerTimestampIndex,
            boolean requiresTimestamp,
            @Nullable IntList columnIndexes,
            @Nullable IntList columnSizeShifts
    ) throws SqlException {
        final ObjList<QueryColumn> topDownColumns = model.getTopDownColumns();
        final int topDownColumnCount = topDownColumns.size();
        final GenericRecordMetadata queryMeta = new GenericRecordMetadata();

        try {
            if (requiresTimestamp) {
                executionContext.pushTimestampRequiredFlag(true);
            }

            boolean contextTimestampRequired = executionContext.isTimestampRequired();
            // some "sample by" queries don't select any cols but needs timestamp col selected
            // for example "select count() from x sample by 1h" implicitly needs timestamp column selected
            if (topDownColumnCount > 0 || contextTimestampRequired || model.isUpdate()) {
                for (int i = 0; i < topDownColumnCount; i++) {
                    QueryColumn column = topDownColumns.getQuick(i);
                    int columnIndex = SqlUtil.getColumnIndexQuiet(metadata, column.getName());
                    if (columnIndex == -1) {
                        throw SqlException.invalidColumn(column.getAst().position, column.getName());
                    }
                    int type = metadata.getColumnType(columnIndex);

                    if (columnIndexes != null) {
                        columnIndexes.add(columnIndex);
                    }
                    if (columnSizeShifts != null) {
                        int typeSize = ColumnType.sizeOf(type);
                        columnSizeShifts.add(Numbers.msb(typeSize));
                    }

                    TableColumnMetadata columnMetadata = new TableColumnMetadata(
                            metadata.getColumnName(columnIndex),
                            type,
                            metadata.getColumnIndexType(columnIndex),
                            metadata.getIndexValueBlockCapacity(columnIndex),
                            metadata.isSymbolTableStatic(columnIndex),
                            metadata.getMetadata(columnIndex),
                            -1,
                            false,
                            0,
                            metadata.getColumnMetadata(columnIndex).isSymbolCacheFlag(),
                            metadata.getColumnMetadata(columnIndex).getSymbolCapacity()
                    );
                    columnMetadata.setParquetEncodingConfig(
                            metadata.getColumnMetadata(columnIndex).getParquetEncodingConfig()
                    );
                    queryMeta.add(columnMetadata);

                    if (columnIndex == readerTimestampIndex) {
                        queryMeta.setTimestampIndex(queryMeta.getColumnCount() - 1);
                    }
                }

                // select timestamp when it is required but not already selected
                if (readerTimestampIndex != -1 && queryMeta.getTimestampIndex() == -1 && contextTimestampRequired) {
                    int timestampType = metadata.getColumnType(readerTimestampIndex);
                    TableColumnMetadata timestampColumnMetadata = new TableColumnMetadata(
                            metadata.getColumnName(readerTimestampIndex),
                            timestampType,
                            metadata.getMetadata(readerTimestampIndex)
                    );
                    timestampColumnMetadata.setParquetEncodingConfig(
                            metadata.getColumnMetadata(readerTimestampIndex).getParquetEncodingConfig()
                    );
                    queryMeta.add(timestampColumnMetadata);
                    queryMeta.setTimestampIndex(queryMeta.getColumnCount() - 1);

                    if (columnIndexes != null) {
                        columnIndexes.add(readerTimestampIndex);
                    }

                    if (columnSizeShifts != null) {
                        columnSizeShifts.add(Numbers.msb(ColumnType.sizeOf(timestampType)));
                    }
                }
            }
        } finally {
            if (requiresTimestamp) {
                executionContext.popTimestampRequiredFlag();
            }
        }

        return queryMeta;
    }

    // Checks if lo, hi is set and lo >= 0 while hi < 0 (meaning - return whole result set except some rows at start and some at the end)
    // because such case can't really be optimized by topN/bottomN
    private boolean canSortAndLimitBeOptimized(IQueryModel model, SqlExecutionContext context, Function loFunc, Function hiFunc) {
        if (model.getLimitLo() == null && model.getLimitHi() == null) {
            return false;
        }

        if (loFunc != null && loFunc.isConstant() && hiFunc != null && hiFunc.isConstant()) {
            try {
                loFunc.init(null, context);
                hiFunc.init(null, context);
                return !(loFunc.getLong(null) >= 0 && hiFunc.getLong(null) < 0);
            } catch (SqlException ex) {
                LOG.error().$("Failed to initialize lo or hi functions [").$("error=").$safe(ex.getMessage()).I$();
            }
        }
        return true;
    }

    /**
     * Checks if all selected columns in the query can be served from the covering
     * index sidecar files. Returns a mapping array (query column → include index)
     * if fully covered, or null if any column requires column file access.
     */

    private boolean checkIfSetCastIsRequired(RecordMetadata metadataA, RecordMetadata metadataB, boolean symbolDisallowed) {
        int columnCount = metadataA.getColumnCount();
        assert columnCount == metadataB.getColumnCount();

        for (int i = 0; i < columnCount; i++) {
            int typeA = metadataA.getColumnType(i);
            int typeB = metadataB.getColumnType(i);
            if (typeA != typeB || (typeA == SYMBOL && symbolDisallowed)) {
                return true;
            }
        }
        return false;
    }

    private boolean checkIfSetCastIsRequired(
            RecordMetadata metadataA,
            RecordMetadata metadataB,
            boolean symbolDisallowed,
            IntList symbolUnionColumns,
            boolean isSeedRequired,
            @Nullable IntList pendingSymbolColumnsB
    ) {
        int columnCount = metadataA.getColumnCount();
        assert columnCount == metadataB.getColumnCount();
        assert !isSeedRequired || symbolUnionColumns.size() == 0;

        boolean castIsRequired = false;
        int candidateIndex = 0;
        final int candidateCount = symbolUnionColumns.size();
        int nextCandidate = !isSeedRequired && candidateCount > 0 ? symbolUnionColumns.getQuick(0) : -1;
        int retainedCandidateCount = 0;
        int pendingIndexB = 0;
        final int pendingCountB = pendingSymbolColumnsB != null ? pendingSymbolColumnsB.size() : 0;
        int nextPendingB = pendingCountB > 0 ? pendingSymbolColumnsB.getQuick(0) : -1;
        // This compatibility pass already has to read every column in a UNION segment. Seed the
        // sorted SYMBOL candidate list here, then compact it in place on later legs so tracking
        // adds no second metadata traversal and no work proportional to eliminated candidates.
        for (int i = 0; i < columnCount; i++) {
            int typeA = metadataA.getColumnType(i);
            int typeB = metadataB.getColumnType(i);
            if (typeA != typeB || (typeA == SYMBOL && symbolDisallowed)) {
                castIsRequired = true;
            }
            // Operand B can be a UNION ALL segment that an outer merge still holds pending: it reads
            // STRING now, but pendingSymbolColumnsB lists the columns every branch behind it holds as
            // SYMBOL, so those columns remain SYMBOL candidates for this segment too. Both lists are
            // sorted, so one cursor walks B's list alongside the column scan.
            boolean isSymbolB = isSymbol(typeB);
            if (i == nextPendingB) {
                isSymbolB = true;
                nextPendingB = ++pendingIndexB < pendingCountB ? pendingSymbolColumnsB.getQuick(pendingIndexB) : -1;
            }
            if (isSeedRequired) {
                if (isSymbol(typeA) && isSymbolB) {
                    symbolUnionColumns.add(i);
                }
            } else if (i == nextCandidate) {
                if (isSymbolB) {
                    symbolUnionColumns.setQuick(retainedCandidateCount++, i);
                }
                nextCandidate = ++candidateIndex < candidateCount
                        ? symbolUnionColumns.getQuick(candidateIndex)
                        : -1;
            }
        }
        if (!isSeedRequired) {
            symbolUnionColumns.setPos(retainedCandidateCount);
        }
        return castIsRequired;
    }

    private void clearJitScratch(Throwable failure) {
        final boolean hasPrimaryFailure = failure != null;
        failure = Misc.clearBestEffort(failure, jitIRSerializer);
        try {
            jitIRMem.truncate();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (!hasPrimaryFailure) {
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    @Nullable
    private Function compileFilter(
            IntrinsicModel intrinsicModel,
            RecordMetadata readerMeta,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (intrinsicModel.filter != null) {
            return compileBooleanFilter(intrinsicModel.filter, readerMeta, executionContext);
        }
        return null;
    }

    /**
     * Wraps {@code filter} into a {@link LatestByCompiledFilter} when the JIT can serialize it.
     * Accepted generic JIT limitation: f32 comparisons use {@code FLOAT_EPSILON}, slightly wider
     * than the Java filter's {@link Numbers#DOUBLE_TOLERANCE}. All compiled-filter query paths
     * share this discrepancy; it is not specific to LATEST ON. The maintainer accepts boundary-row
     * differences between JIT and Java evaluation rather than disabling FLOAT JIT. See the scoped
     * review exception in griffin/CLAUDE.md and CompiledFilterRegressionTest's
     * {@code testNumericColumnVsFloatToleranceBoundConstant}, {@code testFloatRuntimePairTolerance}
     * and {@code testLatestOnFloatRuntimePairTolerance}.
     */
    private Function compileLatestByFilter(
            Function filter,
            ExpressionNode expression,
            RecordMetadata metadata,
            TableReader reader,
            IntList columnIndexes,
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (!configuration.isSqlLatestByJitEnabled() || executionContext.getJitMode() == SqlJitMode.JIT_MODE_DISABLED
                || !JitUtil.isJitSupported() || filter.isConstant() || filter.isRuntimeConstant()
                || !filter.isStableWithinExecution() || (model.isUpdate() && !executionContext.isWalApplication())) {
            return filter;
        }
        CompiledFilter compiled = null;
        ObjList<Function> bindVariables = new ObjList<>();
        try {
            Throwable failure = null;
            try {
                final SymbolTableSource symbolTableSource = new SymbolTableSource() {
                    @Override
                    public SymbolTable getSymbolTable(int columnIndex) {
                        return reader.getSymbolTable(columnIndexes.getQuick(columnIndex));
                    }

                    @Override
                    public SymbolTable newSymbolTable(int columnIndex) {
                        return reader.newSymbolTable(columnIndexes.getQuick(columnIndex));
                    }
                };
                jitIRSerializer.of(jitIRMem, executionContext, metadata, symbolTableSource, bindVariables);
                final int options = jitIRSerializer.serialize(expression,
                        executionContext.getJitMode() == SqlJitMode.JIT_MODE_FORCE_SCALAR, enableJitDebug, enableJitNullChecks);
                compiled = new CompiledFilter();
                compiled.compile(jitIRMem, options);
            } catch (Throwable th) {
                failure = th;
                throw th;
            } finally {
                clearJitScratch(failure);
            }
            final IntHashSet usedColumns = new IntHashSet();
            collectColumnIndexes(sqlNodeStack, metadata, expression, usedColumns);
            final IntList filterColumnIndexes = new IntList(usedColumns.size());
            for (int i = 0, n = usedColumns.size(); i < n; i++) {
                filterColumnIndexes.add(usedColumns.get(i));
            }
            return new LatestByCompiledFilter(configuration, filter, compiled, bindVariables, filterColumnIndexes);
        } catch (SqlException | LimitOverflowException e) {
            Throwable failure = Misc.freeBestEffort(null, compiled);
            failure = Misc.freeObjListBestEffort(failure, bindVariables);
            CairoException.rethrowCleanupFailure(failure);
            LOG.debug().$("JIT cannot be applied to LATEST ON [ex=").$safe(e.getFlyweightMessage()).I$();
            return filter;
        } catch (Throwable th) {
            Misc.free(compiled, th);
            Misc.freeObjList(bindVariables, th);
            throw th;
        }
    }

    @Nullable WorkerFunctionLists compilePerWorkerInnerProjectionFunctions(
            SqlExecutionContext executionContext,
            ObjList<QueryColumn> queryColumns,
            ObjList<Function> innerProjectionFunctions,
            int workerCount,
            RecordMetadata metadata,
            IntList projectionFunctionFlags
    ) throws SqlException {
        assert innerProjectionFunctions.size() == queryColumns.size();

        // First pass: detect whether any retained GROUP_BY/VIRTUAL slot forces per-worker
        // clones. Column keys are read natively by the per-worker RecordSink, so skip them
        // here. The common all-thread-safe path stays allocation-free: workers share the
        // owner functions and no index list is built.
        boolean isThreadSafe = true;
        for (int i = 0, n = innerProjectionFunctions.size(); i < n; i++) {
            if (projectionFunctionFlags.getQuick(i) != GroupByUtils.PROJECTION_FUNCTION_FLAG_COLUMN
                    && !innerProjectionFunctions.getQuick(i).isThreadSafe()) {
                isThreadSafe = false;
                break;
            }
        }
        if (isThreadSafe) {
            // No per-worker copies needed: workers share the owner functions.
            return null;
        }

        // Second pass, taken only with a thread-unsafe retained function present: collect
        // the retained slot indexes for the per-worker compile below.
        int groupByFunctionCount = 0;
        int keyFunctionCount = 0;
        final IntList retainedIndexes = new IntList();
        for (int i = 0, n = innerProjectionFunctions.size(); i < n; i++) {
            final int flag = projectionFunctionFlags.getQuick(i);
            if (flag == GroupByUtils.PROJECTION_FUNCTION_FLAG_COLUMN) {
                continue;
            }
            retainedIndexes.add(i);
            if (flag == GroupByUtils.PROJECTION_FUNCTION_FLAG_GROUP_BY) {
                groupByFunctionCount++;
            } else {
                keyFunctionCount++;
            }
        }

        // Compile straight into the compact per-worker views, keeping each one index-aligned
        // with its compact owner list (the group-by functions and the extracted key functions):
        // thread-safe owners are borrowed, the rest are cloned per worker. An output view exists
        // only when its flag occurs; with no shared workers both views stay empty.
        final ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions = groupByFunctionCount > 0 ? new ObjList<>(workerCount) : null;
        final ObjList<ObjList<Function>> perWorkerKeyFunctions = keyFunctionCount > 0 ? new ObjList<>(workerCount) : null;
        workerCopyDepth++;
        try {
            for (int i = 0; i < workerCount; i++) {
                PerWorkerFunctionList<GroupByFunction> workerGroupByFunctions = null;
                if (perWorkerGroupByFunctions != null) {
                    workerGroupByFunctions = new PerWorkerFunctionList<>(groupByFunctionCount);
                    perWorkerGroupByFunctions.add(workerGroupByFunctions);
                }
                PerWorkerFunctionList<Function> workerKeyFunctions = null;
                if (perWorkerKeyFunctions != null) {
                    workerKeyFunctions = new PerWorkerFunctionList<>(keyFunctionCount);
                    perWorkerKeyFunctions.add(workerKeyFunctions);
                }
                for (int j = 0, n = retainedIndexes.size(); j < n; j++) {
                    final int columnIndex = retainedIndexes.getQuick(j);
                    final Function ownerFunction = innerProjectionFunctions.getQuick(columnIndex);
                    final boolean isOwned = !ownerFunction.isThreadSafe();
                    final Function function = isOwned
                            ? functionParser.parseFunction(queryColumns.getQuick(columnIndex).getAst(), metadata, executionContext)
                            : ownerFunction;
                    if (function instanceof GroupingFunction groupingFunction && isOwned) {
                        IntList keyPositions = queryColumns.getQuick(columnIndex).getGroupingArgKeyPositions();
                        for (int a = 0, an = keyPositions.size(); a < an; a++) {
                            groupingFunction.setArgKeyPosition(a, keyPositions.getQuick(a));
                        }
                    }
                    if (projectionFunctionFlags.getQuick(columnIndex) == GroupByUtils.PROJECTION_FUNCTION_FLAG_GROUP_BY) {
                        final GroupByFunction groupByFunction = (GroupByFunction) function;
                        if (isOwned) {
                            // Keep worker aggregate value indexes aligned with the owner functions.
                            groupByFunction.initValueIndex(((GroupByFunction) ownerFunction).getValueIndex());
                        }
                        workerGroupByFunctions.add(groupByFunction, isOwned);
                    } else {
                        workerKeyFunctions.add(function, isOwned);
                    }
                }
            }
        } catch (Throwable th) {
            // A clone failed to compile mid-loop. Free every owned clone, including functions
            // in the partially populated current lists, without closing shared owner references.
            // Null each list slot before its close attempt and preserve the compile failure while
            // suppressing cleanup failures, so one throwing close cannot stop later worker cleanup.
            if (perWorkerGroupByFunctions != null) {
                for (int i = 0, n = perWorkerGroupByFunctions.size(); i < n; i++) {
                    final ObjList<GroupByFunction> workerFunctions = perWorkerGroupByFunctions.getQuick(i);
                    perWorkerGroupByFunctions.setQuick(i, null);
                    PerWorkerFunctionList.close(workerFunctions, th);
                }
            }
            if (perWorkerKeyFunctions != null) {
                for (int i = 0, n = perWorkerKeyFunctions.size(); i < n; i++) {
                    final ObjList<Function> workerFunctions = perWorkerKeyFunctions.getQuick(i);
                    perWorkerKeyFunctions.setQuick(i, null);
                    PerWorkerFunctionList.close(workerFunctions, th);
                }
            }
            throw th;
        } finally {
            workerCopyDepth--;
        }
        return new WorkerFunctionLists(perWorkerGroupByFunctions, perWorkerKeyFunctions);
    }

    private @Nullable ObjList<Function> compilePreparedSymbolPatternWorkerFilters(
            SqlExecutionContext executionContext,
            AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter filter,
            int sharedQueryWorkerCount,
            RecordMetadata metadata
    ) throws SqlException {
        if (filter.isThreadSafe() || sharedQueryWorkerCount == 0) {
            return null;
        }

        final ExpressionNode providerExpression = filter.getProviderExpression();
        final ExpressionNode residualExpression = filter.getResidualExpression();
        assert providerExpression != null;
        final ObjList<Function> workerFilters = new ObjList<>();
        Function workerProvider = null;
        Function workerResidual = null;
        try {
            for (int i = 0; i < sharedQueryWorkerCount; i++) {
                restoreWhereClause(providerExpression);
                workerProvider = functionParser.parseFunction(providerExpression, metadata, executionContext);
                assert workerProvider instanceof SymbolKeySetProvider;
                if (residualExpression != null) {
                    restoreWhereClause(residualExpression);
                    workerResidual = compileBooleanFilter(residualExpression, metadata, executionContext);
                }
                workerFilters.extendAndSet(
                        i,
                        new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(
                                workerProvider,
                                workerResidual,
                                filter.isNegated(),
                                filter.getSymbolColumnIndex(),
                                providerExpression,
                                residualExpression
                        )
                );
                workerProvider = null;
                workerResidual = null;
            }
        } catch (Throwable th) {
            Misc.free(workerProvider, th);
            Misc.free(workerResidual, th);
            Misc.freeObjList(workerFilters, th);
            throw th;
        }
        return workerFilters;
    }

    /**
     * Re-compiles the filter expression once per worker, for a filter that is not thread safe.
     * <p>
     * {@code metadata} must describe the same columns the caller compiled its own copy of
     * {@code filter} against, so every clone resolves a column reference the same way and the rows
     * a query returns cannot depend on which worker reduced a given page frame.
     */
    @Nullable ObjList<Function> compileWorkerFiltersConditionally(
            SqlExecutionContext executionContext,
            @Nullable Function filter,
            int sharedQueryWorkerCount,
            @Nullable ExpressionNode filterExpr,
            RecordMetadata metadata
    ) throws SqlException {
        if (filter instanceof AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter preparedFilter) {
            return compilePreparedSymbolPatternWorkerFilters(
                    executionContext,
                    preparedFilter,
                    sharedQueryWorkerCount,
                    metadata
            );
        }
        if (filter != null && !filter.isThreadSafe() && sharedQueryWorkerCount > 0) {
            assert filterExpr != null;
            ObjList<Function> workerFilters = new ObjList<>();
            workerCopyDepth++;
            try {
                for (int i = 0; i < sharedQueryWorkerCount; i++) {
                    restoreWhereClause(filterExpr); // restore original filters in node query models
                    Function workerFilter = compileBooleanFilter(filterExpr, metadata, executionContext);
                    workerFilters.extendAndSet(i, workerFilter);
                    assert filter.getClass() == workerFilter.getClass();
                }
            } catch (Throwable th) {
                Misc.freeObjList(workerFilters);
                throw th;
            } finally {
                workerCopyDepth--;
            }
            return workerFilters;
        }
        return null;
    }

    private @Nullable ObjList<Function> compileWorkerFunctionsConditionally(
            SqlExecutionContext executionContext,
            @Nullable Function func,
            int sharedQueryWorkerCount,
            @Nullable ExpressionNode funcExpr,
            RecordMetadata metadata
    ) throws SqlException {
        if (func != null && !func.isThreadSafe() && sharedQueryWorkerCount > 0) {
            assert funcExpr != null;
            ObjList<Function> workerFunctions = new ObjList<>();
            try {
                for (int i = 0; i < sharedQueryWorkerCount; i++) {
                    Function workerFunc = functionParser.parseFunction(funcExpr, metadata, executionContext);
                    workerFunctions.extendAndSet(i, workerFunc);
                }
            } catch (Throwable th) {
                Misc.freeObjList(workerFunctions);
                throw th;
            }
            return workerFunctions;
        }
        return null;
    }

    private @Nullable ObjList<ObjList<GroupByFunction>> compileWorkerGroupByFunctionsConditionally(
            SqlExecutionContext executionContext,
            ObjList<QueryColumn> queryColumns,
            ObjList<Function> innerProjectionFunctions,
            int workerCount,
            RecordMetadata metadata,
            IntList projectionFunctionFlags
    ) throws SqlException {
        final WorkerFunctionLists workerFunctions = compilePerWorkerInnerProjectionFunctions(
                executionContext,
                queryColumns,
                innerProjectionFunctions,
                workerCount,
                metadata,
                projectionFunctionFlags
        );
        if (workerFunctions == null) {
            return null;
        }
        assert workerFunctions.getKeyFunctions() == null;
        final ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions = workerFunctions.getGroupByFunctions();
        assert perWorkerGroupByFunctions != null;
        return perWorkerGroupByFunctions;
    }

    /**
     * Computes the array of offset values from HorizonJoinContext RANGE or LIST configuration.
     * Offsets use the master timestamp resolution.
     */
    private long[] computeHorizonOffsets(HorizonJoinContext context, RecordMetadata masterMetadata) throws SqlException {
        final TimestampDriver timestampDriver = getTimestampDriver(masterMetadata.getTimestampType());

        if (context.getMode() == HorizonJoinContext.MODE_RANGE) {
            // RANGE FROM <from> TO <to> STEP <step>
            final long from = evalHorizonTimeValue(context.getRangeFrom(), timestampDriver);
            final long to = evalHorizonTimeValue(context.getRangeTo(), timestampDriver);
            final long step = evalHorizonTimeValue(context.getRangeStep(), timestampDriver);

            if (step <= 0) {
                throw SqlException.position(context.getRangeStepPosition()).put("STEP must be positive");
            }
            if (from > to) {
                throw SqlException.position(context.getRangeFromPosition()).put("FROM must be less than or equal to TO");
            }

            // The non-negative span can exceed Long.MAX_VALUE even with very few offsets.
            final long steps = Long.divideUnsigned(to - from, step);
            final int maxOffsets = configuration.getSqlHorizonJoinMaxOffsets();
            if (steps < 0 || steps >= maxOffsets) {
                final boolean isCountOverflow = steps < 0 || steps == Long.MAX_VALUE;
                throw SqlException.position(context.getRangeFromPosition())
                        .put("RANGE generates too many offsets [count").put(isCountOverflow ? ">" : "=")
                        .put(isCountOverflow ? Long.MAX_VALUE : steps + 1)
                        .put(", max=").put(maxOffsets)
                        .put(']');
            }
            final int count = (int) steps + 1;
            final long[] offsets = new long[count];
            for (int i = 0; i < count; i++) {
                offsets[i] = from + i * step;
            }
            return offsets;
        } else if (context.getMode() == HorizonJoinContext.MODE_LIST) {
            // LIST (offset1, offset2, ...)
            final ObjList<ExpressionNode> offsetExpressions = context.getListOffsets();
            final int maxOffsets = configuration.getSqlHorizonJoinMaxOffsets();
            if (offsetExpressions.size() > maxOffsets) {
                throw SqlException.position(context.getAliasPosition())
                        .put("LIST has too many offsets [count=").put(offsetExpressions.size())
                        .put(", max=").put(maxOffsets)
                        .put(']');
            }
            final long[] offsets = new long[offsetExpressions.size()];
            for (int i = 0, n = offsetExpressions.size(); i < n; i++) {
                ExpressionNode expr = offsetExpressions.getQuick(i);
                long offsetValue = evalHorizonTimeValue(expr, timestampDriver);
                // Validate monotonically increasing
                if (i > 0 && offsetValue <= offsets[i - 1]) {
                    throw SqlException.position(expr.position).put("LIST offsets must be monotonically increasing");
                }
                offsets[i] = offsetValue;
            }
            return offsets;
        } else {
            throw SqlException.position(context.getAliasPosition()).put("HORIZON JOIN requires RANGE or LIST");
        }
    }

    private void configureParquetRowGroupPruning(
            PartitionFrameCursorFactory partitionFrameCursorFactory,
            ExpressionNode filter,
            TableReader reader,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (filter == null || !executionContext.isParquetRowGroupPruningEnabled()) {
            return;
        }

        final long partitionTableVersion = reader.getTxFile().getPartitionTableVersion();
        if (!reader.hasParquetPartitions()) {
            partitionFrameCursorFactory.setPushdownFilterCondition(partitionTableVersion, null);
            return;
        }

        final ObjList<io.questdb.griffin.engine.table.PushdownFilterExtractor.PushdownFilterCondition> pushdownFilterConditions =
                pushdownFilterExtractor.extractAndCompile(
                        sqlNodeStack,
                        sqlNodeStack2,
                        filter,
                        reader.getMetadata(),
                        functionParser,
                        executionContext
                );
        if (pushdownFilterConditions != null) {
            partitionFrameCursorFactory.setPushdownFilterCondition(partitionTableVersion, pushdownFilterConditions);
        }
    }

    /**
     * Converts SYMBOL-SYMBOL join key pairs from string-based comparison to integer-based
     * comparison using SymbolTranslatingRecord. For each SYMBOL-SYMBOL pair where both
     * writeSymbolAsStringB (master) and writeSymbolAsStringA (slave) are currently set
     * (i.e., non-self-join pairs), and no other pair holds either of its columns, this method:
     * <ul>
     *   <li>Unsets writeSymbolAsStringB for the master column and writeSymbolAsStringA for the slave column</li>
     *   <li>Changes the keyTypes entry from STRING to INT</li>
     *   <li>Collects master/slave column indices into arrays</li>
     * </ul>
     * Must be called after createSymbolShortCircuit() and before createRecordCopierMaster/Slave().
     *
     * @return null if no SYMBOL-SYMBOL pairs found, otherwise [masterIndices, slaveIndices]
     */
    private int @Nullable [][] convertSymbolJoinKeysToInt(
            RecordMetadata masterMetadata,
            RecordMetadata slaveMetadata
    ) {
        IntList masterSymbolKeyCols = null;
        IntList slaveSymbolKeyCols = null;
        for (int k = 0, m = listColumnFilterA.getColumnCount(); k < m; k++) {
            final int slaveColIndex = listColumnFilterA.getColumnIndexFactored(k);
            final int masterColIndex = listColumnFilterB.getColumnIndexFactored(k);
            if (masterMetadata.getColumnType(masterColIndex) == ColumnType.SYMBOL
                    && slaveMetadata.getColumnType(slaveColIndex) == ColumnType.SYMBOL
                    && masterMetadata.isSymbolTableStatic(masterColIndex)
                    && slaveMetadata.isSymbolTableStatic(slaveColIndex)
                    && writeSymbolAsStringB.get(masterColIndex)
                    && writeSymbolAsStringA.get(slaveColIndex)
                    // A column writes one encoding at every key position, and the translating
                    // record maps a column to one partner dictionary, so a shared column keeps text
                    && !isKeyColumnShared(listColumnFilterA, listColumnFilterB, k)) {
                // This is a non-self-join SYMBOL-SYMBOL pair currently using string comparison
                keyTypes.set(k, ColumnType.INT);
                if (masterSymbolKeyCols == null) {
                    masterSymbolKeyCols = new IntList();
                    slaveSymbolKeyCols = new IntList();
                }
                masterSymbolKeyCols.add(masterColIndex);
                slaveSymbolKeyCols.add(slaveColIndex);
            }
        }
        if (masterSymbolKeyCols != null) {
            // No other pair holds a converted pair's columns, so their bits only serve that pair
            for (int i = 0, n = masterSymbolKeyCols.size(); i < n; i++) {
                writeSymbolAsStringB.unset(masterSymbolKeyCols.getQuick(i));
                writeSymbolAsStringA.unset(slaveSymbolKeyCols.getQuick(i));
            }
            return new int[][]{masterSymbolKeyCols.toArray(), slaveSymbolKeyCols.toArray()};
        }
        return null;
    }

    /**
     * Whether the covering index's forward scan order is the query's final order.
     * The covering scan yields rows in ascending designated-timestamp order, so
     * this holds only when there is no ORDER BY (natural timestamp order), or the
     * sole ORDER BY is the designated timestamp ascending. Any other ORDER BY
     * (descending, or a different column) forces a downstream sort that would
     * reorder the scan's output -- meaning a pushed-down LIMIT would truncate the
     * scan before the sort and feed it the wrong rows.
     */
    private boolean coveringScanOrderMatchesQuery(IQueryModel model) {
        if (model.getOrderByAdvice().size() == 0) {
            return true;
        }
        return isOrderByDesignatedTimestampOnly(model)
                && getOrderByDirectionOrDefault(model, 0) == IQueryModel.ORDER_DIRECTION_ASCENDING;
    }

    @NotNull
    private RecordCursorFactory createFullFatJoin(
            RecordCursorFactory master,
            RecordMetadata masterMetadata,
            CharSequence masterAlias,
            RecordCursorFactory slave,
            RecordMetadata slaveMetadata,
            CharSequence slaveAlias,
            int joinPosition,
            FullFatJoinGenerator generator,
            JoinContext joinContext,
            long toleranceInterval
    ) throws SqlException {
        // create hash set of key columns to easily find them
        intHashSet.clear();
        for (int i = 0, n = listColumnFilterA.getColumnCount(); i < n; i++) {
            intHashSet.add(listColumnFilterA.getColumnIndexFactored(i));
        }
        // The key can hold a slave column more than once, e.g. for q.sym = t.sym AND q.sym = t.alt.
        // The map key keeps every pair, but the join record exposes each slave key column once, so
        // the pairs that repeat a slave column move to the end of the key, past the exposed ones.
        final int distinctKeyCount = intHashSet.size();
        if (distinctKeyCount < listColumnFilterA.getColumnCount()) {
            moveRepeatedSlaveKeyColumnsLast();
        }

        // The map retains non-key columns as values, which excludes variable-length types
        // and some fixed-size types (e.g. INTERVAL). Keys have a separate representation.
        final int unsupportedColumn = findUnsupportedFullFatJoinColumn(slaveMetadata, listColumnFilterA);
        if (unsupportedColumn != -1) {
            throw SqlException
                    .position(joinPosition).put("right side column '")
                    .put(slaveMetadata.getColumnName(unsupportedColumn)).put("' is of unsupported type");
        }

        // at this point listColumnFilterB has column indexes of the master record that are JOIN keys
        // so masterCopier writes key columns of master record to a sink
        RecordSink masterCopier = createRecordCopierMaster(masterMetadata);

        // This metadata allocates native memory, it has to be closed in case join
        // generation is unsuccessful. The exception can be thrown anywhere between
        // try...catch
        LegacyJoinRecordMetadata metadata = new LegacyJoinRecordMetadata(
                configuration,
                masterMetadata.getColumnCount() + slaveMetadata.getColumnCount()
        );

        try {
            // metadata will have master record verbatim
            metadata.copyColumnMetadataFrom(masterAlias, masterMetadata);

            // slave record is split across key and value of map
            // the rationale is not to store columns twice
            // especially when map value does not support variable
            // length types

            final IntList columnIndex = new IntList(slaveMetadata.getColumnCount());
            // In map record value columns go first, so at this stage
            // we add to metadata all slave columns that are not keys.
            // Add the same columns to filter while we are in this loop.

            // We clear listColumnFilterB because after this loop it will
            // contain indexes of slave table columns that are not keys.
            // The join record reads an exposed slave key column's symbol through its master
            // column, so masterTableKeyColumns keeps only the pairs of the exposed columns.
            ListColumnFilter masterTableKeyColumns = listColumnFilterB.copy();
            masterTableKeyColumns.setPos(distinctKeyCount);
            listColumnFilterB.clear();
            valueTypes.clear();
            ArrayColumnTypes slaveTypes = new ArrayColumnTypes();
            int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
            int slaveValueTimestampIndex = -1;
            for (int i = 0, n = slaveMetadata.getColumnCount(); i < n; i++) {
                if (intHashSet.excludes(i)) {
                    // this is not a key column. Add it to metadata as it is. Symbols columns are kept as symbols
                    final TableColumnMetadata m = slaveMetadata.getColumnMetadata(i);
                    metadata.add(slaveAlias, m);
                    listColumnFilterB.add(i + 1);
                    columnIndex.add(i);
                    valueTypes.add(m.getColumnType());
                    slaveTypes.add(m.getColumnType());
                    if (i == slaveTimestampIndex) {
                        slaveValueTimestampIndex = valueTypes.getColumnCount() - 1;
                    }
                }
            }
            assert slaveValueTimestampIndex != -1;

            // now add key columns to metadata
            for (int i = 0; i < distinctKeyCount; i++) {
                int index = listColumnFilterA.getColumnIndexFactored(i);
                final TableColumnMetadata m = slaveMetadata.getColumnMetadata(index);
                // Cross-type join key: slave SYMBOL paired with non-SYMBOL master. The
                // full-fat join's SymbolWrapOverJoinRecord wraps slave-key reads over the
                // master, but master has no symbol table here so SymbolColumn.init asserts.
                // Expose the column as master's type so the planner picks StrColumn etc.
                // and reads via getStrA() from the map (where the slave key is stored).
                // slaveTypes must follow the rewritten type as well: it feeds
                // NullRecordFactory, and a SymbolConstant.NULL slot would throw from
                // getVarcharSize / getVarcharB on the outer-join no-match path when
                // master is VARCHAR.
                final int masterKeyColIdx = masterTableKeyColumns.getColumnIndexFactored(i);
                final int masterKeyColType = masterMetadata.getColumnType(masterKeyColIdx);
                int exposedType = m.getColumnType();
                if (ColumnType.tagOf(exposedType) == ColumnType.SYMBOL
                        && ColumnType.tagOf(masterKeyColType) != ColumnType.SYMBOL) {
                    exposedType = masterKeyColType;
                }
                // The map key stores the column in its key type: a VARCHAR when a partner of the
                // column is a VARCHAR, and nanos when a partner is a TIMESTAMP_NS, e.g.
                // q.sym = t.sym AND q.sym = t.v stores q.sym as VARCHAR. The join record reads the
                // column from the map, so it exposes that type.
                final int keyType = keyTypes.getColumnType(i);
                if (ColumnType.isVarchar(keyType) && !ColumnType.isVarchar(exposedType)) {
                    exposedType = ColumnType.VARCHAR;
                } else if (ColumnType.isTimestampNano(keyType) && !ColumnType.isTimestampNano(exposedType)) {
                    exposedType = ColumnType.TIMESTAMP_NANO;
                }
                if (exposedType != m.getColumnType()) {
                    metadata.add(slaveAlias, new TableColumnMetadata(
                            m.getColumnName(), exposedType, IndexType.NONE, 0, false, m.getMetadata()));
                } else {
                    metadata.add(slaveAlias, m);
                }
                slaveTypes.add(exposedType);
                columnIndex.add(index);
            }

            if (masterMetadata.getTimestampIndex() != -1) {
                metadata.setTimestampIndex(masterMetadata.getTimestampIndex());
            }
            return generator.create(
                    configuration,
                    metadata,
                    master,
                    slave,
                    keyTypes,
                    valueTypes,
                    slaveTypes,
                    masterCopier,
                    createRecordCopierSlave(slaveMetadata),
                    masterMetadata.getColumnCount(),
                    RecordValueSinkFactory.getInstance(asm, slaveMetadata, listColumnFilterB), // slaveValueSink
                    columnIndex,
                    joinContext,
                    masterTableKeyColumns,
                    toleranceInterval,
                    slaveValueTimestampIndex
            );

        } catch (Throwable e) {
            Misc.free(metadata);
            throw e;
        }
    }

    private RecordCursorFactory createHashJoin(
            JoinRecordMetadata metadata,
            RecordCursorFactory master,
            RecordCursorFactory slave,
            int joinType,
            Function filter,
            JoinContext context
    ) {
        /*
         * JoinContext provides the following information:
         * a/bIndexes - index of model where join column is coming from
         * a/bNames - name of columns in respective models, these column names are not prefixed with table aliases
         * a/bNodes - the original column references, that can include table alias. Sometimes it doesn't when column name is unambiguous
         *
         * a/b are "inverted" in that "a" for slave and "b" for master
         *
         * The issue is when we use model indexes and vanilla column names they would only work on single-table
         * record cursor but original names with prefixed columns will only work with JoinRecordMetadata
         */
        final RecordMetadata masterMetadata = master.getMetadata();
        final RecordMetadata slaveMetadata = slave.getMetadata();
        final int[][] symbolKeyIndices = convertSymbolJoinKeysToInt(masterMetadata, slaveMetadata);
        final RecordSink masterKeyCopier = createRecordCopierMaster(masterMetadata);
        final RecordSink slaveKeyCopier = createRecordCopierSlave(slaveMetadata);
        final int[] masterSymbolKeyCols = symbolKeyIndices != null ? symbolKeyIndices[0] : null;
        final int[] slaveSymbolKeyCols = symbolKeyIndices != null ? symbolKeyIndices[1] : null;

        if (slave.recordCursorSupportsRandomAccess() && !fullFatJoins) {
            valueTypes.clear();
            valueTypes.add(INT); // chain tail offset

            if (joinType == IQueryModel.JOIN_INNER) {
                // For inner join we can also store per-key count to speed up size calculation.
                valueTypes.add(INT); // record count for the key

                return new HashJoinLightRecordCursorFactory(
                        configuration,
                        metadata,
                        master,
                        slave,
                        keyTypes,
                        valueTypes,
                        masterKeyCopier,
                        slaveKeyCopier,
                        masterMetadata.getColumnCount(),
                        context,
                        masterSymbolKeyCols,
                        slaveSymbolKeyCols
                );
            }

            if (joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER) {
                valueTypes.add(BOOLEAN);
            }
            if (filter != null) {
                return new HashOuterJoinFilteredLightRecordCursorFactory(
                        configuration,
                        metadata,
                        master,
                        slave,
                        keyTypes,
                        valueTypes,
                        masterKeyCopier,
                        slaveKeyCopier,
                        masterMetadata.getColumnCount(),
                        filter,
                        context,
                        joinType,
                        masterSymbolKeyCols,
                        slaveSymbolKeyCols
                );
            }

            return new HashOuterJoinLightRecordCursorFactory(
                    configuration,
                    metadata,
                    master,
                    slave,
                    keyTypes,
                    valueTypes,
                    masterKeyCopier,
                    slaveKeyCopier,
                    masterMetadata.getColumnCount(),
                    context,
                    joinType,
                    masterSymbolKeyCols,
                    slaveSymbolKeyCols
            );
        }

        valueTypes.clear();
        valueTypes.add(LONG); // chain head offset
        valueTypes.add(LONG); // chain tail offset
        valueTypes.add(LONG); // record count for the key
        if (filter == null && (joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER)) {
            valueTypes.add(BOOLEAN);
        }

        entityColumnFilter.of(slaveMetadata.getColumnCount());
        RecordSink slaveSink = RecordSinkFactory.getInstance(configuration, asm, slaveMetadata, entityColumnFilter);

        if (joinType == IQueryModel.JOIN_INNER) {
            return new HashJoinRecordCursorFactory(
                    configuration,
                    metadata,
                    master,
                    slave,
                    keyTypes,
                    valueTypes,
                    masterKeyCopier,
                    slaveKeyCopier,
                    slaveSink,
                    masterMetadata.getColumnCount(),
                    context,
                    masterSymbolKeyCols,
                    slaveSymbolKeyCols
            );
        }

        if (filter != null) {
            return new HashOuterJoinFilteredRecordCursorFactory(
                    configuration,
                    metadata,
                    master,
                    slave,
                    keyTypes,
                    valueTypes,
                    masterKeyCopier,
                    slaveKeyCopier,
                    slaveSink,
                    masterMetadata.getColumnCount(),
                    filter,
                    context,
                    joinType,
                    masterSymbolKeyCols,
                    slaveSymbolKeyCols
            );
        }

        return new HashOuterJoinRecordCursorFactory(
                configuration,
                metadata,
                master,
                slave,
                keyTypes,
                valueTypes,
                masterKeyCopier,
                slaveKeyCopier,
                slaveSink,
                masterMetadata.getColumnCount(),
                context,
                joinType,
                masterSymbolKeyCols,
                slaveSymbolKeyCols
        );
    }

    /**
     * Creates join metadata for HORIZON JOIN combining master, horizon pseudo-table, and slave columns.
     */
    private JoinRecordMetadata createHorizonJoinMetadata(
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            CharSequence horizonAlias,
            CharSequence slaveAlias,
            RecordMetadata slaveMetadata,
            @Nullable RecordMetadata slaveProjectionMetadata
    ) {
        // Create metadata with master columns + horizon columns (offset, timestamp) + slave columns
        LegacyJoinRecordMetadata metadata = new LegacyJoinRecordMetadata(
                configuration,
                masterMetadata.getColumnCount() + 2 + slaveMetadata.getColumnCount()
        );

        // Add master columns
        for (int i = 0, n = masterMetadata.getColumnCount(); i < n; i++) {
            metadata.add(masterAlias, masterMetadata.getColumnMetadata(i));
        }

        // Add horizon pseudo-table columns (offset and timestamp)
        // The timestamp column uses the same type as the master table's designated timestamp
        metadata.add(horizonAlias, new TableColumnMetadata("offset", ColumnType.LONG));
        metadata.add(horizonAlias, new TableColumnMetadata("timestamp", masterMetadata.getTimestampType()));

        addHorizonJoinSlaveColumns(metadata, slaveAlias, slaveMetadata, slaveProjectionMetadata);

        // Set timestamp index from master
        int masterTsIdx = masterMetadata.getTimestampIndex();
        if (masterTsIdx >= 0) {
            metadata.setTimestampIndex(masterTsIdx);
        }

        return metadata;
    }

    @NotNull
    private JoinRecordMetadata createJoinMetadata(
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            CharSequence slaveAlias,
            RecordMetadata slaveMetadata
    ) {
        return createJoinMetadata(
                masterAlias,
                masterMetadata,
                slaveAlias,
                slaveMetadata,
                masterMetadata.getTimestampIndex()
        );
    }

    @NotNull
    private JoinRecordMetadata createJoinMetadata(
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            CharSequence slaveAlias,
            RecordMetadata slaveMetadata,
            int timestampIndex
    ) {
        JoinRecordMetadata metadata;
        metadata = new LegacyJoinRecordMetadata(
                configuration,
                masterMetadata.getColumnCount() + slaveMetadata.getColumnCount()
        );

        try {
            metadata.copyColumnMetadataFrom(masterAlias, masterMetadata);
            metadata.copyColumnMetadataFrom(slaveAlias, slaveMetadata);
        } catch (Throwable th) {
            Misc.free(metadata);
            throw th;
        }

        if (timestampIndex != -1) {
            metadata.setTimestampIndex(timestampIndex);
        }
        return metadata;
    }

    private @NotNull RecordSink createRecordCopierMaster(RecordMetadata masterMetadata) {
        return RecordSinkFactory.getInstance(
                configuration,
                asm,
                masterMetadata,
                listColumnFilterB,
                writeSymbolAsStringB,
                writeStringAsVarcharB,
                writeTimestampAsNanosB
        );
    }

    private @NotNull RecordSink createRecordCopierSlave(RecordMetadata slaveMetadata) {
        return RecordSinkFactory.getInstance(
                configuration,
                asm,
                slaveMetadata,
                listColumnFilterA,
                writeSymbolAsStringA,
                writeStringAsVarcharA,
                writeTimestampAsNanosA
        );
    }

    private RecordCursorFactory createSpliceJoin(
            RecordMetadata metadata,
            RecordCursorFactory master,
            RecordSink masterKeySink,
            RecordCursorFactory slave,
            RecordSink slaveKeySink,
            int columnSplit,
            JoinContext context
    ) {
        valueTypes.clear();
        valueTypes.add(LONG); // master previous
        valueTypes.add(LONG); // master current
        valueTypes.add(LONG); // slave previous
        valueTypes.add(LONG); // slave current

        return new SpliceJoinLightRecordCursorFactory(
                configuration,
                metadata,
                master,
                slave,
                keyTypes,
                valueTypes,
                masterKeySink,
                slaveKeySink,
                columnSplit,
                context
        );
    }

    private @NotNull SymbolShortCircuit createSymbolShortCircuit(
            RecordMetadata masterMetadata,
            RecordMetadata slaveMetadata,
            boolean isSelfJoin
    ) {
        SymbolShortCircuit symbolShortCircuit = NoopSymbolShortCircuit.INSTANCE;
        assert listColumnFilterA.getColumnCount() == listColumnFilterB.getColumnCount();
        SymbolJoinKeyMapping[] mappings = null;
        for (int i = 0, n = listColumnFilterA.getColumnCount(); i < n; i++) {
            int masterIndex = listColumnFilterB.getColumnIndexFactored(i);
            int slaveIndex = listColumnFilterA.getColumnIndexFactored(i);
            if (slaveMetadata.getColumnType(slaveIndex) == ColumnType.SYMBOL && slaveMetadata.isSymbolTableStatic(slaveIndex)) {
                int masterColType = masterMetadata.getColumnType(masterIndex);
                SymbolJoinKeyMapping newMapping;
                switch (masterColType) {
                    case SYMBOL:
                        if (isSelfJoin && masterIndex == slaveIndex) {
                            // self join on the same column -> there is no point in attempting short-circuiting
                            // NOTE: This check is naive, it can generate false positives
                            //       For example 'select t1.s, t2.s2 from t as t1 asof join t as t2 on t1.s = t2.s2'
                            //       This is deemed as a self-join (which it is), and due to the way columns are projected
                            //       it will take this branch (even when it fact it's comparing different columns)
                            //       and won't create a short circuit. This is OK from correctness perspective,
                            //       but it is a missed opportunity for performance optimization. Doing a perfect check
                            //       would require a more complex logic, which is not worth it for now
                            continue;
                        }
                        newMapping = new SymbolToSymbolJoinKeyMapping(configuration, masterIndex, slaveIndex);
                        break;
                    case VARCHAR:
                    case VARCHAR_SLICE:
                        newMapping = new VarcharToSymbolJoinKeyMapping(masterIndex, slaveIndex);
                        break;
                    case STRING:
                        newMapping = new StringToSymbolJoinKeyMapping(masterIndex, slaveIndex);
                        break;
                    default:
                        // unsupported type for short circuit
                        continue;
                }
                if (symbolShortCircuit == NoopSymbolShortCircuit.INSTANCE) {
                    // ok, a single symbol short circuit
                    symbolShortCircuit = newMapping;
                } else if (mappings == null) {
                    // 2 symbol mappings, we need to chain them
                    mappings = new SymbolJoinKeyMapping[2];
                    mappings[0] = (SymbolJoinKeyMapping) symbolShortCircuit;
                    mappings[1] = newMapping;
                    symbolShortCircuit = new ChainedSymbolShortCircuit(mappings);
                } else {
                    // ok, this is pretty uncommon - a join key with more than 2 symbol short circuits
                    // this allocates arrays, but it should be very rare
                    int size = mappings.length;
                    SymbolJoinKeyMapping[] newMappings = Arrays.copyOf(mappings, size + 1);
                    newMappings[size] = newMapping;
                    symbolShortCircuit = new ChainedSymbolShortCircuit(newMappings);
                    mappings = newMappings;
                }
            }
        }
        return symbolShortCircuit;
    }

    /**
     * Attempts to detect the "markout horizon" pattern in a cross-join with ORDER BY.
     * <p>
     * The pattern consists of:
     * <ol>
     *   <li>A cross-join between a table with a designated timestamp and an arithmetic sequence
     *   <li>An ORDER BY clause on the sum of the timestamp and the sequence element
     * </ol>
     * <p>
     * Detection isn't foolproof and can result in false positives. We do not attempt it unless
     * the hint {@value SqlHints#MARKOUT_HORIZON_HINT} is present in the query.
     * <p>
     * These are the prerequisites for the Markout Horizon optimization to kick in:
     * <ol>
     *  <li><code>markout_horizon(lhs rhs)</code> hint is present
     *  <li>LHS (master) cursor supports random access
     *  <li>RHS (slave) cursor originates from the <code>long_sequence</code> function
     *  <li>LHS table has a designated timestamp column
     *  <li><code>ORDER BY</code> is a sum of two operands
     *  <li>one operand is the designated timestamp of LHS table
     *  <li>the other operand is a column of the RHS table
     * </ol>
     *
     * @param masterAlias         alias for the master LHS of the join
     * @param masterModel         IQueryModel for the LHS of the join
     * @param masterMetadata      Metadata for the LHS of the join
     * @param masterCursorFactory the LHS cursor factory
     * @param slaveModel          IQueryModel for the RHS of the join
     * @param slaveMetadata       Metadata for the RHS of the join (should be an arithmetic sequence)
     * @param slaveCursorFactory  the RHS cursor factory (should produce an arithmetic sequence)
     * @return MarkoutHorizonInfo if pattern is detected, null otherwise
     */
    private MarkoutHorizonContext detectMarkoutHorizonPattern(
            CharSequence masterAlias,
            IQueryModel masterModel,
            RecordMetadata masterMetadata,
            RecordCursorFactory masterCursorFactory,
            IQueryModel slaveModel,
            RecordMetadata slaveMetadata,
            RecordCursorFactory slaveCursorFactory
    ) {
        // Detect the markout_horizon hint, and ensure the master cursor supports random access, or gets it from a copy
        if (!SqlHints.hasMarkoutHorizonHint(masterModel, masterAlias, slaveModel.getName()) ||
                !(masterCursorFactory.recordCursorSupportsRandomAccess() || isRandomAccessLostToStream(masterCursorFactory))
        ) {
            return null;
        }

        // Ensure the slave table is `long_sequence()`, or based on it
        RecordCursorFactory rootFac = slaveCursorFactory;
        while (!rootFac.getClass().getSimpleName().contains("LongSequence")) {
            rootFac = rootFac.getBaseFactory();
            if (rootFac == null) {
                return null;
            }
        }
        // Ensure the master table has a designated timestamp column
        int designatedTimestampIndex = masterMetadata.getTimestampIndex();
        if (designatedTimestampIndex == -1) {
            return null;
        }

        // Ensure we have an ORDER BY clause.
        // lastSeenOrderByModel was captured as we were descending through nested models
        if (lastSeenOrderByModel == null) {
            return null;
        }
        // Ensure there's only one sort column
        if (lastSeenOrderByModel.getOrderBy().size() != 1) {
            return null;
        }
        // Ensure sort direction is ascending
        IntList dirs = lastSeenOrderByModel.getOrderByDirection();
        int dir = (dirs.size() > 0) ? dirs.getQuick(0) : IQueryModel.ORDER_DIRECTION_ASCENDING;
        if (dir != IQueryModel.ORDER_DIRECTION_ASCENDING) {
            return null;
        }

        // The ORDER BY node may be a column alias (LITERAL) - resolve it to the actual expression
        ExpressionNode orderByNode = lastSeenOrderByModel.getOrderBy().getQuick(0);
        ExpressionNode orderByExpr = orderByNode;
        if (orderByNode.type == ExpressionNode.LITERAL) {
            QueryColumn queryColumn = lastSeenOrderByModel.getAliasToColumnMap().get(orderByNode.token);
            if (queryColumn != null) {
                orderByExpr = queryColumn.getAst();
            }
        }
        // Ensure that ORDER BY is an addition operation
        if (orderByExpr.type != ExpressionNode.OPERATION || !"+".contentEquals(orderByExpr.token)) {
            return null;
        }
        // The ORDER BY should be timestamp_column + offset_column, or vice versa
        ExpressionNode lhs = orderByExpr.lhs;
        ExpressionNode rhs = orderByExpr.rhs;
        if (lhs == null || rhs == null) {
            return null;
        }

        // Try to identify which operand is the timestamp from master and which is from slave
        int timestampColumnIndex = -1;
        ExpressionNode slaveColumnNode = null;

        // Check if LHS is the designated timestamp column from master
        if (lhs.type == ExpressionNode.LITERAL) {
            int colIndex = SqlUtil.getColumnIndexQuiet(masterMetadata, lhs.token);
            if (colIndex >= 0 && colIndex == designatedTimestampIndex) {
                timestampColumnIndex = colIndex;
                slaveColumnNode = rhs;
            }
        }

        // If not found, check if RHS is the designated timestamp column from master and LHS is from slave
        if (timestampColumnIndex == -1 && rhs.type == ExpressionNode.LITERAL) {
            int colIndex = SqlUtil.getColumnIndexQuiet(masterMetadata, rhs.token);
            if (colIndex >= 0 && colIndex == designatedTimestampIndex) {
                timestampColumnIndex = colIndex;
                slaveColumnNode = lhs;
            }
        }

        if (slaveColumnNode == null || slaveColumnNode.type != ExpressionNode.LITERAL) {
            return null;
        }
        int slaveColumnIndex = SqlUtil.getColumnIndexQuiet(slaveMetadata, slaveColumnNode.token);
        if (slaveColumnIndex == -1) {
            return null; // Slave column not found
        }
        return markoutHorizonContext.of(timestampColumnIndex, slaveColumnIndex);
    }

    /**
     * Evaluates a horizon interval literal (e.g., "5s", "-2m", "+10h").
     */
    private long evalHorizonTimeValue(ExpressionNode expr, TimestampDriver timestampDriver) throws SqlException {
        CharSequence token = expr.token;
        int unitIndex = CommonUtils.findIntervalEndIndex(token, expr.position);
        if (unitIndex == -1) {
            // Unitless zero (e.g. "0")
            return 0;
        }
        char unit = token.charAt(unitIndex);
        long value = CommonUtils.parseInterval(token, unitIndex, expr.position);
        try {
            return switch (unit) {
                case 'n' -> timestampDriver.fromNanos(value);
                case 'U' -> timestampDriver.fromMicros(value);
                case 'T' -> timestampDriver.fromMillis(value);
                case 's' -> timestampDriver.fromSeconds(value);
                case 'm' -> timestampDriver.fromMinutes(Math.toIntExact(value));
                case 'h' -> timestampDriver.fromHours(Math.toIntExact(value));
                case 'd' -> timestampDriver.fromDays(Math.toIntExact(value));
                default ->
                        throw SqlException.$(expr.position, "unsupported HORIZON time unit [unit=").put(unit).put(']');
            };
        } catch (ArithmeticException e) {
            throw SqlException.$(expr.position, "HORIZON time value overflow");
        }
    }

    private @NotNull ObjList<Function> extractVirtualFunctionsFromProjection(ObjList<Function> projectionFunctions, IntList projectionFunctionFlags) {
        final ObjList<Function> result = new ObjList<>();
        for (int i = 0, n = projectionFunctions.size(); i < n; i++) {
            if (projectionFunctionFlags.getQuick(i) == GroupByUtils.PROJECTION_FUNCTION_FLAG_VIRTUAL) {
                result.add(projectionFunctions.getQuick(i));
            }
        }
        return result;
    }

    // Finds the model whose ORDER BY produces the rows of a join operand, as generateQuery() builds them: down the
    // models whose factories keep the order of their input and pass its random access on - a SELECT_MODEL_CHOOSE or
    // SELECT_MODEL_VIRTUAL projection and a sub-query wrapper, each with its WHERE and LIMIT, and an EXCEPT or
    // INTERSECT that takes the rows as its first branch. Records whether a reader of the page frames those rows
    // arrive in sits above that ORDER BY: a WHERE, which may run as a parallel filter and then supplies random access
    // itself, or isFrameReaderAtTop. A VIRTUAL projection, a LIMIT and a set operation offer no page frames, so they
    // cut the readers above them off. A UNION never offers random access and LATEST ON over a random-access input
    // emits rows in key order (LatestByLightRecordCursorFactory), so both stop the walk, as do the models that build
    // their own cursors: GROUP BY, window, WINDOW JOIN, HORIZON JOIN, DISTINCT, cursor and SHOW models, joins and
    // tables.
    private void findRowIdOrderByModel(
            IQueryModel model,
            boolean processJoins,
            boolean isFrameReaderAtTop,
            boolean isParallelFilterEnabled
    ) {
        rowIdOrderByModel = null;
        boolean isFrameReaderAbove = isFrameReaderAtTop;
        while (true) {
            if (model instanceof QueryModelWrapper wrapper) {
                // generateQuery0() generates a shared model through its delegate
                model = wrapper.getDelegate();
            }
            // generateQuery() applies the set operations of a model above its LIMIT, and generateQuery0Inner() the
            // LIMIT above the ORDER BY and the WHERE
            for (IQueryModel setModel = model; setModel.getUnionModel() != null; setModel = setModel.getUnionModel()) {
                final int setOperationType = setModel.getSetOperationType();
                if (setOperationType == IQueryModel.SET_OPERATION_UNION || setOperationType == IQueryModel.SET_OPERATION_UNION_ALL) {
                    return;
                }
                isFrameReaderAbove = false;
            }
            if (model.getLimitLo() != null || model.getLimitHi() != null) {
                isFrameReaderAbove = false;
            }
            if (model.getOrderHash().size() > 0) {
                rowIdOrderByModel = model;
                isRowIdOrderByFrameReaderAbove = isFrameReaderAbove;
                return;
            }
            if (model.getLatestBy().size() > 0) {
                return;
            }
            switch (model.getSelectModelType()) {
                case IQueryModel.SELECT_MODEL_CHOOSE -> {
                }
                // its WHERE reads the projection, which offers no page frames
                case IQueryModel.SELECT_MODEL_VIRTUAL -> isFrameReaderAbove = false;
                case IQueryModel.SELECT_MODEL_GROUP_BY, IQueryModel.SELECT_MODEL_WINDOW,
                     IQueryModel.SELECT_MODEL_WINDOW_JOIN,
                     IQueryModel.SELECT_MODEL_HORIZON_JOIN, IQueryModel.SELECT_MODEL_DISTINCT,
                     IQueryModel.SELECT_MODEL_CURSOR,
                     IQueryModel.SELECT_MODEL_SHOW -> {
                    return;
                }
                default -> {
                    // generateSelect() builds a join, reads a table or function, or wraps the sub-query
                    if (model.getTableNameExpr() != null || (processJoins && model.getJoinModels().size() > 1)) {
                        return;
                    }
                }
            }
            // An earlier generation of a shared model consumed its WHERE and left the backup behind.
            if (isParallelFilterEnabled
                    && model.getSelectModelType() != IQueryModel.SELECT_MODEL_VIRTUAL
                    && (model.getWhereClause() != null || model.getBackupWhereClause() != null)) {
                isFrameReaderAbove = true;
            }
            model = model.getNestedModel();
            assert model != null; // generateSubQuery() asserts the same
            processJoins = true;
        }
    }

    private ObjList<Function> generateCastFunctions(
            SqlExecutionContext executionContext,
            RecordMetadata castToMetadata,
            RecordMetadata castFromMetadata,
            int modelPosition
    ) throws SqlException {
        int columnCount = castToMetadata.getColumnCount();
        ObjList<Function> castFunctions = new ObjList<>();
        for (int i = 0; i < columnCount; i++) {
            int toType = castToMetadata.getColumnType(i);
            int fromType = castFromMetadata.getColumnType(i);
            int toTag = tagOf(toType);
            int fromTag = tagOf(fromType);
            // VARCHAR_SLICE is a transient in-memory type (from read_parquet) accessed
            // through the same getVarcharA() interface as VARCHAR. Normalize it so that
            // the cast switch below handles it identically to VARCHAR.
            if (fromTag == ColumnType.VARCHAR_SLICE) {
                fromTag = VARCHAR;
            }
            if (fromTag == NULL) {
                castFunctions.add(NullConstant.NULL);
            } else {
                switch (toTag) {
                    case BOOLEAN:
                        castFunctions.add(BooleanColumn.newInstance(i));
                        break;
                    case BYTE:
                        castFunctions.add(ByteColumn.newInstance(i));
                        break;
                    case SHORT:
                        switch (fromTag) {
                            // BOOLEAN will not be cast to CHAR
                            // in cast of BOOLEAN -> CHAR combination both will be cast to STRING
                            case BYTE:
                                castFunctions.add(ByteColumn.newInstance(i));
                                break;
                            case CHAR:
                                castFunctions.add(new CharColumn(i));
                                break;
                            case SHORT:
                                castFunctions.add(ShortColumn.newInstance(i));
                                break;
                            // wider types are not possible here
                            // SHORT will be cast to wider types, not other way around
                            // Wider types tested are: SHORT, INT, LONG, FLOAT, DOUBLE, DATE, TIMESTAMP, SYMBOL, STRING, LONG256
                            // GEOBYTE, GEOSHORT, GEOINT, GEOLONG
                        }
                        break;
                    case CHAR:
                        switch (fromTag) {
                            // BOOLEAN will not be cast to CHAR
                            // in cast of BOOLEAN -> CHAR combination both will be cast to STRING
                            case BYTE:
                                castFunctions.add(new CastByteToCharFunctionFactory.Func(ByteColumn.newInstance(i)));
                                break;
                            case CHAR:
                                castFunctions.add(new CharColumn(i));
                                break;
                            // wider types are not possible here
                            // CHAR will be cast to wider types, not other way around
                            // Wider types tested are: SHORT, INT, LONG, FLOAT, DOUBLE, DATE, TIMESTAMP, SYMBOL, STRING, LONG256
                            // GEOBYTE, GEOSHORT, GEOINT, GEOLONG
                            default:
                        }
                        break;
                    case INT:
                        switch (fromTag) {
                            // BOOLEAN will not be cast to INT
                            // in cast of BOOLEAN -> INT combination both will be cast to STRING
                            case BYTE:
                                castFunctions.add(ByteColumn.newInstance(i));
                                break;
                            case SHORT:
                                castFunctions.add(ShortColumn.newInstance(i));
                                break;
                            case CHAR:
                                castFunctions.add(new CharColumn(i));
                                break;
                            case INT:
                                castFunctions.add(IntColumn.newInstance(i));
                                break;
                            // wider types are not possible here
                            // INT will be cast to wider types, not other way around
                            // Wider types tested are: LONG, FLOAT, DOUBLE, DATE, TIMESTAMP, SYMBOL, STRING, LONG256
                            // GEOBYTE, GEOSHORT, GEOINT, GEOLONG
                        }
                        break;
                    case IPv4:
                        if (fromTag == IPv4) {
                            castFunctions.add(IPv4Column.newInstance(i));
                        } else {
                            throw SqlException.unsupportedCast(
                                    modelPosition,
                                    castFromMetadata.getColumnName(i),
                                    fromType,
                                    toType
                            );
                        }
                        break;
                    case LONG:
                        switch (fromTag) {
                            // BOOLEAN will not be cast to LONG
                            // in cast of BOOLEAN -> LONG combination both will be cast to STRING
                            case BYTE:
                                castFunctions.add(ByteColumn.newInstance(i));
                                break;
                            case SHORT:
                                castFunctions.add(ShortColumn.newInstance(i));
                                break;
                            case CHAR:
                                castFunctions.add(new CharColumn(i));
                                break;
                            case INT:
                                castFunctions.add(IntColumn.newInstance(i));
                                break;
                            case LONG:
                                castFunctions.add(LongColumn.newInstance(i));
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                                // wider types are not possible here
                                // LONG will be cast to wider types, not other way around
                                // Wider types tested are: FLOAT, DOUBLE, DATE, TIMESTAMP, SYMBOL, STRING, LONG256
                                // GEOBYTE, GEOSHORT, GEOINT, GEOLONG
                        }
                        break;
                    case DATE:
                        if (fromTag == DATE) {
                            castFunctions.add(DateColumn.newInstance(i));
                        } else {
                            throw SqlException.unsupportedCast(
                                    modelPosition,
                                    castFromMetadata.getColumnName(i),
                                    fromType,
                                    toType
                            );
                        }
                        break;
                    case UUID:
                        assert fromTag == UUID;
                        castFunctions.add(UuidColumn.newInstance(i));
                        break;
                    case LONG128:
                        assert fromTag == LONG128;
                        castFunctions.add(Long128Column.newInstance(i));
                        break;
                    case TIMESTAMP:
                        switch (fromTag) {
                            case DATE:
                                castFunctions.add(new CastDateToTimestampFunctionFactory.Func(DateColumn.newInstance(i), toType));
                                break;
                            case TIMESTAMP:
                                if (fromType == toType) {
                                    castFunctions.add(TimestampColumn.newInstance(i, fromType));
                                } else {
                                    castFunctions.add(new CastTimestampToTimestampFunctionFactory.Func(TimestampColumn.newInstance(i, fromType), fromType, toType));
                                }
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                        }
                        break;
                    case FLOAT:
                        switch (fromTag) {
                            case BYTE:
                                castFunctions.add(ByteColumn.newInstance(i));
                                break;
                            case SHORT:
                                castFunctions.add(ShortColumn.newInstance(i));
                                break;
                            case INT:
                                castFunctions.add(IntColumn.newInstance(i));
                                break;
                            case LONG:
                                castFunctions.add(LongColumn.newInstance(i));
                                break;
                            case FLOAT:
                                castFunctions.add(FloatColumn.newInstance(i));
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                        }
                        break;
                    case DOUBLE:
                        switch (fromTag) {
                            case BYTE:
                                castFunctions.add(ByteColumn.newInstance(i));
                                break;
                            case SHORT:
                                castFunctions.add(ShortColumn.newInstance(i));
                                break;
                            case INT:
                                castFunctions.add(IntColumn.newInstance(i));
                                break;
                            case LONG:
                                castFunctions.add(LongColumn.newInstance(i));
                                break;
                            case FLOAT:
                                castFunctions.add(FloatColumn.newInstance(i));
                                break;
                            case DOUBLE:
                                castFunctions.add(DoubleColumn.newInstance(i));
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                        }
                        break;
                    case STRING:
                        switch (fromTag) {
                            case BOOLEAN:
                                castFunctions.add(BooleanColumn.newInstance(i));
                                break;
                            case BYTE:
                                castFunctions.add(new CastByteToStrFunctionFactory.Func(ByteColumn.newInstance(i)));
                                break;
                            case SHORT:
                                castFunctions.add(new CastShortToStrFunctionFactory.Func(ShortColumn.newInstance(i)));
                                break;
                            case CHAR:
                                // CharFunction has built-in cast to String
                                castFunctions.add(new CharColumn(i));
                                break;
                            case INT:
                                castFunctions.add(new CastIntToStrFunctionFactory.Func(IntColumn.newInstance(i)));
                                break;
                            case LONG:
                                castFunctions.add(new CastLongToStrFunctionFactory.Func(LongColumn.newInstance(i)));
                                break;
                            case DATE:
                                castFunctions.add(new CastDateToStrFunctionFactory.Func(DateColumn.newInstance(i)));
                                break;
                            case TIMESTAMP:
                                castFunctions.add(new CastTimestampToStrFunctionFactory.Func(TimestampColumn.newInstance(i, fromType)));
                                break;
                            case FLOAT:
                                castFunctions.add(new CastFloatToStrFunctionFactory.Func(
                                        FloatColumn.newInstance(i)
                                ));
                                break;
                            case DOUBLE:
                                castFunctions.add(new CastDoubleToStrFunctionFactory.Func(
                                        DoubleColumn.newInstance(i)
                                ));
                                break;
                            case STRING:
                                castFunctions.add(new StrColumn(i));
                                break;
                            case VARCHAR:
                                // VarcharFunction has built-in cast to string
                                castFunctions.add(new VarcharColumn(i));
                                break;
                            case UUID:
                                castFunctions.add(new CastUuidToStrFunctionFactory.Func(UuidColumn.newInstance(i)));
                                break;
                            case SYMBOL:
                                castFunctions.add(
                                        new CastSymbolToStrFunctionFactory.Func(
                                                new SymbolColumn(i, castFromMetadata.isSymbolTableStatic(i))
                                        )
                                );
                                break;
                            case LONG256:
                                castFunctions.add(
                                        new CastLong256ToStrFunctionFactory.Func(
                                                Long256Column.newInstance(i)
                                        )
                                );
                                break;
                            case GEOBYTE:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.getGeoByteToStrCastFunction(
                                                GeoByteColumn.newInstance(i, fromType),
                                                getGeoHashBits(fromType)
                                        )
                                );
                                break;
                            case GEOSHORT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.getGeoShortToStrCastFunction(
                                                GeoShortColumn.newInstance(i, fromType),
                                                getGeoHashBits(fromType)
                                        )
                                );
                                break;
                            case GEOINT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.getGeoIntToStrCastFunction(
                                                GeoIntColumn.newInstance(i, fromType),
                                                getGeoHashBits(fromType)
                                        )
                                );
                                break;
                            case GEOLONG:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.getGeoLongToStrCastFunction(
                                                GeoLongColumn.newInstance(i, fromType),
                                                getGeoHashBits(fromType)
                                        )
                                );
                                break;
                            case ColumnType.DECIMAL8:
                            case ColumnType.DECIMAL16:
                            case ColumnType.DECIMAL32:
                            case ColumnType.DECIMAL64:
                                castFunctions.add(
                                        new CastDecimalToStrFunctionFactory.Func64(
                                                Decimal64LoaderFunctionFactory.getInstance(DecimalColumn.newInstance(i, fromType))
                                        )
                                );
                                break;
                            case ColumnType.DECIMAL128:
                                castFunctions.add(
                                        new CastDecimalToStrFunctionFactory.Func128(DecimalColumn.newInstance(i, fromType))
                                );
                                break;
                            case ColumnType.DECIMAL256:
                                castFunctions.add(
                                        new CastDecimalToStrFunctionFactory.Func(DecimalColumn.newInstance(i, fromType))
                                );
                                break;
                            case INTERVAL:
                                castFunctions.add(new CastIntervalToStrFunctionFactory.Func(IntervalColumn.newInstance(i, fromType)));
                                break;
                            case BINARY:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                            case ARRAY:
                                int arrayType = decodeArrayElementType(fromType);
                                if (arrayType != DOUBLE) {
                                    throw SqlException.unsupportedCast(
                                            modelPosition,
                                            castFromMetadata.getColumnName(i),
                                            fromType,
                                            toType
                                    );
                                }
                                castFunctions.add(new CastDoubleArrayToStrFunctionFactory.Func(ArrayColumn.newInstance(i, fromType)));
                                break;
                            case IPv4:
                                castFunctions.add(new CastIPv4ToStrFunctionFactory.Func(IPv4Column.newInstance(i)));
                                break;
                        }
                        break;
                    case SYMBOL:
                        castFunctions.add(new CastSymbolToStrFunctionFactory.Func(
                                new SymbolColumn(
                                        i,
                                        castFromMetadata.isSymbolTableStatic(i)
                                )
                        ));
                        break;
                    case LONG256:
                        castFunctions.add(Long256Column.newInstance(i));
                        break;
                    case GEOBYTE:
                        switch (fromTag) {
                            case STRING:
                                castFunctions.add(
                                        CastStrToGeoHashFunctionFactory.newInstance(
                                                0,
                                                toType,
                                                new StrColumn(i)
                                        )
                                );
                                break;
                            case VARCHAR:
                                castFunctions.add(
                                        CastVarcharToGeoHashFunctionFactory.newInstance(
                                                0,
                                                toType,
                                                new VarcharColumn(i)
                                        )
                                );
                                break;
                            case GEOBYTE:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoByteColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            case GEOSHORT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoShortColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            case GEOINT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoIntColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            case GEOLONG:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoLongColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                        }
                        break;
                    case GEOSHORT:
                        switch (fromTag) {
                            case STRING:
                                castFunctions.add(
                                        CastStrToGeoHashFunctionFactory.newInstance(
                                                0,
                                                toType,
                                                new StrColumn(i)
                                        )
                                );
                                break;
                            case VARCHAR:
                                castFunctions.add(
                                        CastVarcharToGeoHashFunctionFactory.newInstance(
                                                0,
                                                toType,
                                                new VarcharColumn(i)
                                        )
                                );
                                break;
                            case GEOSHORT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoShortColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            case GEOINT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoIntColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            case GEOLONG:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoLongColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                        }
                        break;
                    case GEOINT:
                        switch (fromTag) {
                            case STRING:
                                castFunctions.add(
                                        CastStrToGeoHashFunctionFactory.newInstance(
                                                0,
                                                toType,
                                                new StrColumn(i)
                                        )
                                );
                                break;
                            case VARCHAR:
                                castFunctions.add(
                                        CastVarcharToGeoHashFunctionFactory.newInstance(
                                                0,
                                                toType,
                                                new VarcharColumn(i)
                                        )
                                );
                                break;
                            case GEOINT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoIntColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            case GEOLONG:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoLongColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                        }
                        break;
                    case GEOLONG:
                        switch (fromTag) {
                            case STRING:
                                castFunctions.add(
                                        CastStrToGeoHashFunctionFactory.newInstance(
                                                0,
                                                toType,
                                                new StrColumn(i)
                                        )
                                );
                                break;
                            case VARCHAR:
                                castFunctions.add(
                                        CastVarcharToGeoHashFunctionFactory.newInstance(
                                                0,
                                                toType,
                                                new VarcharColumn(i)
                                        )
                                );
                                break;
                            case GEOLONG:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.newInstance(
                                                0,
                                                GeoLongColumn.newInstance(i, fromType),
                                                toType,
                                                fromType
                                        )
                                );
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                        }
                        break;
                    case ColumnType.DECIMAL8:
                    case ColumnType.DECIMAL16:
                    case ColumnType.DECIMAL32:
                    case ColumnType.DECIMAL64:
                    case ColumnType.DECIMAL128:
                    case ColumnType.DECIMAL256:
                        if (ColumnType.isDecimalType(fromTag)) {
                            if (fromType == toType) {
                                castFunctions.add(DecimalColumn.newInstance(i, fromType));
                                break;
                            }
                            castFunctions.add(
                                    CastDecimalToDecimalFunctionFactory.newInstance(
                                            0,
                                            new DecimalColumn(i, fromType),
                                            toType,
                                            executionContext
                                    )
                            );
                            break;
                        }
                        switch (fromTag) {
                            case INT:
                                castFunctions.add(
                                        CastIntToDecimalFunctionFactory.newInstance(
                                                0,
                                                IntColumn.newInstance(i),
                                                toType,
                                                executionContext
                                        )
                                );
                                break;
                            case SHORT:
                                castFunctions.add(
                                        CastShortToDecimalFunctionFactory.newInstance(
                                                0,
                                                ShortColumn.newInstance(i),
                                                toType,
                                                executionContext
                                        )
                                );
                                break;
                            case LONG:
                                castFunctions.add(
                                        CastLongToDecimalFunctionFactory.newInstance(
                                                0,
                                                LongColumn.newInstance(i),
                                                toType,
                                                executionContext.getDecimal256()
                                        )
                                );
                                break;
                            case BYTE:
                                castFunctions.add(
                                        CastByteToDecimalFunctionFactory.newInstance(
                                                0,
                                                ByteColumn.newInstance(i),
                                                toType,
                                                executionContext
                                        )
                                );
                                break;
                            case STRING:
                                castFunctions.add(
                                        CastStrToDecimalFunctionFactory.newInstance(
                                                executionContext.getDecimal256(),
                                                0,
                                                toType,
                                                new StrColumn(i)
                                        )
                                );
                                break;
                            case VARCHAR:
                                castFunctions.add(
                                        CastVarcharToDecimalFunctionFactory.newInstance(
                                                executionContext.getDecimal256(),
                                                0,
                                                toType,
                                                new VarcharColumn(i)
                                        )
                                );
                                break;
                            default:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                        }
                        break;
                    case BINARY:
                        castFunctions.add(BinColumn.newInstance(i));
                        break;
                    case VARCHAR:
                        switch (fromTag) {
                            case BOOLEAN:
                                castFunctions.add(BooleanColumn.newInstance(i));
                                break;
                            case BYTE:
                                castFunctions.add(new CastByteToVarcharFunctionFactory.Func(ByteColumn.newInstance(i)));
                                break;
                            case SHORT:
                                castFunctions.add(new CastShortToVarcharFunctionFactory.Func(ShortColumn.newInstance(i)));
                                break;
                            case CHAR:
                                // CharFunction has built-in cast to varchar
                                castFunctions.add(new CharColumn(i));
                                break;
                            case INT:
                                castFunctions.add(new CastIntToVarcharFunctionFactory.Func(IntColumn.newInstance(i)));
                                break;
                            case LONG:
                                castFunctions.add(new CastLongToVarcharFunctionFactory.Func(LongColumn.newInstance(i)));
                                break;
                            case DATE:
                                castFunctions.add(new CastDateToVarcharFunctionFactory.Func(DateColumn.newInstance(i)));
                                break;
                            case TIMESTAMP:
                                castFunctions.add(new CastTimestampToVarcharFunctionFactory.Func(TimestampColumn.newInstance(i, fromType), fromType));
                                break;
                            case FLOAT:
                                castFunctions.add(new CastFloatToVarcharFunctionFactory.Func(
                                        FloatColumn.newInstance(i)
                                ));
                                break;
                            case DOUBLE:
                                castFunctions.add(new CastDoubleToVarcharFunctionFactory.Func(
                                        DoubleColumn.newInstance(i)
                                ));
                                break;
                            case STRING:
                                // StrFunction has built-in cast to varchar
                                castFunctions.add(new StrColumn(i));
                                break;
                            case VARCHAR:
                                castFunctions.add(new VarcharColumn(i));
                                break;
                            case UUID:
                                castFunctions.add(new CastUuidToVarcharFunctionFactory.Func(UuidColumn.newInstance(i)));
                                break;
                            case IPv4:
                                castFunctions.add(new CastIPv4ToVarcharFunctionFactory.Func(IPv4Column.newInstance(i)));
                                break;
                            case SYMBOL:
                                castFunctions.add(
                                        new CastSymbolToVarcharFunctionFactory.Func(
                                                new SymbolColumn(i, castFromMetadata.isSymbolTableStatic(i))
                                        )
                                );
                                break;
                            case LONG256:
                                castFunctions.add(
                                        new CastLong256ToVarcharFunctionFactory.Func(
                                                Long256Column.newInstance(i)
                                        )
                                );
                                break;
                            case GEOBYTE:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.getGeoByteToVarcharCastFunction(
                                                GeoByteColumn.newInstance(i, fromType),
                                                getGeoHashBits(fromType)
                                        )
                                );
                                break;
                            case GEOSHORT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.getGeoShortToVarcharCastFunction(
                                                GeoShortColumn.newInstance(i, fromType),
                                                getGeoHashBits(castFromMetadata.getColumnType(i))
                                        )
                                );
                                break;
                            case GEOINT:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.getGeoIntToVarcharCastFunction(
                                                GeoIntColumn.newInstance(i, fromType),
                                                getGeoHashBits(castFromMetadata.getColumnType(i))
                                        )
                                );
                                break;
                            case GEOLONG:
                                castFunctions.add(
                                        CastGeoHashToGeoHashFunctionFactory.getGeoLongToVarcharCastFunction(
                                                GeoLongColumn.newInstance(i, fromType),
                                                getGeoHashBits(castFromMetadata.getColumnType(i))
                                        )
                                );
                                break;
                            case BINARY:
                                throw SqlException.unsupportedCast(
                                        modelPosition,
                                        castFromMetadata.getColumnName(i),
                                        fromType,
                                        toType
                                );
                            case ARRAY:
                                int arrayType = decodeArrayElementType(fromType);
                                if (arrayType != DOUBLE) {
                                    throw SqlException.unsupportedCast(
                                            modelPosition,
                                            castFromMetadata.getColumnName(i),
                                            fromType,
                                            toType
                                    );
                                }
                                castFunctions.add(new CastDoubleArrayToVarcharFunctionFactory.Func(ArrayColumn.newInstance(i, fromType)));
                                break;
                            default:
                                assert false;
                        }
                        break;
                    case INTERVAL:
                        castFunctions.add(IntervalColumn.newInstance(i, toType));
                        break;
                    case ARRAY:
                        switch (fromTag) {
                            case ARRAY:
                                assert decodeArrayElementType(fromType) == DOUBLE;
                                assert decodeArrayElementType(toType) == DOUBLE;
                                final int fromDims = decodeWeakArrayDimensionality(fromType);
                                final int toDims = decodeWeakArrayDimensionality(toType);
                                if (toDims == -1) {
                                    throw SqlException.$(modelPosition, "cast to array bind variable type is not supported [column=")
                                            .put(castFromMetadata.getColumnName(i)).put(']');
                                }
                                if (fromDims == toDims) {
                                    castFunctions.add(ArrayColumn.newInstance(i, fromType));
                                } else {
                                    if (fromDims > toDims) {
                                        throw SqlException.$(modelPosition, "array cast to lower dimensionality is not supported [column=")
                                                .put(castFromMetadata.getColumnName(i)).put(']');
                                    }
                                    assert fromDims != -1 : "getUnionCastType() rejects arrays of unknown dimensionality";
                                    castFunctions.add(new CastDoubleArrayToDoubleArrayFunctionFactory.Func(ArrayColumn.newInstance(i, fromType), toType, toDims - fromDims));
                                }
                                break;
                            case DOUBLE:
                                assert decodeArrayElementType(toType) == DOUBLE;
                                final int dims = decodeWeakArrayDimensionality(toType);
                                if (dims == -1) {
                                    throw SqlException
                                            .$(modelPosition, "cast to array bind variable type is not supported [column=").put(castFromMetadata.getColumnName(i))
                                            .put(']');
                                }
                                castFunctions.add(new CastDoubleToDoubleArray.Func(DoubleColumn.newInstance(i), toType));
                                break;
                            default:
                                assert false;
                        }
                        break;
                    default:
                        assert false;
                }
            }
        }
        return castFunctions;
    }

    private RecordCursorFactory generateFill(IQueryModel model, RecordCursorFactory groupByFactory, SqlExecutionContext executionContext) throws SqlException {
        return generateFill(model, groupByFactory, executionContext, null);
    }

    private RecordCursorFactory generateFill(IQueryModel model, RecordCursorFactory groupByFactory, SqlExecutionContext executionContext, IntList fillKeyColumnPositions) throws SqlException {
        final boolean isGroupingSetsFill = fillKeyColumnPositions != null;
        // locate fill
        IQueryModel curr = model;

        while (curr != null && curr.getFillStride() == null) {
            curr = curr.getNestedModel();
        }

        if (curr == null || curr.getFillStride() == null) {
            return groupByFactory;
        }

        ObjList<Function> fillValues = null;
        ObjList<Function> constantFills = null;
        final ExpressionNode fillFrom = curr.getFillFrom();
        final ExpressionNode fillTo = curr.getFillTo();
        final ExpressionNode fillStride = curr.getFillStride();
        ObjList<ExpressionNode> fillValuesExprs = curr.getFillValues();
        Function fillFromFunc = null;
        Function fillToFunc = null;
        Function offsetFunc = null;
        Function tzFunc = null;

        try {
            if (fillValuesExprs == null) {
                throw SqlException.$(-1, "fill values were null");
            }

            // FILL(NONE) is incompatible with per-aggregate fill values. The
            // optimizer accepts multi-element fill lists, so reject FILL(NONE, 1)
            // here rather than silently dropping the trailing values.
            if (fillValuesExprs.size() > 1) {
                for (int i = 0, n = fillValuesExprs.size(); i < n; i++) {
                    final ExpressionNode e = fillValuesExprs.getQuick(i);
                    if (isNoneKeyword(e.token)) {
                        throw SqlException.$(e.position, "FILL(NONE) cannot be combined with other fill values");
                    }
                }
            }

            // This group-by owns the fill when its output carries the bucket key node
            // that SqlOptimiser.rewriteSampleBy recorded on the model holding the fill
            // parameters. An outer GROUP BY over a SAMPLE BY ... FILL sub-query reaches
            // the inner fill through the walk above but never carries that node, so it
            // must not stack the inner fill on its own output. The owner may sit several
            // models above the fill: LateralJoinRewriter's LATEST ON fallback inserts a
            // filter model and a window model in between, which leaves the group-by's
            // sampleByFill list empty (rewriteSelectClause0 re-exposes only a fill held
            // by the immediate base model), so that list cannot decide ownership. A
            // non-empty list without the node means an optimizer path dropped or
            // rebuilt the node: fail loudly under -ea, and without -ea skip the fill
            // rather than guess a column. That assertion reaches only the shape where
            // rewriteSelectClause0 re-exposed the list; under the LATERAL fallback the
            // list is empty by construction, so a rebuilt node there skips the fill
            // silently and LateralJoinTest's LATEST ON fill tests are the net. The
            // check runs after the FILL(NONE) validation so that an all-NONE list,
            // which carries no signal, still fails that validation as before.
            final RecordMetadata baseMeta = groupByFactory.getMetadata();
            final int timestampIndex = findFillBucketIndex(model, baseMeta, curr);
            if (timestampIndex < 0) {
                assert model.getSampleByFill().size() == 0 : "fill bucket key node not found on the group-by output";
                return groupByFactory;
            }

            fillValues = new ObjList<>(fillValuesExprs.size());

            ExpressionNode expr;
            for (int i = 0, n = fillValuesExprs.size(); i < n; i++) {
                expr = fillValuesExprs.getQuick(i);
                if (isNoneKeyword(expr.token)) {
                    final Throwable cleanupFailure = Misc.freeObjListBestEffort(null, fillValues);
                    fillValues = null;
                    CairoException.rethrowCleanupFailure(cleanupFailure);
                    return groupByFactory;
                }
                if (isGroupingSetsFill && (isPrevKeyword(expr.token) || isLinearKeyword(expr.token))) {
                    throw SqlException.$(expr.position, "FILL(PREV) and FILL(LINEAR) are not supported with ROLLUP, CUBE, or GROUPING SETS");
                }
                // LINEAR is unsupported on the fast path. SqlOptimiser.hasLinearFill
                // routes LINEAR-bearing fills to the legacy SAMPLE BY path; reaching
                // here would silently degrade to PREV-like output.
                assert !isLinearKeyword(expr.token)
                        : "LINEAR fill reached generateFill: SqlOptimiser.hasLinearFill gate must keep these on the legacy SAMPLE BY path";
                if (isPrevKeyword(expr.token)) {
                    // PREV is a keyword, not a function -- placeholder.
                    fillValues.add(NullConstant.NULL);
                    continue;
                }
                final Function fillValueFunc = functionParser.parseFunction(expr, EmptyRecordMetadata.INSTANCE, executionContext);
                fillValues.add(fillValueFunc);
            }

            if (fillValues.size() == 0 || (fillValues.size() == 1 && isNoneKeyword(fillValues.getQuick(0).getName()))) {
                final Throwable cleanupFailure = Misc.freeObjListBestEffort(null, fillValues);
                fillValues = null;
                CairoException.rethrowCleanupFailure(cleanupFailure);
                return groupByFactory;
            }

            int timestampType = baseMeta.getColumnType(timestampIndex);
            TimestampDriver driver = getTimestampDriver(timestampType);
            fillFromFunc = driver.getTimestampConstantNull();
            fillToFunc = driver.getTimestampConstantNull();
            if (fillFrom != null) {
                fillFromFunc = functionParser.parseFunction(fillFrom, EmptyRecordMetadata.INSTANCE, executionContext);
                coerceRuntimeConstantType(fillFromFunc, timestampType, executionContext, "from lower bound must be a constant expression convertible to a TIMESTAMP", fillFrom.position);
            }

            if (fillTo != null) {
                fillToFunc = functionParser.parseFunction(fillTo, EmptyRecordMetadata.INSTANCE, executionContext);
                coerceRuntimeConstantType(fillToFunc, timestampType, executionContext, "to upper bound must be a constant expression convertible to a TIMESTAMP", fillTo.position);
            }

            int samplingIntervalEnd = CommonUtils.findPositiveIntervalEndIndex(fillStride.token, fillStride.position, "sample");
            long samplingInterval = CommonUtils.parsePositiveInterval(fillStride.token, samplingIntervalEnd, fillStride.position, "sample", Numbers.INT_NULL, ' ');
            assert samplingInterval > 0;
            assert samplingIntervalEnd < fillStride.token.length();
            char samplingIntervalUnit = fillStride.token.charAt(samplingIntervalEnd);
            TimestampSamplerFactory.validateStride(timestampType, samplingInterval, samplingIntervalUnit, fillStride.position);
            TimestampSampler timestampSampler = LegacySimpleTimestampSampler.of(TimestampSamplerFactory.getInstance(driver, samplingInterval, samplingIntervalUnit, fillStride.position));
            // For day-or-larger stride with non-UTC TIME ZONE, the cursor wraps the
            // uniform-UTC sampler with a TimezoneFloorTimestampSampler at of() time
            // so the fill grid mirrors the GROUP BY grid across DST. Wrapping is
            // deferred to of() because TIME ZONE may be a runtime-constant bind
            // variable that AbstractSampleByCursor re-evaluates per cursor open.
            // SqlOptimiser.rewriteSampleBy only sets fillTimezoneName here; sub-day
            // strides use to_utc(FROM, tz) and stay uniform-UTC.
            final ExpressionNode fillTimezoneNode = curr.getFillTimezoneName();
            int tzFuncPos = 0;
            if (fillTimezoneNode != null) {
                tzFunc = functionParser.parseFunction(fillTimezoneNode, EmptyRecordMetadata.INSTANCE, executionContext);
                tzFuncPos = fillTimezoneNode.position;
                coerceRuntimeConstantType(tzFunc, STRING, executionContext,
                        "TIME ZONE must be a constant expression of STRING or CHAR type",
                        tzFuncPos);
            }

            int offsetFuncPos = 0;
            final ExpressionNode fillOffsetNode = curr.getFillOffset();
            if (fillOffsetNode != null) {
                offsetFunc = functionParser.parseFunction(fillOffsetNode, EmptyRecordMetadata.INSTANCE, executionContext);
                offsetFuncPos = fillOffsetNode.position;
                // Constant or runtime-constant STRING, matching the legacy SAMPLE BY
                // offset path. The cursor evaluates getStrA(null) once per of() call.
                coerceRuntimeConstantType(offsetFunc, STRING, executionContext,
                        "offset must be a constant expression of STRING or CHAR type",
                        offsetFuncPos);
            } else {
                offsetFunc = StrConstant.NULL;
            }

            final RecordMetadata groupByMetadata = groupByFactory.getMetadata();
            final int columnCount = groupByMetadata.getColumnCount();
            final IntList fillModes = new IntList(columnCount);
            constantFills = new ObjList<>(columnCount);
            final IntHashSet forcedFillKeyColumns = new IntHashSet();
            if (fillKeyColumnPositions != null) {
                for (int i = 0, n = fillKeyColumnPositions.size(); i < n; i++) {
                    forcedFillKeyColumns.add(fillKeyColumnPositions.getQuick(i));
                }
            }

            final ObjList<QueryColumn> bottomUpCols = model.getBottomUpColumns();

            // SqlOptimiser.propagateTopDownColumns0 may reorder factory metadata
            // away from user SELECT order, so positional assignment of fill values
            // would land on the wrong aggregate. Build a factory-index -> user-fill-list
            // index map by walking bottomUpCols in user order. Shared by the bare
            // FILL(PREV) branch and the per-column branch below.
            final IntList factoryColToUserFillIdx = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                factoryColToUserFillIdx.add(-1);
            }
            int userFillIdx = 0;
            for (int i = 0, n = bottomUpCols.size(); i < n; i++) {
                final QueryColumn qc = bottomUpCols.getQuick(i);
                final CharSequence qcAlias = qc.getAlias();
                final int factoryIdx = qcAlias != null
                        ? SqlUtil.getColumnIndexQuiet(groupByMetadata, qcAlias)
                        : -1;
                if (factoryIdx >= 0 && forcedFillKeyColumns.contains(factoryIdx)) {
                    continue;
                }
                // Key columns (LITERAL) and the timestamp column (timestamp_floor)
                // do NOT consume a fill-value index.
                final ExpressionNode ast = qc.getAst();
                if (ast.type == ExpressionNode.LITERAL) {
                    continue;
                }
                if (SqlUtil.isTimestampFloorFunction(ast)) {
                    continue;
                }
                // GROUPING() and GROUPING_ID() are fill keys, never fill values. The AST
                // decides it, because a column an outer query pruned has no factory index.
                if (isGroupingSetsFill && isGroupingFunctionNode(ast)) {
                    continue;
                }
                // Non-aggregate FUNCTION/OPERATION used as a grouping key (e.g.
                // interval(lo, hi), concat(a, b), cast(x AS STRING), a || b).
                if ((ast.type == ExpressionNode.FUNCTION || ast.type == ExpressionNode.OPERATION)
                        && !functionParser.getFunctionFactoryCache().isGroupBy(ast.token)) {
                    assert qc.getAlias() != null
                            && SqlUtil.getColumnIndexQuiet(groupByMetadata, qc.getAlias()) >= 0
                            && SqlUtil.getColumnIndexQuiet(groupByMetadata, qc.getAlias()) != timestampIndex
                            : "generateFill: non-aggregate FUNCTION/OPERATION in bottomUpCols must resolve to a non-timestamp factory key";
                    continue;
                }
                assert ast.type == ExpressionNode.FUNCTION
                        && functionParser.getFunctionFactoryCache().isGroupBy(ast.token)
                        : "generateFill aggregate arm: expected aggregate FUNCTION, got type=" + ast.type + " token=" + ast.token;
                // Aggregate column. Always advances userFillIdx so subsequent aggregates
                // land on the correct slot, even when outer projection drops this column.
                if (qcAlias != null) {
                    if (factoryIdx >= 0 && factoryIdx != timestampIndex) {
                        factoryColToUserFillIdx.setQuick(factoryIdx, userFillIdx);
                    }
                }
                userFillIdx++;
            }

            // Number of fill values the user must provide in per-column mode --
            // counted in user order from bottomUpCols, not from factory metadata.
            final int aggNonKeyCount = userFillIdx;

            if (fillValuesExprs.size() == 1
                    && isPrevKeyword(fillValuesExprs.getQuick(0).token)
                    && fillValuesExprs.getQuick(0).type == ExpressionNode.LITERAL) {
                // Bare FILL(PREV): -1 in the user-fill-idx map means key/timestamp
                // (FILL_KEY); >= 0 means aggregate (FILL_PREV_SELF). Grouping sets
                // reject FILL(PREV) above, so no column is a forced fill key here.
                assert forcedFillKeyColumns.size() == 0;
                for (int col = 0; col < columnCount; col++) {
                    if (col == timestampIndex) {
                        fillModes.add(SampleByFillRecordCursorFactory.FILL_CONSTANT);
                        constantFills.add(NullConstant.NULL);
                    } else if (factoryColToUserFillIdx.getQuick(col) < 0) {
                        fillModes.add(SampleByFillRecordCursorFactory.FILL_KEY);
                        constantFills.add(NullConstant.NULL);
                    } else {
                        fillModes.add(SampleByFillRecordCursorFactory.FILL_PREV_SELF);
                        constantFills.add(NullConstant.NULL);
                    }
                }
            } else {
                // Per-column fill spec. The user must provide one value per non-key
                // aggregate unless the single value is broadcastable (bare PREV, NULL,
                // or a CONSTANT literal). Bare PREV parses as LITERAL, PREV(colX) as
                // FUNCTION; PREV(colX) cannot broadcast because the source is
                // column-specific and per-aggregate type validation would diverge.
                final boolean isBroadcastMode;
                if (fillValuesExprs.size() < aggNonKeyCount) {
                    final ExpressionNode only = fillValuesExprs.size() == 1 ? fillValuesExprs.getQuick(0) : null;
                    // Validate PREV(...) grammar first so the user sees the precise
                    // error instead of the count-mismatch fallback.
                    if (only != null && isPrevKeyword(only.token) && only.type != ExpressionNode.LITERAL) {
                        final boolean isPrevWithLiteralArg = only.type == ExpressionNode.FUNCTION
                                && only.paramCount == 1
                                && only.rhs != null
                                && only.rhs.type == ExpressionNode.LITERAL;
                        if (!isPrevWithLiteralArg) {
                            throw SqlException.$(only.position, "PREV argument must be a single column name");
                        }
                        throw SqlException.$(only.position,
                                        "FILL(PREV(").put(only.rhs.token).put(")) cannot be broadcast across aggregates; ")
                                .put("specify one fill value per aggregate");
                    }
                    // CONSTANT covers numeric, string, quoted-timestamp, and boolean
                    // literals. Casts, function calls, and bind variables stay
                    // non-broadcastable -- per-aggregate type coercion is out of scope.
                    final boolean isBareBroadcastable = only != null
                            && ((isPrevKeyword(only.token) && only.type == ExpressionNode.LITERAL)
                            || isNullKeyword(only.token)
                            || only.type == ExpressionNode.CONSTANT);
                    if (!isBareBroadcastable) {
                        throw SqlException.$(fillValuesExprs.getQuick(0).position, "not enough fill values");
                    }
                    isBroadcastMode = true;
                    // Re-parse the CONSTANT once per slot so each aggregate owns a
                    // distinct Function -- required for the null-then-free cleanup
                    // at the per-column transfer below. NULL and bare PREV broadcast
                    // never read fillValues[fillIdx], so they need no pre-expansion.
                    if (only.type == ExpressionNode.CONSTANT) {
                        // Pre-grow so add() below cannot OOM mid-parse and strand a
                        // Function outside fillValues. Matters only when
                        // aggNonKeyCount > DEFAULT_ARRAY_SIZE (16).
                        fillValues.checkCapacity(aggNonKeyCount);
                        for (int i = 1; i < aggNonKeyCount; i++) {
                            fillValues.add(functionParser.parseFunction(only, EmptyRecordMetadata.INSTANCE, executionContext));
                        }
                    }
                } else {
                    isBroadcastMode = false;
                }

                // Track which ExpressionNode set each column's fill mode so the
                // chain-rejection error can point at the offending PREV(...).
                final ObjList<ExpressionNode> perColFillNodes = new ObjList<>(columnCount);
                for (int i = 0; i < columnCount; i++) {
                    perColFillNodes.add(null);
                }

                for (int col = 0; col < columnCount; col++) {
                    if (col == timestampIndex) {
                        fillModes.add(SampleByFillRecordCursorFactory.FILL_CONSTANT);
                        constantFills.add(NullConstant.NULL);
                        continue;
                    }
                    if (forcedFillKeyColumns.contains(col)) {
                        fillModes.add(SampleByFillRecordCursorFactory.FILL_KEY);
                        constantFills.add(NullConstant.NULL);
                        continue;
                    }
                    final int fillIdx = factoryColToUserFillIdx.getQuick(col);
                    if (fillIdx < 0) {
                        // -1: bottomUpCols entry was a LITERAL (key column), or
                        // alias missing -- default to FILL_KEY.
                        fillModes.add(SampleByFillRecordCursorFactory.FILL_KEY);
                        constantFills.add(NullConstant.NULL);
                        continue;
                    }
                    // In per-column mode aggNonKeyCount <= fillValuesExprs.size()
                    // guarantees fillIdx is in range; broadcast mode reads slot 0.
                    final ExpressionNode fillExpr = fillValuesExprs.getQuick(isBroadcastMode ? 0 : fillIdx);
                    if (isPrevKeyword(fillExpr.token)) {
                        boolean isBarePrev = fillExpr.type == ExpressionNode.LITERAL;
                        boolean isPrevWithLiteralArg = fillExpr.type == ExpressionNode.FUNCTION
                                && fillExpr.paramCount == 1
                                && fillExpr.rhs != null
                                && fillExpr.rhs.type == ExpressionNode.LITERAL;
                        if (!isBarePrev && !isPrevWithLiteralArg) {
                            throw SqlException.$(fillExpr.position, "PREV argument must be a single column name");
                        }
                        if (isPrevWithLiteralArg) {
                            CharSequence srcAlias = fillExpr.rhs.token;
                            int srcColIdx = SqlUtil.getColumnIndexQuiet(groupByMetadata, srcAlias);
                            if (srcColIdx < 0) {
                                throw SqlException.$(fillExpr.rhs.position,
                                        "PREV(col): column not found in output: ").put(srcAlias);
                            }
                            if (srcColIdx == timestampIndex) {
                                throw SqlException.$(fillExpr.rhs.position,
                                        "PREV cannot reference the designated timestamp column");
                            }
                            if (srcColIdx == col) {
                                // PREV(self) is bare PREV; normalize to avoid a dead snapshot slot.
                                fillModes.add(SampleByFillRecordCursorFactory.FILL_PREV_SELF);
                                constantFills.add(NullConstant.NULL);
                                continue;
                            }
                            // DECIMAL (precision/scale), GEOHASH (bit width), ARRAY
                            // (element type + dims), TIMESTAMP and INTERVAL (unit)
                            // encode subtype info in the high bits, so they require
                            // full-int equality. Other types match by tag.
                            final int targetType = groupByMetadata.getColumnType(col);
                            final int sourceType = groupByMetadata.getColumnType(srcColIdx);
                            final short targetTag = ColumnType.tagOf(targetType);
                            final short sourceTag = ColumnType.tagOf(sourceType);
                            // SYMBOL columns carry a per-column symbol table, so
                            // getInt(target) + getSymbolTable(target) would resolve
                            // inconsistently against a different source column.
                            // Bare FILL(PREV) keeps self-prev semantics and is safe.
                            if (targetTag == ColumnType.SYMBOL || sourceTag == ColumnType.SYMBOL) {
                                throw SqlException.$(fillExpr.rhs.position,
                                                "FILL(PREV(").put(srcAlias).put(")) is not supported on SYMBOL columns; ")
                                        .put("use bare FILL(PREV) instead");
                            }
                            final boolean needsExactTypeMatch =
                                    ColumnType.isDecimal(targetType)
                                            || ColumnType.isGeoHash(targetType)
                                            || targetTag == ColumnType.ARRAY
                                            || targetTag == ColumnType.TIMESTAMP
                                            || targetTag == ColumnType.INTERVAL;
                            final boolean isTypeCompatible = needsExactTypeMatch
                                    ? targetType == sourceType
                                    : targetTag == sourceTag;
                            if (!isTypeCompatible) {
                                throw SqlException.$(fillExpr.rhs.position,
                                                "FILL(PREV(").put(srcAlias).put(")): source type ")
                                        .put(ColumnType.nameOf(sourceType))
                                        .put(" cannot fill target column of type ")
                                        .put(ColumnType.nameOf(targetType));
                            }
                            fillModes.add(srcColIdx);
                            perColFillNodes.setQuick(col, fillExpr);
                        } else {
                            fillModes.add(SampleByFillRecordCursorFactory.FILL_PREV_SELF);
                        }
                        constantFills.add(NullConstant.NULL);
                    } else if (isNullKeyword(fillExpr.token)) {
                        final int targetColType = groupByMetadata.getColumnType(col);
                        final short targetTag = ColumnType.tagOf(targetColType);
                        if (targetTag == ColumnType.BOOLEAN || targetTag == ColumnType.CHAR) {
                            throw SqlException.$(fillExpr.position,
                                            "fill value of type NULL cannot fill column of type ")
                                    .put(ColumnType.nameOf(targetColType));
                        }
                        fillModes.add(SampleByFillRecordCursorFactory.FILL_CONSTANT);
                        constantFills.add(NullConstant.NULL);
                    } else {
                        // Reachable only in non-broadcast mode (NULL/bare PREV
                        // handled above), so fillIdx is in range.
                        final int targetColType = groupByMetadata.getColumnType(col);
                        if (ColumnType.isTimestamp(targetColType)) {
                            // functionParser produces TIMESTAMP_NANO for any string
                            // literal, which drifts by 1000x against a MICRO target.
                            // Re-parse with the target driver to keep units correct,
                            // mirroring SampleByFillValueRecordCursorFactory's path.
                            if (!Chars.isQuoted(fillExpr.token)) {
                                throw SqlException.position(fillExpr.position)
                                        .put("Invalid fill value: '").put(fillExpr.token)
                                        .put("'. Timestamp fill value must be in quotes. Example: '2019-01-01T00:00:00.000Z'");
                            }
                            final TimestampDriver targetDriver = ColumnType.getTimestampDriver(targetColType);
                            try {
                                final long parsed = targetDriver.parseQuotedLiteral(fillExpr.token);
                                // Null-then-free: if Misc.free's close() throws, the
                                // outer catch must not double-close the same instance.
                                Function staleFunc = fillValues.getQuick(fillIdx);
                                fillValues.setQuick(fillIdx, null);
                                Misc.free(staleFunc);
                                fillValues.setQuick(fillIdx, TimestampConstant.newInstance(parsed, targetColType));
                            } catch (NumericException e) {
                                throw SqlException.position(fillExpr.position)
                                        .put("invalid fill value: ").put(fillExpr.token);
                            }
                        } else {
                            // Reject non-deterministic functions like rnd_double() and bind
                            // variables -- a fill value must yield the same result on every
                            // read. isNonDeterministic is preferred over coerceRuntimeConstantType,
                            // which would also require isConstant/isRuntimeConstant and reject
                            // valid cast(literal) wrappers.
                            final Function fillFunc = fillValues.getQuick(fillIdx);
                            if (fillFunc.isNonDeterministic()) {
                                throw SqlException.$(fillExpr.position,
                                        "fill value must be a constant expression");
                            }
                            final int fillType = fillFunc.getType();
                            if (!ColumnType.isConvertibleFrom(fillType, targetColType)) {
                                throw fillTypeMismatch(fillExpr.position, fillType, targetColType);
                            }
                            // FillRecord reads the fill value through the target column's getter,
                            // which handles a numeric widening. A text getter parses on every read
                            // and would fail mid-result on bad input, so text always converts.
                            final boolean isReadableAsIs = ColumnType.isBuiltInWideningCast(fillType, targetColType)
                                    && !isTextType(fillType);
                            if (fillType != targetColType && !isReadableAsIs) {
                                Function converted;
                                try {
                                    // Wraps INT -> DECIMAL and similar pairs that have a cast factory;
                                    // folds the result when the fill value is a constant.
                                    converted = functionParser.createImplicitCast(fillExpr.position, fillFunc, targetColType);
                                    // STRING, VARCHAR and SYMBOL columns read any text source as it is.
                                    if (converted == null
                                            && !ColumnType.isVarcharOrString(targetColType)
                                            && !ColumnType.isSymbol(targetColType)) {
                                        if (!fillFunc.isConstant()) {
                                            throw SqlException.$(fillExpr.position,
                                                    "fill value must be a constant expression");
                                        }
                                        converted = foldFillConstant(fillFunc, fillType, targetColType);
                                        if (converted == null) {
                                            throw fillTypeMismatch(fillExpr.position, fillType, targetColType);
                                        }
                                        fillValues.setQuick(fillIdx, null);
                                        Misc.free(fillFunc);
                                    }
                                } catch (ImplicitCastException e) {
                                    throw SqlException.$(fillExpr.position, e.getFlyweightMessage());
                                }
                                if (converted != null) {
                                    fillValues.setQuick(fillIdx, converted);
                                }
                            }
                        }
                        fillModes.add(SampleByFillRecordCursorFactory.FILL_CONSTANT);
                        // add() before setQuick(null): if the array grow OOMs,
                        // the function is still in fillValues for the outer catch.
                        final Function constFn = fillValues.getQuick(fillIdx);
                        constantFills.add(constFn);
                        fillValues.setQuick(fillIdx, null);
                    }
                }
                // Reject cross-column PREV whose source is itself synthesized on gaps:
                //   - source is another cross-column PREV (mode >= 0): chain.
                //   - source is FILL_CONSTANT: PREV reads the base cursor's last real
                //     value, diverging from the constant the prior bucket displayed.
                // FILL_KEY and FILL_PREV_SELF are accepted because both stay
                // consistent with the base-cursor read.
                for (int col = 0; col < columnCount; col++) {
                    int mode = fillModes.getQuick(col);
                    if (mode < 0) {
                        continue;
                    }
                    int srcMode = fillModes.getQuick(mode);
                    if (srcMode >= 0 || srcMode == SampleByFillRecordCursorFactory.FILL_CONSTANT) {
                        ExpressionNode offendingExpr = perColFillNodes.getQuick(col);
                        int pos = offendingExpr != null
                                ? offendingExpr.position
                                : fillValuesExprs.getQuick(0).position;
                        if (srcMode >= 0) {
                            throw SqlException.$(pos,
                                    "FILL(PREV) chains are not supported: source column is itself a cross-column PREV");
                        }
                        throw SqlException.$(pos,
                                "FILL(PREV) cannot reference a column that is itself filled with a constant");
                    }
                }
            }

            final IntList keyColIndices = new IntList();
            for (int col = 0; col < columnCount; col++) {
                if (fillModes.getQuick(col) == SampleByFillRecordCursorFactory.FILL_KEY) {
                    keyColIndices.add(col);
                }
            }

            // SYMBOL columns are stored as INT in the keysMap.
            final ArrayColumnTypes mapKeyTypes = new ArrayColumnTypes();
            for (int i = 0, n = keyColIndices.size(); i < n; i++) {
                int col = keyColIndices.getQuick(i);
                int colType = groupByMetadata.getColumnType(col);
                if (ColumnType.tagOf(colType) == ColumnType.SYMBOL) {
                    mapKeyTypes.add(ColumnType.INT);
                } else {
                    mapKeyTypes.add(colType);
                }
            }

            // populateMapValueTypes owns the fixed-width value header layout so
            // slot indices stay in sync with the cursor's constants.
            final ArrayColumnTypes mapValueTypes = new ArrayColumnTypes();
            SampleByFillRecordCursorFactory.populateMapValueTypes(mapValueTypes);

            // Cached prev-value slots, allocated per unique non-key FILL_PREV
            // source col with slot-eligible type:
            // - fixedPrevSrcCols[i]  = source col index for slot i
            // - fixedPrevTypeTags[i] = source type tag (SYMBOL kept as SYMBOL so
            //                          the cursor resolves via getSymbolTable)
            // - prevValueSlot[outputCol] = slot index, or -1 if ineligible
            // - needsPrevPositioning = some FILL_PREV col still needs prevRecord
            //                          positioned via recordAt (variable-width
            //                          or multi-slot wide types).
            final IntList fixedPrevSrcCols = new IntList();
            final IntList fixedPrevTypeTags = new IntList();
            final IntList prevValueSlot = new IntList(columnCount);
            for (int col = 0; col < columnCount; col++) {
                prevValueSlot.add(-1);
            }
            boolean needsPrevPositioning = false;
            // Cached fixed-size PREV slots live in the keysMap value section for
            // keyed queries and in a single SimpleMapValue for non-keyed queries
            // (allocated by the cursor when keysMap is null). The slot layout is
            // identical across both cases, so the cursor reads through a uniform
            // Record-typed prevCacheRecord regardless of mode.
            for (int col = 0; col < columnCount; col++) {
                int mode = fillModes.getQuick(col);
                if (mode != SampleByFillRecordCursorFactory.FILL_PREV_SELF && mode < 0) {
                    continue;
                }
                int srcCol = (mode == SampleByFillRecordCursorFactory.FILL_PREV_SELF) ? col : mode;
                // Source is a key column -- read goes through keysMapRecord directly.
                if (fillModes.getQuick(srcCol) == SampleByFillRecordCursorFactory.FILL_KEY) {
                    continue;
                }
                int srcType = groupByMetadata.getColumnType(srcCol);
                int srcTag = ColumnType.tagOf(srcType);
                // Multi-slot wide types and variable-width fall back to recordAt.
                if (!isFixedSizePrevSlotEligible(srcTag)) {
                    needsPrevPositioning = true;
                    continue;
                }
                // Deduplicate slots per source col.
                int slot = -1;
                for (int j = 0, n = fixedPrevSrcCols.size(); j < n; j++) {
                    if (fixedPrevSrcCols.getQuick(j) == srcCol) {
                        slot = mapValueTypes.getColumnCount() - fixedPrevSrcCols.size() + j;
                        break;
                    }
                }
                if (slot < 0) {
                    slot = mapValueTypes.getColumnCount();
                    fixedPrevSrcCols.add(srcCol);
                    fixedPrevTypeTags.add(srcTag);
                    mapValueTypes.add(srcTag == ColumnType.SYMBOL ? ColumnType.INT : srcType);
                }
                prevValueSlot.setQuick(col, slot);
            }

            RecordSink keySink = null;
            if (keyColIndices.size() > 0) {
                final ListColumnFilter keyColFilter = new ListColumnFilter();
                for (int i = 0, n = keyColIndices.size(); i < n; i++) {
                    keyColFilter.add(keyColIndices.getQuick(i) + 1); // 1-based
                }
                keySink = RecordSinkFactory.getInstance(
                        configuration, asm, groupByMetadata, keyColFilter
                );
            }

            // Maps every map column (values then keys) to the base SYMBOL col it
            // resolves against, or -1 if not a SYMBOL. Header slots and non-SYMBOL
            // slots are -1; SYMBOL prev-value slots and SYMBOL key columns carry
            // the source col index so MapRecord resolves via the right base column.
            final IntList symbolTableColIndices = new IntList();
            for (int i = 0, n = mapValueTypes.getColumnCount() - fixedPrevSrcCols.size(); i < n; i++) {
                symbolTableColIndices.add(-1); // header slots (KEY_INDEX, HAS_PREV, PREV_ROWID)
            }
            for (int i = 0, n = fixedPrevSrcCols.size(); i < n; i++) {
                if (fixedPrevTypeTags.getQuick(i) == ColumnType.SYMBOL) {
                    symbolTableColIndices.add(fixedPrevSrcCols.getQuick(i));
                } else {
                    symbolTableColIndices.add(-1);
                }
            }
            for (int i = 0, n = keyColIndices.size(); i < n; i++) {
                int col = keyColIndices.getQuick(i);
                if (ColumnType.tagOf(groupByMetadata.getColumnType(col)) == ColumnType.SYMBOL) {
                    symbolTableColIndices.add(col);
                } else {
                    symbolTableColIndices.add(-1);
                }
            }

            // Keyed fills cache forward-only input; non-keyed wide PREV values need recordAt.
            if (!isBaseTimestampAscending(groupByFactory, timestampIndex)
                    || (keyColIndices.size() == 0 && needsPrevPositioning)) {
                final RecordMetadata sortMetadata = groupByFactory.getMetadata();
                listColumnFilterA.clear();
                listColumnFilterA.add(timestampIndex + 1); // positive = ascending
                entityColumnFilter.of(sortMetadata.getColumnCount());
                int sortStrategy = configuration.getSampleByFillSortStrategy();
                if (!groupByFactory.recordCursorSupportsRandomAccess()) {
                    sortStrategy = switch (sortStrategy) {
                        case SampleBySortStrategy.LIGHT_ENCODED -> SampleBySortStrategy.FULL_ENCODED;
                        case SampleBySortStrategy.LIGHT_RECORDCHAIN -> SampleBySortStrategy.FULL_RECORDCHAIN;
                        default -> sortStrategy;
                    };
                }
                // Every sort factory's ctor catch cascades close() and frees `base`, so
                // the outer catch's Misc.free(groupByFactory) would double-free unless we
                // null first. Risky-arg calls (newInstance, RecordSinkFactory.getInstance,
                // copy, configuration reads) run BEFORE the null so the outer catch still
                // owns base on their failure.
                switch (sortStrategy) {
                    case SampleBySortStrategy.LIGHT_ENCODED -> {
                        assert SortKeyEncoder.isSupported(sortMetadata, listColumnFilterA)
                                && groupByFactory.recordCursorSupportsRandomAccess();
                        final ListColumnFilter filterCopy = listColumnFilterA.copy();
                        final RecordCursorFactory base = groupByFactory;
                        groupByFactory = null;
                        groupByFactory = new EncodedSortLightRecordCursorFactory(
                                configuration,
                                sortMetadata,
                                base,
                                filterCopy
                        );
                    }
                    case SampleBySortStrategy.FULL_ENCODED -> {
                        assert SortKeyEncoder.isSupported(sortMetadata, listColumnFilterA);
                        final RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, sortMetadata, entityColumnFilter);
                        final ListColumnFilter filterCopy = listColumnFilterA.copy();
                        final long valueMaxBytes = configuration.getSqlSortValueMaxBytes();
                        final RecordCursorFactory base = groupByFactory;
                        groupByFactory = null;
                        groupByFactory = new EncodedSortRecordCursorFactory(
                                configuration,
                                sortMetadata,
                                base,
                                recordSink,
                                filterCopy,
                                valueMaxBytes
                        );
                    }
                    case SampleBySortStrategy.LIGHT_RECORDCHAIN -> {
                        assert groupByFactory.recordCursorSupportsRandomAccess();
                        final RecordComparator comparator = recordComparatorCompiler.newInstance(sortMetadata, listColumnFilterA);
                        final ListColumnFilter filterCopy = listColumnFilterA.copy();
                        final RecordCursorFactory base = groupByFactory;
                        groupByFactory = null;
                        groupByFactory = new SortedLightRecordCursorFactory(
                                configuration,
                                sortMetadata,
                                base,
                                comparator,
                                filterCopy
                        );
                    }
                    case SampleBySortStrategy.FULL_RECORDCHAIN -> {
                        final RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, sortMetadata, entityColumnFilter);
                        final RecordComparator comparator = recordComparatorCompiler.newInstance(sortMetadata, listColumnFilterA);
                        final ListColumnFilter filterCopy = listColumnFilterA.copy();
                        final long valueMaxBytes = configuration.getSqlSortValueMaxBytes();
                        final RecordCursorFactory base = groupByFactory;
                        groupByFactory = null;
                        groupByFactory = new SortedRecordCursorFactory(
                                configuration,
                                sortMetadata,
                                base,
                                recordSink,
                                comparator,
                                filterCopy,
                                valueMaxBytes
                        );
                    }
                    default -> throw new IllegalStateException("unknown sample-by fill sort strategy: "
                            + SampleBySortStrategy.toString(sortStrategy));
                }
            }

            final GenericRecordMetadata fillMetadata = GenericRecordMetadata.copyOfNew(groupByFactory.getMetadata());
            fillMetadata.setTimestampIndex(timestampIndex);

            // Transferred slots were nulled in the per-column branch; this frees
            // any residual non-transferred fill functions. Detach each slot before
            // close so the outer rollback cannot retry a function whose close throws.
            final Throwable cleanupFailure = Misc.freeObjListBestEffort(null, fillValues);
            fillValues = null;
            CairoException.rethrowCleanupFailure(cleanupFailure);
            return new SampleByFillRecordCursorFactory(
                    asm,
                    configuration,
                    fillMetadata,
                    groupByFactory,
                    fillFromFunc,
                    fillToFunc,
                    fillTo != null ? fillTo.position : 0,
                    samplingInterval,
                    samplingIntervalUnit,
                    timestampSampler,
                    fillModes,
                    constantFills,
                    timestampIndex,
                    timestampType,
                    keySink,
                    mapKeyTypes,
                    mapValueTypes,
                    keyColIndices,
                    symbolTableColIndices,
                    offsetFunc,
                    offsetFuncPos,
                    tzFunc,
                    tzFuncPos,
                    fixedPrevSrcCols,
                    fixedPrevTypeTags,
                    prevValueSlot,
                    needsPrevPositioning
            );
        } catch (Throwable e) {
            Misc.freeObjList(fillValues, e);
            Misc.freeObjList(constantFills, e);
            final Function fillFromFuncToFree = fillFromFunc;
            Misc.free(fillFromFuncToFree, e);
            final Function fillToFuncToFree = fillToFunc;
            Misc.free(fillToFuncToFree, e);
            final Function offsetFuncToFree = offsetFunc;
            Misc.free(offsetFuncToFree, e);
            final Function tzFuncToFree = tzFunc;
            Misc.free(tzFuncToFree, e);
            final RecordCursorFactory groupByFactoryToFree = groupByFactory;
            Misc.free(groupByFactoryToFree, e);
            throw e;
        }
    }

    private RecordCursorFactory generateFilter(RecordCursorFactory factory, IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode where = model.getWhereClause();
        if (where == null) {
            return factory;
        }
        // Keep-flag filter fusion: when the desugared SUBSAMPLE shape produces exactly
        //   WHERE <keepBool>  over a CachedWindowLight whose sole window function is a row-selecting
        // keep flag and <keepBool> is exactly that function's BOOLEAN output column, run a fused
        // cursor that emits only the kept rows - no per-row boolean materialization, no Filter pass.
        if (tryFuseKeepFlagFilter(factory, where, model)) {
            return factory;
        }
        return generateFilter0(factory, model, executionContext);
    }

    // Conservative pattern match for the single-keep-flag fusion. Fuses ONLY when:
    //  - the WHERE clause is exactly one column literal (no AND/OR/other terms),
    //  - the input factory is a CachedWindowLightRecordCursorFactory with EXACTLY one window
    //    function and that function is the desugared SUBSAMPLE keep flag - both row-selecting
    //    (WindowFunction.isRowSelecting()) AND marked internal (isSubsampleKeepFlag), enforced by
    //    getSingleRowSelectingFunction(),
    //  - the literal resolves to that function's own BOOLEAN output column (not a base column).
    // Anything else (multiple window fns, extra filter terms, the boolean referenced elsewhere, a
    // non-row-selecting fn, an UNMARKED hand-written row-selecting keep boolean that a user could also
    // PROJECT, PARTITION BY, a non-light window factory) leaves the untouched CachedWindowLight +
    // Filter path in place. On a match, the factory is switched into row-selecting mode and the WHERE
    // clause is consumed.
    // Why the marker matters: the fused cursor skips writing the per-row boolean. If a hand-written
    // query both filters on AND projects the keep boolean, the projected copy would read the unwritten
    // slot (false for every kept row). Gating on the desugar-only marker guarantees the boolean is
    // dropped by the outer projection before it can surface, so fusion stays correct.
    private boolean tryFuseKeepFlagFilter(RecordCursorFactory factory, ExpressionNode where, IQueryModel model) {
        if (where.type != ExpressionNode.LITERAL) {
            return false;
        }
        if (!(factory instanceof CachedWindowLightRecordCursorFactory windowFactory)) {
            return false;
        }
        final WindowFunction fn = windowFactory.getSingleRowSelectingFunction();
        if (fn == null) {
            return false;
        }
        final RecordMetadata metadata = windowFactory.getMetadata();
        final int colIdx = metadata.getColumnIndexQuiet(where.token);
        // The literal must reference exactly the keep-flag function's own boolean output column.
        final int fnColumnIndex = fn instanceof BaseWindowFunction baseFunction ? baseFunction.getColumnIndex() : -1;
        if (colIdx < 0 || colIdx != fnColumnIndex || metadata.getColumnType(colIdx) != ColumnType.BOOLEAN) {
            return false;
        }
        windowFactory.enableRowSelecting(fn);
        model.setWhereClause(null);
        return true;
    }

    @NotNull
    private RecordCursorFactory generateFilter0(
            RecordCursorFactory factory,
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ExpressionNode filterExpr = model.getWhereClause();

        // An and_offset wrapper left in the filter would reach the function compiler, which fails
        // with "unknown function name: and_offset". Rebuild it into its dateadd residual here,
        // before this method backs up the filter, so every copy of it carries the compilable form.
        // On a table scan's own filter, interval extraction (WhereClauseParser#analyzeAndOffset)
        // has already turned SqlOptimiser's wrappers into intervals or rebuilt them. In any other
        // WHERE clause, only this call rebuilds them: it rebuilds a wrapper that carries
        // ExpressionNode#isOptimiserAndOffset over the column its predicate names. It rebuilds a
        // hand-written call only over the designated timestamp and leaves any other for the
        // compiler to reject, rather than silently turning it into a dateadd over a non-timestamp
        // column. SqlOptimiser#rebuildStrandedAndOffsets rebuilds the wrappers in post-join
        // filters, which the join code compiles without this method.
        final RecordMetadata filterMetadata = factory.getMetadata();
        final int filterTimestampIndex = filterMetadata.getTimestampIndex();
        WhereClauseParser.rebuildStrandedAndOffsets(
                expressionNodePool,
                filterExpr,
                filterTimestampIndex < 0 ? null : filterMetadata.getColumnName(filterTimestampIndex)
        );

        // back up in case if the above factory steals the filter
        model.setBackupWhereClause(deepClone(expressionNodePool, filterExpr));
        // back up in case filters need to be compiled again
        backupWhereClause(filterExpr);
        model.setWhereClause(null);

        final RecordMetadata filterCompileMetadata = factory.getMetadata();
        final Function filter;
        try {
            filter = compileBooleanFilter(filterExpr, filterCompileMetadata, executionContext);
        } catch (Throwable e) {
            Misc.free(factory);
            throw e;
        }

        if (model == horizonJoinSlaveModel && factory.supportsTimeFrameCursor()) {
            // HORIZON applies the residual during ASOF lookup. Preserve constant-false
            // filters too, so no-match semantics still have a time-frame-capable source.
            // A constant-true filter falls through and drops.
            try {
                if (!filter.isConstant() || !filter.getBool(null)) {
                    return new FilteredRecordCursorFactory(factory, filter, deepClone(expressionNodePool, filterExpr));
                }
            } catch (Throwable th) {
                Misc.free(filter, th);
                Misc.free(factory, th);
                throw th;
            }
        }

        if (filter.isConstant()) {
            try {
                if (filter.getBool(null)) {
                    return factory;
                }
                RecordMetadata metadata = factory.getMetadata();
                assert (metadata instanceof GenericRecordMetadata);
                Misc.free(factory);
                return new EmptyTableRecordCursorFactory(metadata);
            } finally {
                filter.close();
            }
        }

        // Catch-visible owner of the per-worker filters until the async factory constructor adopts
        // them. deepClone() below can throw (Java-heap OOM from the node pool) after the per-worker
        // filters were built but before the constructor runs; without this the enclosing catch would
        // leak them. It must run after compileWorkerFiltersConditionally(), which restores the
        // original filter models on filterExpr, so the order cannot be swapped.
        ObjList<Function> perWorkerFilters = null;
        // The LIMIT advice function, owned here until a factory constructor returns holding it.
        // Both branches below build one and neither constructor frees its inputs on its own
        // failure, so every path that does not complete a construction releases it: the JIT bail
        // (which falls through and builds a second one for the Java filter), a throw between the
        // construction steps, and the outer catch alike. One variable, one owner - two of them
        // left the Java branch's copy invisible to the only catch that could free it.
        Function limitLoFunction = null;
        try {
            if (filter.isRuntimeConstant()) {
                // The whole predicate is a runtime constant (e.g. a scalar boolean sub-query used
                // directly, or its negation). Gate the outer scan behind a single per-execution
                // evaluation instead of an async/serial per-row filter: false returns an empty
                // cursor without opening the base, true delegates straight to the base. The
                // retained expression clone backs the gate's filter-stealing contract, which the
                // ASOF/LT join fast paths use to unwrap the gate over a time-frame-capable base.
                return new RuntimeConstGateRecordCursorFactory(factory, filter, deepClone(expressionNodePool, filterExpr));
            }

            // This path applies only to the read_parquet() table function.
            // For native tables, generateTableQuery0() handles pushdown separately.
            if (factory.mayHaveParquetPartitions(executionContext) && executionContext.isParquetRowGroupPruningEnabled()) {
                factory.setPushdownFilterCondition(pushdownFilterExtractor.extractAndCompile(
                        sqlNodeStack, sqlNodeStack2, filterExpr, factory.getMetadata(), functionParser, executionContext));
            }

            final boolean enableParallelFilter = executionContext.isParallelFilterEnabled();
            final boolean enablePreTouch = SqlHints.hasEnablePreTouchHint(model, model.getName());
            if (enableParallelFilter && factory.supportsPageFrameCursor()) {
                IntHashSet filterUsedColumnIndexes = new IntHashSet();
                collectColumnIndexes(sqlNodeStack, factory.getMetadata(), filterExpr, filterUsedColumnIndexes);

                final boolean useJit = executionContext.getJitMode() != SqlJitMode.JIT_MODE_DISABLED
                        && (!model.isUpdate() || executionContext.isWalApplication());
                final boolean canCompile = factory.supportsPageFrameCursor() && JitUtil.isJitSupported();
                if (useJit && canCompile) {
                    CompiledFilter compiledFilter = null;
                    CompiledCountOnlyFilter compiledCountOnlyFilter = null;
                    // The serializer allocates a link function per bind variable it meets. Only the
                    // factory below takes ownership of them, so every path that does not reach it
                    // has to free them, like the compiled filters above.
                    final ObjList<Function> bindVarFunctions = new ObjList<>();
                    try {
                        int jitOptions;
                        Throwable jitScratchFailure = null;
                        try {
                            try (PageFrameCursor cursor = factory.getPageFrameCursor(executionContext, ORDER_ANY)) {
                                final boolean forceScalar = executionContext.getJitMode() == SqlJitMode.JIT_MODE_FORCE_SCALAR;
                                jitIRSerializer.of(jitIRMem, executionContext, factory.getMetadata(), cursor, bindVarFunctions);
                                jitOptions = jitIRSerializer.serialize(filterExpr, forceScalar, enableJitDebug, enableJitNullChecks);
                            }

                            compiledFilter = new CompiledFilter();
                            compiledFilter.compile(jitIRMem, jitOptions);

                            compiledCountOnlyFilter = new CompiledCountOnlyFilter();
                            compiledCountOnlyFilter.compile(jitIRMem, jitOptions);
                        } catch (Throwable th) {
                            jitScratchFailure = th;
                            throw th;
                        } finally {
                            clearJitScratch(jitScratchFailure);
                        }

                        limitLoFunction = getLimitLoFunctionOnly(model, executionContext);
                        final int limitLoPos = model.getLimitAdviceLo() != null ? model.getLimitAdviceLo().position : 0;

                        LOG.debug()
                                .$("JIT enabled for (sub)query [tableName=").$safe(model.getName())
                                .$(", fd=").$(executionContext.getRequestFd())
                                .I$();
                        perWorkerFilters = compileWorkerFiltersConditionally(
                                executionContext,
                                filter,
                                executionContext.getSharedQueryWorkerCount(),
                                filterExpr,
                                filterCompileMetadata
                        );
                        final ExpressionNode jitFilterClone = deepClone(expressionNodePool, filterExpr);
                        // Keep the per-worker filters catch-visible until construction succeeds. The
                        // constructor nulls every slot it releases, so the enclosing catch can safely
                        // close only entries that a pre-body or partial-construction failure left owned
                        // by this method.
                        final ObjList<Function> jitPerWorkerFilters = perWorkerFilters;
                        final AsyncJitFilteredRecordCursorFactory asyncJitFilterFactory = new AsyncJitFilteredRecordCursorFactory(
                                executionContext.getCairoEngine(),
                                configuration,
                                executionContext.getMessageBus(),
                                factory,
                                bindVarFunctions,
                                compiledFilter,
                                compiledCountOnlyFilter,
                                filter,
                                filterUsedColumnIndexes,
                                reduceTaskFactory,
                                jitPerWorkerFilters,
                                jitFilterClone,
                                limitLoFunction,
                                limitLoPos,
                                executionContext.getSharedQueryWorkerCount(),
                                enablePreTouch
                        );
                        perWorkerFilters = null;
                        return asyncJitFilterFactory;
                    } catch (SqlException | LimitOverflowException ex) {
                        // for these errors we are intentionally **not** rethrowing the exception
                        // if a JIT filter cannot be used, we will simply use a Java filter
                        Misc.free(compiledFilter);
                        Misc.free(compiledCountOnlyFilter);
                        Misc.freeObjList(bindVarFunctions);
                        // Nulling form: the Java branch below reassigns it, and on the rethrowing
                        // twin the outer catch would otherwise free it a second time.
                        limitLoFunction = Misc.free(limitLoFunction);
                        LOG.debug()
                                .$("JIT cannot be applied to (sub)query [tableName=").$safe(model.getName())
                                .$(", ex=").$safe(ex.getFlyweightMessage())
                                .$(", fd=").$(executionContext.getRequestFd()).I$();
                    } catch (Throwable t) {
                        // other errors are fatal -> rethrow them
                        Misc.free(compiledFilter, t);
                        Misc.free(compiledCountOnlyFilter, t);
                        Misc.freeObjList(bindVarFunctions, t);
                        final Function limitLoFunctionToFree = limitLoFunction;
                        limitLoFunction = null;
                        Misc.free(limitLoFunctionToFree, t);
                        throw t;
                    }
                }

                // Use Java filter.
                limitLoFunction = getLimitLoFunctionOnly(model, executionContext);
                final int limitLoPos = model.getLimitAdviceLo() != null ? model.getLimitAdviceLo().position : 0;
                perWorkerFilters = compileWorkerFiltersConditionally(
                        executionContext,
                        filter,
                        executionContext.getSharedQueryWorkerCount(),
                        filterExpr,
                        filterCompileMetadata
                );
                final ExpressionNode javaFilterClone = deepClone(expressionNodePool, filterExpr);
                final ObjList<Function> javaPerWorkerFilters = perWorkerFilters;
                final AsyncFilteredRecordCursorFactory asyncFilterFactory = new AsyncFilteredRecordCursorFactory(
                        executionContext.getCairoEngine(),
                        configuration,
                        executionContext.getMessageBus(),
                        factory,
                        filter,
                        filterUsedColumnIndexes,
                        reduceTaskFactory,
                        javaPerWorkerFilters,
                        javaFilterClone,
                        limitLoFunction,
                        limitLoPos,
                        executionContext.getSharedQueryWorkerCount(),
                        enablePreTouch
                );
                perWorkerFilters = null;
                return asyncFilterFactory;
            }
            return new FilteredRecordCursorFactory(factory, filter);
        } catch (Throwable e) {
            // Non-null when a construction step or an async factory constructor threw. Both async
            // constructors null every per-worker filter slot they release, so retaining the list until
            // one returns lets this catch close only the entries that still need cleanup.
            Misc.freeObjList(perWorkerFilters, e);
            // Null on every path that transferred it; non-null when a construction step threw.
            Misc.free(limitLoFunction, e);
            Misc.free(filter, e);
            Misc.free(factory, e);
            throw e;
        }
    }

    private RecordCursorFactory generateFunctionQuery(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        // Taking the factory empties the model's slot, so no cleanup that walks the models or sweeps
        // the model pool closes it a second time. This method frees the factory only when the
        // projection below throws; otherwise it hands the factory to the caller.
        RecordCursorFactory tableFactory = model.takeTableNameFunction();
        if (tableFactory == null) {
            // the model owns no factory, so build one from scratch
            tableFactory = LegacyTableUtils.createCursorFunction(functionParser, model, executionContext).getRecordCursorFactory();
        }

        if (tableFactory instanceof ProjectableRecordCursorFactory factory) {
            // This method owns the factory until it returns it: it either took the factory over
            // from the model or created it, and no plan holds it yet. So this method closes it
            // when the projection fails, or nothing would.
            try {
                RecordMetadata metadata = factory.getMetadata();
                int readerTimestampIndex = getTimestampIndex(model, metadata);
                boolean requiresTimestamp = joinsRequiringTimestamp[model.getJoinType()];
                factory.setQueryProjectedMetadata(buildQueryMetadata(
                        model,
                        executionContext,
                        tableFactory.getMetadata(),
                        readerTimestampIndex,
                        requiresTimestamp,
                        null,
                        null
                ));
            } catch (Throwable th) {
                Misc.free(tableFactory, th);
                throw th;
            }
        }

        return tableFactory;
    }

    // Applies the SAMPLE BY fill to a grouping sets factory, then drops the hidden fill key that
    // addGroupingSetFillKey appended as the last column.
    private RecordCursorFactory generateGroupingSetsFill(
            IQueryModel model,
            RecordCursorFactory groupingSetsFactory,
            SqlExecutionContext executionContext,
            IntList fillKeyColumnPositions,
            boolean hasGroupingSetFillKey
    ) throws SqlException {
        final RecordCursorFactory factory = generateFill(model, groupingSetsFactory, executionContext, fillKeyColumnPositions);
        if (!hasGroupingSetFillKey) {
            return factory;
        }
        try {
            final RecordMetadata metadata = factory.getMetadata();
            final int columnCount = metadata.getColumnCount() - 1;
            final IntList columnCrossIndex = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                columnCrossIndex.add(i);
            }
            return new LegacySelectedRecordCursorFactory(GenericRecordMetadata.copyOfNew(metadata, columnCount), columnCrossIndex, factory);
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
    }

    /**
     * Generates keyed or scalar aggregation over a shared immutable hash join build.
     */
    private RecordCursorFactory generateHashJoinGroupBy(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        if (!executionContext.isParallelHashJoinGroupByEnabled()) {
            return null;
        }
        HashJoinGroupByCandidate candidate = getHashJoinGroupByCandidate(model, functionParser, executionContext);
        if (candidate == null) {
            return null;
        }
        final AsyncHashJoinGroupByRecordCursorFactory primary = generateHashJoinGroupBy(model, candidate, executionContext);
        // A SYMBOL key translates every distinct key the probe reads into the build's dictionary,
        // so probing the input with more rows costs about what building it would: a one-hour probe
        // over a two-million-key dimension ran slower flipped than not. SYMBOL keys keep the primary.
        if (primary == null || candidate.getLogicalJoinType() != IQueryModel.JOIN_INNER
                || candidate.getKeys().hasTranslatedSymbol() || !primary.hasIntervalScan()) {
            return primary;
        }
        // Either input of an INNER join may be the build. Table sizes picked this one, but an
        // interval can leave the other input with fewer rows, and bind variables or now() can
        // change which one it does between executions. Compile the other orientation too and let
        // each execution build the input with fewer rows. The primary's compile restored every
        // WHERE clause it moved, so the models are as the analysis found them.
        AsyncHashJoinGroupByRecordCursorFactory alternate = null;
        try {
            final HashJoinGroupByCandidate flipped = HashJoinGroupByCandidate.analyse(model, functionParser, executionContext, true);
            if (flipped != null) {
                alternate = generateHashJoinGroupBy(model, flipped, executionContext);
            }
            if (alternate == null || !HashJoinGroupByBuildChoiceRecordCursorFactory.isSameOutput(primary.getMetadata(), alternate.getMetadata())) {
                Misc.free(alternate);
                return primary;
            }
        } catch (Throwable th) {
            Misc.free(alternate, th);
            Misc.free(primary, th);
            throw th;
        }
        return new HashJoinGroupByBuildChoiceRecordCursorFactory(primary, alternate);
    }

    private AsyncHashJoinGroupByRecordCursorFactory generateHashJoinGroupBy(
            IQueryModel model,
            HashJoinGroupByCandidate candidate,
            SqlExecutionContext executionContext
    ) throws SqlException {
        RecordCursorFactory probe = null;
        RecordCursorFactory build = null;
        HashJoinGroupByFunctions functions = null;
        AsyncFilterContext filterContext = null;
        Function filter = null;
        ObjList<Function> workerFilters = null;
        CompiledFilter compiledFilter = null;
        MemoryCARW bindVarMemory = null;
        ObjList<Function> bindVarFunctions = null;
        AsyncFilterContext buildFilterContext = null;
        Function buildFilter = null;
        ObjList<Function> workerBuildFilters = null;
        CompiledFilter buildCompiledFilter = null;
        MemoryCARW buildBindVarMemory = null;
        ObjList<Function> buildBindVarFunctions = null;
        Function buildOnFilter = null;
        ObjList<Function> workerBuildOnFilters = null;
        ObjList<IQueryModel> inputModels = new ObjList<>();
        ObjList<ExpressionNode> whereClauses = new ObjList<>();
        ObjList<ExpressionNode> backups = new ObjList<>();
        // Child compilation can overwrite the models' usual backup fields. Preserve
        // separate snapshots so a rejected candidate leaves the ordinary plan intact.
        snapshotHashJoinFilters(model, inputModels, whereClauses, backups);
        executionContext.pushTimestampRequiredFlag(false);
        // A join input compiled while hasInterval() is 0 publishes its interval to the enclosing
        // join level, and a WINDOW JOIN slave of that level narrows its scan to it. The fused inputs
        // keep their intervals to their own scans and leave that level as they found it.
        executionContext.pushHasInterval(1);
        try {
            // These children stay under the enclosing query registration and memory tracker. The
            // first compile that parses a bind variable without a type defines it, and the ordinary
            // plan compiles the input that comes first in join order first, so compile the inputs
            // in that order. The inputs' compiles then infer the types that the ordinary plan
            // infers, and when a check below rejects the candidate, the ordinary plan finds each
            // type as its own compile would have defined it.
            if (candidate.isInputSwapped()) {
                build = generateQuery(candidate.getBuildModel(), executionContext, false);
            }
            probe = generateQuery(candidate.getProbeModel(), executionContext, false);
            // Peel pure projections above a filter before checking its frame boundary.
            // Remap model-output -> base-table indexes into the eventual frame coordinates.
            final IntList probeColumns = hashJoinGroupByFrameColumns(probe, candidate, false);
            final RecordCursorFactory probeInput = hashJoinGroupByFrameInput(probe);
            if (!HashJoinGroupByCandidate.isSupportedFramedInput(probeInput)) {
                return null;
            }
            if (!candidate.isInputSwapped()) {
                build = generateQuery(candidate.getBuildModel(), executionContext, false);
            }
            // The build walks page frames too: it keeps row ids, and probes read payload columns at
            // those rows of the same frames.
            final IntList buildColumns = hashJoinGroupByFrameColumns(build, candidate, true);
            final RecordCursorFactory buildInput = hashJoinGroupByFrameInput(build);
            if (!HashJoinGroupByCandidate.isSupportedFramedInput(buildInput)) {
                return null;
            }
            // The build keeps its rows' own SYMBOL keys, so its dictionary must hold each text once.
            if (candidate.getKeys().hasTranslatedSymbol() && !HashJoinGroupByCandidate.isSupportedTranslatedSymbolBuild(buildInput)) {
                return null;
            }
            final int workerCount = executionContext.getSharedQueryWorkerCount();
            try (HashJoinGroupByMetadata metadata = new HashJoinGroupByMetadata(configuration, asm, candidate,
                    probeInput.getMetadata(), probeColumns, buildInput.getMetadata(), buildColumns)) {
                if (!metadata.hasStaticSymbolTables()) {
                    return null;
                }
                functions = compileHashJoinGroupByFunctions(model, metadata, workerCount, executionContext);
                // A large build runs on the workers, so each worker gets a filter context slot and,
                // where a filter is not thread safe, a copy of each build filter.
                if (metadata.getBuildOnFilter() != null) {
                    // The build applies it per build frame, next to the build scan's own filter.
                    buildOnFilter = compileBooleanFilter(metadata.getBuildOnFilter(), buildInput.getMetadata(), executionContext);
                    workerBuildOnFilters = compileWorkerFiltersConditionally(executionContext, buildOnFilter,
                            workerCount, metadata.getBuildOnFilter(), buildInput.getMetadata());
                }
                if (!buildInput.supportsPageFrameCursor()) {
                    // The build runs the stolen build filter over each frame it walks.
                    RecordCursorFactory filterFactory = buildInput;
                    Function borrowedFilter = filterFactory.getFilter();
                    workerBuildFilters = compileWorkerFiltersConditionally(executionContext, borrowedFilter,
                            workerCount, LegacyRecordCursorFactory.getStealFilterExpr(filterFactory), filterFactory.getBaseFactory().getMetadata());
                    // Until halfClose succeeds the original factory owns every stolen handle.
                    LegacyRecordCursorFactory.halfClose(filterFactory);
                    build = filterFactory.getBaseFactory();
                    buildFilter = borrowedFilter;
                    buildCompiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                    buildBindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                    buildBindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                } else {
                    build = buildInput;
                }
                // AsyncFilterContext frees the filter resources on its own failure, so the finally below
                // must no longer reach them once the constructor runs.
                Function buildFilterOwned = buildFilter;
                ObjList<Function> workerBuildFiltersOwned = workerBuildFilters;
                CompiledFilter buildCompiledFilterOwned = buildCompiledFilter;
                MemoryCARW buildBindVarMemoryOwned = buildBindVarMemory;
                ObjList<Function> buildBindVarFunctionsOwned = buildBindVarFunctions;
                buildFilter = null;
                workerBuildFilters = null;
                buildCompiledFilter = null;
                buildBindVarMemory = null;
                buildBindVarFunctions = null;
                buildFilterContext = new AsyncFilterContext(configuration, LegacyRuntimeArguments.filterResources(buildCompiledFilterOwned,
                        buildBindVarMemoryOwned, buildBindVarFunctionsOwned, buildFilterOwned, null, workerBuildFiltersOwned), workerCount, 0, 0, 0);
                if (!probeInput.supportsPageFrameCursor()) {
                    RecordCursorFactory filterFactory = probeInput;
                    Function borrowedFilter = filterFactory.getFilter();
                    workerFilters = compileWorkerFiltersConditionally(executionContext, borrowedFilter,
                            workerCount, LegacyRecordCursorFactory.getStealFilterExpr(filterFactory), filterFactory.getBaseFactory().getMetadata());
                    // Until halfClose succeeds the original factory owns every stolen handle.
                    LegacyRecordCursorFactory.halfClose(filterFactory);
                    probe = filterFactory.getBaseFactory();
                    filter = borrowedFilter;
                    // The fused reducer runs the compiled filter over the raw frame and falls back to
                    // the interpreted one on frames with column tops or lazily converted Parquet columns.
                    compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                    bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                    bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                }
                Function filterOwned = filter;
                ObjList<Function> workerFiltersOwned = workerFilters;
                CompiledFilter compiledFilterOwned = compiledFilter;
                MemoryCARW bindVarMemoryOwned = bindVarMemory;
                ObjList<Function> bindVarFunctionsOwned = bindVarFunctions;
                filter = null;
                workerFilters = null;
                compiledFilter = null;
                bindVarMemory = null;
                bindVarFunctions = null;
                // Leaving filterUsedColumnIndexes and the filtered record count at null/0 keeps
                // Parquet late materialization off; shouldUseLateMaterialization() reads both.
                filterContext = new AsyncFilterContext(configuration, LegacyRuntimeArguments.filterResources(compiledFilterOwned,
                        bindVarMemoryOwned, bindVarFunctionsOwned, filterOwned, null, workerFiltersOwned), workerCount, 0, 0, 0);
                RecordCursorFactory probeOwned = probe;
                RecordCursorFactory buildOwned = build;
                AsyncFilterContext buildFiltersOwned = buildFilterContext;
                Function buildOnFilterOwned = buildOnFilter;
                ObjList<Function> workerBuildOnFiltersOwned = workerBuildOnFilters;
                HashJoinGroupByFunctions functionsOwned = functions;
                AsyncFilterContext filtersOwned = filterContext;
                probe = null;
                build = null;
                buildFilterContext = null;
                buildOnFilter = null;
                workerBuildOnFilters = null;
                functions = null;
                filterContext = null;
                return new AsyncHashJoinGroupByRecordCursorFactory(executionContext.getCairoEngine(),
                        probeOwned, buildOwned, buildFiltersOwned, buildOnFilterOwned, workerBuildOnFiltersOwned,
                        metadata, functionsOwned, filtersOwned,
                        candidate.getPhysicalJoinType() == IQueryModel.JOIN_LEFT_OUTER, workerCount,
                        candidate.getLogicalJoinType(), candidate.isInputSwapped());
            }
        } finally {
            executionContext.popHasInterval();
            executionContext.popTimestampRequiredFlag();
            for (int i = 0; i < inputModels.size(); i++) {
                inputModels.getQuick(i).setWhereClause(whereClauses.getQuick(i));
                inputModels.getQuick(i).setBackupWhereClause(backups.getQuick(i));
            }
            Throwable failure = Misc.freeBestEffort(null, filterContext);
            failure = Misc.freeBestEffort(failure, filter);
            failure = Misc.freeObjListBestEffort(failure, workerFilters);
            failure = Misc.freeBestEffort(failure, compiledFilter);
            failure = Misc.freeBestEffort(failure, bindVarMemory);
            failure = Misc.freeObjListBestEffort(failure, bindVarFunctions);
            failure = Misc.freeBestEffort(failure, buildFilterContext);
            failure = Misc.freeBestEffort(failure, buildFilter);
            failure = Misc.freeObjListBestEffort(failure, workerBuildFilters);
            failure = Misc.freeBestEffort(failure, buildCompiledFilter);
            failure = Misc.freeBestEffort(failure, buildBindVarMemory);
            failure = Misc.freeObjListBestEffort(failure, buildBindVarFunctions);
            failure = Misc.freeBestEffort(failure, buildOnFilter);
            failure = Misc.freeObjListBestEffort(failure, workerBuildOnFilters);
            failure = Misc.freeBestEffort(failure, functions);
            failure = Misc.freeBestEffort(failure, probe);
            failure = Misc.freeBestEffort(failure, build);
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    /**
     * The fused hash join reads an input's page frames: this maps the input's compiled columns onto
     * the columns of the factory {@link #hashJoinGroupByFrameInput(RecordCursorFactory)} returns.
     * Model output indexes become base-table indexes, and pure projections above a filter peel off.
     */
    private static IntList hashJoinGroupByFrameColumns(RecordCursorFactory factory, HashJoinGroupByCandidate candidate, boolean isBuildInput) {
        RecordCursorFactory input = factory;
        IntList columns = candidate.getInputColumns(factory.getMetadata(), isBuildInput);
        while (!input.supportsPageFrameCursor() && input instanceof SelectedRecordCursorFactory selected) {
            RecordCursorFactory base = selected.getBaseFactory();
            IntList baseColumns = new IntList(base.getMetadata().getColumnCount());
            baseColumns.setAll(base.getMetadata().getColumnCount(), -1);
            IntList crossIndex = selected.getColumnCrossIndex();
            for (int i = 0; i < crossIndex.size(); i++) {
                baseColumns.setQuick(crossIndex.getQuick(i), columns.getQuick(i));
            }
            columns = baseColumns;
            input = base;
        }
        return columns;
    }

    /**
     * Peels pure projections above a filter, so that the frame boundary check sees the filter.
     */
    private static RecordCursorFactory hashJoinGroupByFrameInput(RecordCursorFactory factory) {
        RecordCursorFactory input = factory;
        while (!input.supportsPageFrameCursor() && input instanceof SelectedRecordCursorFactory selected) {
            input = selected.getBaseFactory();
        }
        return input;
    }

    /**
     * Generates the factories for HORIZON JOIN.
     */
    private RecordCursorFactory generateHorizonJoinFactory(
            IQueryModel parentModel,
            HorizonJoinContext horizonContext,
            RecordCursorFactory masterFactory,
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            RecordCursorFactory slaveFactory,
            IQueryModel slaveModel,
            RecordMetadata slaveMetadata,
            @Nullable RecordMetadata slaveProjectionMetadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        long[] offsets;
        CompiledFilter compiledFilter = null;
        MemoryCARW bindVarMemory = null;
        ObjList<Function> bindVarFunctions = null;
        Function filter = null;
        Function slaveFilter = null;
        ExpressionNode slaveFilterExpr = null;
        ObjList<Function> perWorkerSlaveFilters = null;
        ExpressionNode filterExpr = null;
        boolean supportsParallelism;
        boolean canStealFilter;
        boolean isFactoriesTransferred = false;

        JoinRecordMetadata innerMetadata = null;
        ObjList<GroupByFunction> groupByFunctions = null;
        ObjList<Function> keyFunctions = null;
        // Catch-visible owners of the per-worker projection clones between compilation and
        // adoption by the factory constructor; the transfer block nulls them on adoption.
        ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions = null;
        ObjList<ObjList<Function>> perWorkerKeyFunctions = null;
        ObjList<Function> perWorkerFilters = null;

        try {
            // This method adopts both input factories on entry. Until a cursor factory constructor
            // adopts them, this catch owns their rollback as well as the derived resources below.
            offsets = computeHorizonOffsets(horizonContext, masterMetadata);
            final boolean parallelHorizonJoinEnabled = executionContext.isParallelHorizonJoinEnabled();
            supportsParallelism = parallelHorizonJoinEnabled && masterFactory.supportsPageFrameCursor();

            // Check if filter stealing is possible, but delay the actual stealing until
            // after the parallelism check. If parallelism gets downgraded (e.g., due to
            // unsupported group by functions), we leave the filter in the master factory
            // so the non-parallel path applies it correctly.
            // !supportsPageFrameCursor(): the runtime-const gate supports page frames AND
            // stealing; riding its frames directly (zero per-row filter cost, empty frames when
            // false) dominates a stolen per-row filter, so steal only when frames are missing.
            canStealFilter = parallelHorizonJoinEnabled
                    && !masterFactory.supportsPageFrameCursor()
                    && LegacyRecordCursorFactory.supportsFilterStealing(masterFactory)
                    && masterFactory.getBaseFactory().supportsPageFrameCursor();
            supportsParallelism |= canStealFilter;

            if (!slaveFactory.supportsTimeFrameCursor()
                    && LegacyRecordCursorFactory.supportsFilterStealing(slaveFactory)
                    && slaveFactory.getBaseFactory().supportsTimeFrameCursor()) {
                final RecordCursorFactory filterFactory = slaveFactory;
                final Function stolenFilter = filterFactory.getFilter();
                final ExpressionNode stolenFilterExpr = LegacyRecordCursorFactory.getStealFilterExpr(filterFactory);
                final CompiledFilter unusedCompiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                final MemoryCARW unusedBindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                final ObjList<Function> unusedBindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                // Keep the wrapper as rollback owner until halfClose succeeds.
                LegacyRecordCursorFactory.halfClose(filterFactory);
                slaveFactory = filterFactory.getBaseFactory();
                slaveFilter = stolenFilter;
                slaveFilterExpr = stolenFilterExpr;
                Throwable cleanupFailure = Misc.freeBestEffort(null, unusedCompiledFilter);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, unusedBindVarMemory);
                cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, unusedBindVarFunctions);
                CairoException.rethrowCleanupFailure(cleanupFailure);
            }

            // Check slave factory supports TimeFrameCursor for parallel cursor creation
            if (!slaveFactory.supportsTimeFrameCursor()) {
                throw unsupportedTimeFrameSlave(
                        slaveModel,
                        "right-hand side of HORIZON JOIN",
                        true,
                        "right-hand side of HORIZON JOIN can only be a table with an optional filter"
                );
            }
            if (!slaveFactory.supportsConcurrentTimeFrameCursor()) {
                supportsParallelism = false;
            }

            final int workerCount = executionContext.getSharedQueryWorkerCount();
            final int masterTimestampColumnIndex = masterMetadata.getTimestampIndex();

            if (masterTimestampColumnIndex == -1) {
                throw SqlException.position(slaveModel.getJoinKeywordPosition())
                        .put("left-hand side of HORIZON JOIN must have a designated timestamp");
            }

            // Create the inner join metadata (master + horizon columns + slave)
            // The horizon pseudo-table has two columns: offset (LONG) and timestamp (same type as master)
            if (horizonContext.getAlias() == null) {
                throw SqlException.position(slaveModel.getJoinKeywordPosition())
                        .put("HORIZON JOIN requires an alias for RANGE/LIST");
            }
            final CharSequence horizonAlias = horizonContext.getAlias().token;
            final CharSequence slaveAlias = slaveModel.getAlias() != null ? slaveModel.getAlias().token : slaveModel.getName();
            innerMetadata = createHorizonJoinMetadata(
                    masterAlias,
                    masterMetadata,
                    horizonAlias,
                    slaveAlias,
                    slaveMetadata,
                    slaveProjectionMetadata
            );

            // Prepare GROUP BY functions using the join result metadata
            final int timestampIndex = getTimestampIndex(parentModel, innerMetadata);
            keyTypes.clear();
            valueTypes.clear();
            listColumnFilterA.clear();

            final int columnCount = parentModel.getColumns().size();
            groupByFunctions = new ObjList<>(columnCount);
            final ObjList<Function> innerProjectionFunctions = new ObjList<>(columnCount);
            final ObjList<Function> outerProjectionFunctions = new ObjList<>(columnCount);
            final GenericRecordMetadata outerProjectionMetadata = new GenericRecordMetadata();
            final IntList projectionFunctionFlags = new IntList(columnCount);

            GroupByUtils.assembleGroupByFunctions(
                    functionParser,
                    sqlNodeStack,
                    parentModel,
                    executionContext,
                    innerMetadata,
                    timestampIndex,
                    false,
                    true,
                    groupByFunctions,
                    groupByFunctionPositions,
                    outerProjectionFunctions,
                    innerProjectionFunctions,
                    recordFunctionPositions,
                    projectionFunctionFlags,
                    outerProjectionMetadata,
                    valueTypes,
                    keyTypes,
                    listColumnFilterA,
                    null,
                    validateSampleByFillType,
                    parentModel.getColumns(),
                    null
            );

            // Check if parallel execution is supported
            keyFunctions = extractVirtualFunctionsFromProjection(innerProjectionFunctions, projectionFunctionFlags);
            // SqlOptimiser rejects grouping sets with HORIZON JOIN, so GROUPING() never has any here.
            guardAgainstGroupingFunctionWithoutGroupingSets(groupByFunctions);
            if (!SqlUtil.isParallelismSupported(keyFunctions) || !GroupByUtils.isParallelismSupported(groupByFunctions)) {
                supportsParallelism = false;
            }

            // Copy the group by key/value types and the key column filter before compiling
            // per-worker function clones. Cloning re-parses the projection expressions, and an
            // expression containing a scalar sub-query recursively re-enters query generation,
            // which clears and repopulates the shared keyTypes/valueTypes/listColumnFilterA
            // scratch fields mid-flight.
            final ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes().addAll(keyTypes);
            final ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes().addAll(valueTypes);
            final ListColumnFilter groupByColumnFilter = listColumnFilterA.copy();

            // Now that we know parallelism is confirmed, steal the filter from the
            // master factory. If parallelism was downgraded, the filter stays in the
            // master factory and the non-parallel path applies it correctly.
            IntHashSet filterUsedColumnIndexes = null;
            if (supportsParallelism && canStealFilter) {
                RecordCursorFactory filterFactory = masterFactory;
                masterFactory = masterFactory.getBaseFactory();
                assert masterFactory.supportsPageFrameCursor();
                compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                filter = filterFactory.getFilter();
                filterExpr = LegacyRecordCursorFactory.getStealFilterExpr(filterFactory);
                filterUsedColumnIndexes = new IntHashSet();
                collectColumnIndexes(sqlNodeStack, masterFactory.getMetadata(), filterExpr, filterUsedColumnIndexes);
                // Include the timestamp column: AsyncHorizonTimestampIterator reads it
                // before remaining columns are materialized.
                filterUsedColumnIndexes.add(masterTimestampColumnIndex);
                LegacyRecordCursorFactory.halfClose(filterFactory);
            }

            if (supportsParallelism) {
                // HORIZON JOIN tasks are "heavy", hence smaller frame sizes
                masterFactory.changePageFrameSizes(configuration.getSqlSmallPageFrameMinRows(), configuration.getSqlSmallPageFrameMaxRows());

                // Compile per-worker inner projection function clones for expression keys and
                // aggregates, directly into disjoint GROUP_BY and VIRTUAL ownership views.
                final WorkerFunctionLists workerFunctions = compilePerWorkerInnerProjectionFunctions(
                        executionContext,
                        parentModel.getColumns(),
                        innerProjectionFunctions,
                        workerCount,
                        innerMetadata,
                        projectionFunctionFlags
                );
                if (workerFunctions != null) {
                    perWorkerGroupByFunctions = workerFunctions.getGroupByFunctions();
                    perWorkerKeyFunctions = workerFunctions.getKeyFunctions();
                }
            }

            // Build column mappings from innerMetadata to source records (master, horizon, slave)
            // These mappings are needed by HorizonJoinRecord to route column accesses
            final int baseColumnCount = innerMetadata.getColumnCount();
            final int[] columnSources = new int[baseColumnCount];
            final int[] columnIndices = new int[baseColumnCount];
            buildHorizonColumnMappings(
                    innerMetadata,
                    masterAlias,
                    masterMetadata,
                    horizonAlias,
                    slaveAlias,
                    slaveMetadata,
                    columnSources,
                    columnIndices,
                    slaveModel.getJoinKeywordPosition()
            );

            // Process ASOF join key information for the join lookup
            ArrayColumnTypes asOfJoinKeyTypes = null;
            RecordSinkTemplate masterAsOfJoinMapSinkTemplate = null;
            RecordSinkTemplate slaveAsOfJoinMapSinkTemplate = null;
            int[] masterSymbolKeyColumnIndices = null;
            int[] slaveSymbolKeyColumnIndices = null;

            JoinContext asOfJoinContext = slaveModel.getJoinContext();
            if (asOfJoinContext != null && !asOfJoinContext.isEmpty()) {
                // Process join context to get key types and column filters. The sink templates
                // keep the filters and bit sets, so they can't be the shared scratch fields.
                final ListColumnFilter slaveKeyColumnFilter = new ListColumnFilter();
                final ListColumnFilter masterKeyColumnFilter = new ListColumnFilter();
                lookupColumnIndexesUsingVanillaNames(slaveKeyColumnFilter, asOfJoinContext.aNames, slaveMetadata);
                lookupColumnIndexes(masterKeyColumnFilter, asOfJoinContext.bNodes, masterMetadata);

                // Build ASOF join key types and configure symbol/string handling
                asOfJoinKeyTypes = new ArrayColumnTypes();
                final BitSet asOfWriteSymbolAsStringA = new BitSet();
                final BitSet asOfWriteSymbolAsStringB = new BitSet();
                final BitSet asOfWriteStringAsVarcharA = new BitSet();
                final BitSet asOfWriteStringAsVarcharB = new BitSet();
                final BitSet asOfWriteTimestampAsNanosA = new BitSet();
                final BitSet asOfWriteTimestampAsNanosB = new BitSet();
                IntList masterSymbolKeyCols = null;
                IntList slaveSymbolKeyCols = null;

                for (int k = 0, m = slaveKeyColumnFilter.getColumnCount(); k < m; k++) {
                    final int columnIndexA = slaveKeyColumnFilter.getColumnIndexFactored(k);
                    final int columnIndexB = masterKeyColumnFilter.getColumnIndexFactored(k);
                    final int columnTypeA = slaveMetadata.getColumnType(columnIndexA);
                    final int columnTypeB = masterMetadata.getColumnType(columnIndexB);

                    if (columnTypeB != columnTypeA
                            && !(isSymbolOrStringOrVarchar(columnTypeB) && isSymbolOrStringOrVarchar(columnTypeA))
                            && !(isTimestamp(columnTypeB) && isTimestamp(columnTypeA))) {
                        throw SqlException.$(asOfJoinContext.aNodes.getQuick(k).position, "join column type mismatch");
                    }

                    // For SYMBOL columns from different tables, write as STRING for comparison
                    if (ColumnType.isVarchar(columnTypeA) || ColumnType.isVarchar(columnTypeB)) {
                        asOfJoinKeyTypes.add(ColumnType.VARCHAR);
                        if (ColumnType.isVarchar(columnTypeA)) {
                            asOfWriteStringAsVarcharB.set(columnIndexB);
                        } else {
                            asOfWriteStringAsVarcharA.set(columnIndexA);
                        }
                        asOfWriteSymbolAsStringA.set(columnIndexA);
                        asOfWriteSymbolAsStringB.set(columnIndexB);
                    } else if (columnTypeA == ColumnType.SYMBOL && columnTypeB == ColumnType.SYMBOL) {
                        // Both sides are SYMBOL: use integer comparison with translation cache
                        asOfJoinKeyTypes.add(ColumnType.SYMBOL);
                        // Do NOT set asOfWriteSymbolAsStringA/B — copiers will use getInt/putInt
                    } else if (columnTypeB == ColumnType.SYMBOL || columnTypeA == ColumnType.SYMBOL) {
                        // Mixed SYMBOL + non-SYMBOL: write as STRING
                        asOfJoinKeyTypes.add(ColumnType.STRING);
                        asOfWriteSymbolAsStringA.set(columnIndexA);
                        asOfWriteSymbolAsStringB.set(columnIndexB);
                    } else if (ColumnType.isString(columnTypeA) || ColumnType.isString(columnTypeB)) {
                        asOfJoinKeyTypes.add(columnTypeB);
                        asOfWriteSymbolAsStringA.set(columnIndexA);
                        asOfWriteSymbolAsStringB.set(columnIndexB);
                    } else if (columnTypeA != columnTypeB && isTimestamp(columnTypeA) && isTimestamp(columnTypeB)) {
                        asOfJoinKeyTypes.add(TIMESTAMP_NANO);
                        if (!isTimestampNano(columnTypeA)) {
                            asOfWriteTimestampAsNanosA.set(columnIndexA);
                        }
                        if (!isTimestampNano(columnTypeB)) {
                            asOfWriteTimestampAsNanosB.set(columnIndexB);
                        }
                    } else {
                        asOfJoinKeyTypes.add(columnTypeA);
                    }
                }
                unifyRepeatedKeyColumnEncodings(
                        asOfJoinKeyTypes,
                        slaveKeyColumnFilter,
                        masterKeyColumnFilter,
                        masterMetadata,
                        slaveMetadata,
                        asOfWriteSymbolAsStringA,
                        asOfWriteSymbolAsStringB,
                        asOfWriteStringAsVarcharA,
                        asOfWriteStringAsVarcharB,
                        asOfWriteTimestampAsNanosA,
                        asOfWriteTimestampAsNanosB
                );
                // the SYMBOL pairs that stay SYMBOL translate the master's symbol keys
                for (int k = 0, m = slaveKeyColumnFilter.getColumnCount(); k < m; k++) {
                    if (asOfJoinKeyTypes.getColumnType(k) == ColumnType.SYMBOL) {
                        if (masterSymbolKeyCols == null) {
                            masterSymbolKeyCols = new IntList();
                            slaveSymbolKeyCols = new IntList();
                        }
                        masterSymbolKeyCols.add(masterKeyColumnFilter.getColumnIndexFactored(k));
                        slaveSymbolKeyCols.add(slaveKeyColumnFilter.getColumnIndexFactored(k));
                    }
                }

                if (masterSymbolKeyCols != null) {
                    masterSymbolKeyColumnIndices = masterSymbolKeyCols.toArray();
                    slaveSymbolKeyColumnIndices = slaveSymbolKeyCols.toArray();
                }

                // Generate key copier classes with proper symbol/varchar handling. Two-phase
                // pattern: generate the class once, create per-worker instances in atoms. The
                // templates fall back to LoopingRecordSink when class generation declines.
                masterAsOfJoinMapSinkTemplate = new RecordSinkTemplate(
                        configuration,
                        asm,
                        masterMetadata,
                        masterKeyColumnFilter,
                        asOfWriteSymbolAsStringB,
                        asOfWriteStringAsVarcharB,
                        asOfWriteTimestampAsNanosB
                );
                slaveAsOfJoinMapSinkTemplate = new RecordSinkTemplate(
                        configuration,
                        asm,
                        slaveMetadata,
                        slaveKeyColumnFilter,
                        asOfWriteSymbolAsStringA,
                        asOfWriteStringAsVarcharA,
                        asOfWriteTimestampAsNanosA
                );
            }

            if (!supportsParallelism) {
                if (isRandomAccessLostToStream(masterFactory)) {
                    final RecordCursorFactory masterToMaterialize = masterFactory;
                    masterFactory = null;
                    masterFactory = materialize(masterToMaterialize, true);
                }
                // Single-threaded path: verify master factory supports random access (needed to revisit rows in sorted order)
                if (!masterFactory.recordCursorSupportsRandomAccess()) {
                    throw SqlException.position(slaveModel.getJoinKeywordPosition())
                            .put("left-hand side of HORIZON JOIN can only be a table with an optional filter");
                }

                // Create sink instances for the single-threaded path. A keyed join always gets
                // sinks: the templates build a LoopingRecordSink when class generation declined.
                final RecordSink masterAsOfJoinMapSink;
                final RecordSink slaveAsOfJoinMapSink;
                if (asOfJoinKeyTypes != null) {
                    masterAsOfJoinMapSink = masterAsOfJoinMapSinkTemplate.newInstance();
                    slaveAsOfJoinMapSink = slaveAsOfJoinMapSinkTemplate.newInstance();
                } else {
                    masterAsOfJoinMapSink = null;
                    slaveAsOfJoinMapSink = null;
                }

                // Transfer ownership to factory constructor. keyFunctions is empty on the
                // not-keyed branch (no keys means no virtual key functions), so nulling it out
                // for both branches transfers ownership correctly.
                final Function slaveFilter0 = slaveFilter;
                slaveFilter = null;
                final JoinRecordMetadata innerMetadata0 = innerMetadata;
                innerMetadata = null;
                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                groupByFunctions = null;
                final ObjList<Function> keyFunctions0 = keyFunctions;
                keyFunctions = null;

                // Choose single-threaded factory based on whether there are GROUP BY keys
                if (keyTypesCopy.getColumnCount() == 0) {
                    isFactoriesTransferred = true;
                    return new HorizonJoinNotKeyedRecordCursorFactory(
                            configuration,
                            asm,
                            outerProjectionMetadata,
                            innerMetadata0,
                            masterFactory,
                            slaveFactory,
                            slaveFilter0,
                            offsets,
                            masterTimestampColumnIndex,
                            groupByFunctions0,
                            valueTypesCopy.getColumnCount(),
                            asOfJoinKeyTypes,
                            masterAsOfJoinMapSink,
                            slaveAsOfJoinMapSink,
                            masterMetadata.getColumnCount(),
                            masterSymbolKeyColumnIndices,
                            slaveSymbolKeyColumnIndices,
                            null,
                            columnSources,
                            columnIndices
                    );
                }

                isFactoriesTransferred = true;
                return new HorizonJoinRecordCursorFactory(
                        configuration,
                        asm,
                        outerProjectionMetadata,
                        innerMetadata0,
                        masterFactory,
                        slaveFactory,
                        slaveFilter0,
                        offsets,
                        masterTimestampColumnIndex,
                        groupByFunctions0,
                        outerProjectionFunctions,
                        keyFunctions0,
                        keyTypesCopy,
                        valueTypesCopy,
                        asOfJoinKeyTypes,
                        masterAsOfJoinMapSink,
                        slaveAsOfJoinMapSink,
                        masterMetadata.getColumnCount(),
                        masterSymbolKeyColumnIndices,
                        slaveSymbolKeyColumnIndices,
                        null,
                        groupByColumnFilter,
                        columnSources,
                        columnIndices
                );
            }

            perWorkerFilters = compileWorkerFiltersConditionally(
                    executionContext,
                    filter,
                    workerCount,
                    filterExpr,
                    masterFactory.getMetadata()
            );

            perWorkerSlaveFilters = compileWorkerFiltersConditionally(
                    executionContext,
                    slaveFilter,
                    workerCount,
                    slaveFilterExpr,
                    slaveFactory.getMetadata()
            );

            // Transfer ownership of resources to factory/atom constructor. keyFunctions is
            // empty on the not-keyed branch (no keys means no virtual key functions), so
            // nulling it out for both branches transfers ownership correctly.
            final JoinRecordMetadata innerMetadata0 = innerMetadata;
            final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
            final AsyncHorizonJoinResources resources = new AsyncHorizonJoinResources(
                    perWorkerGroupByFunctions,
                    keyFunctions,
                    perWorkerKeyFunctions,
                    LegacyRuntimeArguments.filterResources(compiledFilter, bindVarMemory, bindVarFunctions, filter, filterUsedColumnIndexes, perWorkerFilters),
                    LegacyRuntimeArguments.filterResources(null, null, null, slaveFilter, null, perWorkerSlaveFilters),
                    null,
                    null
            );
            slaveFilter = null;
            perWorkerSlaveFilters = null;
            innerMetadata = null;
            groupByFunctions = null;
            keyFunctions = null;
            perWorkerGroupByFunctions = null;
            perWorkerKeyFunctions = null;
            compiledFilter = null;
            bindVarMemory = null;
            bindVarFunctions = null;
            filter = null;
            perWorkerFilters = null;

            // Choose async factory based on whether there are GROUP BY keys
            if (keyTypesCopy.getColumnCount() == 0) {
                // Non-keyed GROUP BY: produces a single output row
                isFactoriesTransferred = true;
                return new AsyncHorizonJoinNotKeyedRecordCursorFactory(
                        configuration,
                        asm,
                        executionContext.getCairoEngine(),
                        executionContext.getMessageBus(),
                        outerProjectionMetadata,
                        innerMetadata0,
                        masterFactory,
                        slaveFactory,
                        offsets,
                        masterTimestampColumnIndex,
                        groupByFunctions0,
                        valueTypesCopy.getColumnCount(),
                        asOfJoinKeyTypes,
                        masterAsOfJoinMapSinkTemplate,
                        slaveAsOfJoinMapSinkTemplate,
                        masterMetadata.getColumnCount(),
                        masterSymbolKeyColumnIndices,
                        slaveSymbolKeyColumnIndices,
                        columnSources,
                        columnIndices,
                        resources,
                        workerCount
                );
            }

            // Keyed GROUP BY: create keyCopier for GROUP BY key population
            // Pass keyFunctions to handle expression keys (virtual columns)
            isFactoriesTransferred = true;
            return new AsyncHorizonJoinRecordCursorFactory(
                    configuration,
                    asm,
                    executionContext.getCairoEngine(),
                    executionContext.getMessageBus(),
                    outerProjectionMetadata,
                    innerMetadata0,
                    masterFactory,
                    slaveFactory,
                    offsets,
                    masterTimestampColumnIndex,
                    groupByFunctions0,
                    outerProjectionFunctions,
                    keyTypesCopy,
                    valueTypesCopy,
                    asOfJoinKeyTypes,
                    masterAsOfJoinMapSinkTemplate,
                    slaveAsOfJoinMapSinkTemplate,
                    masterMetadata.getColumnCount(),
                    masterSymbolKeyColumnIndices,
                    slaveSymbolKeyColumnIndices,
                    groupByColumnFilter,
                    columnSources,
                    columnIndices,
                    resources,
                    workerCount
            );
        } catch (Throwable th) {
            Misc.free(innerMetadata, th);
            Misc.freeObjList(groupByFunctions, th);
            // The extracted owner key functions are the only owner of the VIRTUAL projection
            // slots (the GROUP_BY slots are owned by groupByFunctions and the COLUMN slots hold
            // no resources), so freeing them here covers the projection lists without
            // double-freeing.
            Misc.freeObjList(keyFunctions, th);
            // The per-worker views are disjoint owners of the worker clones (each clone reaches
            // exactly one view), so closing both frees every clone exactly once. Null each slot
            // before close so a throwing resource cannot be retried by an enclosing rollback.
            if (perWorkerGroupByFunctions != null) {
                for (int i = 0, n = perWorkerGroupByFunctions.size(); i < n; i++) {
                    final ObjList<GroupByFunction> workerFunctions = perWorkerGroupByFunctions.getQuick(i);
                    perWorkerGroupByFunctions.setQuick(i, null);
                    PerWorkerFunctionList.close(workerFunctions, th);
                }
            }
            if (perWorkerKeyFunctions != null) {
                for (int i = 0, n = perWorkerKeyFunctions.size(); i < n; i++) {
                    final ObjList<Function> workerFunctions = perWorkerKeyFunctions.getQuick(i);
                    perWorkerKeyFunctions.setQuick(i, null);
                    PerWorkerFunctionList.close(workerFunctions, th);
                }
            }
            Misc.free(compiledFilter, th);
            Misc.free(bindVarMemory, th);
            Misc.freeObjList(bindVarFunctions, th);
            Misc.free(filter, th);
            Misc.free(slaveFilter, th);
            Misc.freeObjList(perWorkerSlaveFilters, th);
            Misc.freeObjList(perWorkerFilters, th);
            if (!isFactoriesTransferred) {
                Misc.free(masterFactory, th);
                Misc.free(slaveFactory, th);
            }
            throw th;
        }
    }

    private RecordCursorFactory generateHorizonJoinProjection(
            IQueryModel parentModel,
            SqlExecutionContext executionContext,
            RecordCursorFactory factory,
            boolean isOutputTimestampRequired
    ) throws SqlException {
        // generateJoins() keeps the timestamp requirement of the HORIZON JOIN operands on top of
        // the stack while it builds the join. The projection is the output of the join, so it
        // follows the requirement of the enclosing query instead. Otherwise, the projection adds
        // a hidden timestamp column that nothing above it reads, and a UNION ALL branch ends up
        // with more columns than its siblings.
        executionContext.pushTimestampRequiredFlag(isOutputTimestampRequired);
        try {
            // The projection keeps the master's designated timestamp under every spelling that
            // resolves to it. Other virtual SELECTs keep matching the exact column name.
            return generateSelectVirtualWithSubQuery(parentModel, executionContext, factory, true);
        } finally {
            executionContext.popTimestampRequiredFlag();
        }
    }

    private RecordCursorFactory generateIntersectOrExceptAllFactory(
            IQueryModel model,
            SqlExecutionContext executionContext,
            RecordCursorFactory factoryA,
            RecordCursorFactory factoryB,
            ObjList<Function> castFunctionsA,
            ObjList<Function> castFunctionsB,
            RecordMetadata unionMetadata,
            SetRecordCursorFactoryConstructor constructor
    ) throws SqlException {
        writeSymbolAsString.clear();
        valueTypes.clear();
        // Remap symbol columns to string type since that's how recordSink copies them.
        keyTypes.clear();
        for (int i = 0, n = unionMetadata.getColumnCount(); i < n; i++) {
            final int columnType = unionMetadata.getColumnType(i);
            if (isSymbol(columnType)) {
                keyTypes.add(STRING);
                writeSymbolAsString.set(i);
            } else {
                keyTypes.add(columnType);
            }
        }

        entityColumnFilter.of(factoryA.getMetadata().getColumnCount());
        final RecordSink recordSink = RecordSinkFactory.getInstance(
                configuration,
                asm,
                unionMetadata,
                entityColumnFilter,
                writeSymbolAsString
        );

        RecordCursorFactory unionAllFactory = constructor.create(
                configuration,
                unionMetadata,
                factoryA,
                factoryB,
                castFunctionsA,
                castFunctionsB,
                recordSink,
                keyTypes,
                valueTypes
        );

        if (model.getUnionModel().getUnionModel() != null) {
            return generateSetFactory(model.getUnionModel(), unionAllFactory, executionContext, null);
        }
        return unionAllFactory;
    }

    private RecordCursorFactory generateJoinAsof(
            final boolean isSelfJoin,
            final IQueryModel model,
            final IQueryModel slaveModel,
            RecordCursorFactory master,
            final RecordMetadata masterMetadata,
            final CharSequence masterAlias,
            RecordCursorFactory slave,
            final RecordMetadata slaveMetadata
    ) throws SqlException {
        JoinRecordMetadata joinMetadata = null;
        try {
            long toleranceInterval = tolerance(slaveModel, masterMetadata.getTimestampType(), slaveMetadata.getTimestampType());
            CharSequence slaveAlias = slaveModel.getName();

            if (fullFatJoins || !slave.recordCursorSupportsRandomAccess()) {
                return createFullFatJoin(
                        master,
                        masterMetadata,
                        masterAlias,
                        slave,
                        slaveMetadata,
                        slaveAlias,
                        slaveModel.getJoinKeywordPosition(),
                        CREATE_FULL_FAT_AS_OF_JOIN,
                        slaveModel.getJoinContext(),
                        toleranceInterval
                );
            }

            joinMetadata = createJoinMetadata(masterAlias, masterMetadata, slaveAlias, slaveMetadata);
            boolean hasLinearHint = SqlHints.hasAsOfLinearHint(model, masterAlias, slaveAlias);
            if (isKeyedTemporalJoin(masterMetadata, slaveMetadata)) {
                SymbolShortCircuit symbolShortCircuit = createSymbolShortCircuit(masterMetadata, slaveMetadata, isSelfJoin);
                int joinColumnSplit = masterMetadata.getColumnCount();
                JoinContext slaveContext = slaveModel.getJoinContext();
                if (!hasLinearHint) {
                    if (slave.supportsTimeFrameCursor()) {
                        boolean isSingleSymbolJoin = isSingleSymbolJoin(symbolShortCircuit, listColumnFilterA);
                        boolean hasDenseHint = SqlHints.hasAsOfDenseHint(model, masterAlias, slaveModel.getName());
                        if (hasDenseHint) {
                            if (isSingleSymbolJoin) {
                                int slaveSymbolColumnIndex = listColumnFilterA.getColumnIndexFactored(0);
                                return new AsOfJoinDenseSingleSymbolRecordCursorFactory(
                                        configuration,
                                        joinMetadata,
                                        master,
                                        slave,
                                        joinColumnSplit,
                                        slaveSymbolColumnIndex,
                                        (SymbolJoinKeyMapping) symbolShortCircuit,
                                        slaveContext,
                                        toleranceInterval
                                );
                            }
                            int[][] denseSymbolKeyIndices = convertSymbolJoinKeysToInt(masterMetadata, slaveMetadata);
                            return new AsOfJoinDenseRecordCursorFactory(
                                    configuration,
                                    joinMetadata,
                                    master,
                                    createRecordCopierMaster(masterMetadata),
                                    slave,
                                    createRecordCopierSlave(slaveMetadata),
                                    joinColumnSplit,
                                    keyTypes,
                                    slaveContext,
                                    toleranceInterval,
                                    denseSymbolKeyIndices != null ? denseSymbolKeyIndices[0] : null,
                                    denseSymbolKeyIndices != null ? denseSymbolKeyIndices[1] : null
                            );
                        }
                        if (isSingleSymbolJoin) {
                            SymbolJoinKeyMapping symbolJoinKeyMapping = (SymbolJoinKeyMapping) symbolShortCircuit;
                            int slaveSymbolColumnIndex = listColumnFilterA.getColumnIndexFactored(0);
                            boolean hasIndexHint = SqlHints.hasAsOfIndexHint(model, masterAlias, slaveAlias);
                            if (hasIndexHint && slaveMetadata.isColumnIndexed(slaveSymbolColumnIndex)) {
                                return new AsOfJoinIndexedRecordCursorFactory(
                                        configuration,
                                        joinMetadata,
                                        master,
                                        slave,
                                        joinColumnSplit,
                                        slaveSymbolColumnIndex,
                                        symbolJoinKeyMapping,
                                        slaveContext,
                                        toleranceInterval
                                );
                            }
                            boolean hasMemoizedHint = SqlHints.hasAsOfMemoizedHint(model, masterAlias, slaveAlias);
                            boolean hasMemoizedDrivebyHint = SqlHints.hasAsOfMemoizedDrivebyHint(model, masterAlias, slaveAlias);
                            if (hasMemoizedHint || hasMemoizedDrivebyHint) {
                                return new AsOfJoinMemoizedRecordCursorFactory(
                                        configuration,
                                        joinMetadata,
                                        master,
                                        slave,
                                        joinColumnSplit,
                                        slaveSymbolColumnIndex,
                                        symbolJoinKeyMapping,
                                        slaveContext,
                                        toleranceInterval,
                                        hasMemoizedDrivebyHint
                                );
                            }

                            // We're falling back to the default Fast scan. We can still optimize one thing:
                            // join key equality check. Instead of comparing symbols as strings, compare symbol keys.
                            // For that to work, we need code that maps master symbol key to slave symbol key.
                            writeSymbolAsStringA.unset(slaveSymbolColumnIndex);
                            return new AsOfJoinFastRecordCursorFactory(
                                    configuration,
                                    joinMetadata,
                                    master,
                                    new SymbolKeyMappingRecordCopier((SymbolJoinKeyMapping) symbolShortCircuit),
                                    slave,
                                    createRecordCopierSlave(slaveMetadata),
                                    joinColumnSplit,
                                    symbolShortCircuit,
                                    slaveContext,
                                    toleranceInterval,
                                    null,
                                    null
                            );
                        } else {
                            int[][] fastSymbolKeyIndices = convertSymbolJoinKeysToInt(masterMetadata, slaveMetadata);
                            return new AsOfJoinFastRecordCursorFactory(
                                    configuration,
                                    joinMetadata,
                                    master,
                                    createRecordCopierMaster(masterMetadata),
                                    slave,
                                    createRecordCopierSlave(slaveMetadata),
                                    joinColumnSplit,
                                    fastSymbolKeyIndices != null ? NoopSymbolShortCircuit.INSTANCE : symbolShortCircuit,
                                    slaveContext,
                                    toleranceInterval,
                                    fastSymbolKeyIndices != null ? fastSymbolKeyIndices[0] : null,
                                    fastSymbolKeyIndices != null ? fastSymbolKeyIndices[1] : null
                            );
                        }
                    } else if (LegacyRecordCursorFactory.supportsFilterStealing(slave) && slave.getBaseFactory().supportsTimeFrameCursor()) {
                        RecordCursorFactory slaveBase = slave.getBaseFactory();
                        int slaveTimestampIndex = validateAndGetSlaveTimestampIndex(slaveMetadata, slaveBase);

                        Function stolenFilter = slave.getFilter();
                        assert stolenFilter != null;

                        int[][] filteredSymbolKeyIndices = convertSymbolJoinKeysToInt(masterMetadata, slaveMetadata);
                        RecordSink masterCopier = createRecordCopierMaster(masterMetadata);
                        RecordSink slaveCopier = createRecordCopierSlave(slaveMetadata);
                        Record slaveNullRecord = NullRecordFactory.getInstance(slaveMetadata);
                        int columnSplit = masterMetadata.getColumnCount();

                        var compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(slave);
                        var bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(slave);
                        var bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(slave);
                        LegacyRecordCursorFactory.releaseStolenFilter(slave);
                        try {
                            compiledFilter = Misc.free(compiledFilter);
                            bindVarMemory = Misc.free(bindVarMemory);
                            Misc.freeObjList(bindVarFunctions);
                            bindVarFunctions = null;
                            LegacyRecordCursorFactory.halfClose(slave);
                            slave = null;
                            return new FilteredAsOfJoinFastRecordCursorFactory(
                                    configuration,
                                    joinMetadata,
                                    master,
                                    masterCopier,
                                    slaveBase,
                                    slaveCopier,
                                    stolenFilter,
                                    columnSplit,
                                    slaveNullRecord,
                                    null,
                                    slaveTimestampIndex,
                                    toleranceInterval,
                                    filteredSymbolKeyIndices != null ? filteredSymbolKeyIndices[0] : null,
                                    filteredSymbolKeyIndices != null ? filteredSymbolKeyIndices[1] : null
                            );
                        } catch (Throwable th) {
                            Misc.free(compiledFilter, th);
                            Misc.free(bindVarMemory, th);
                            Misc.freeObjList(bindVarFunctions, th);
                            Misc.free(stolenFilter, th);
                            Misc.free(slaveBase, th);
                            slave = null;
                            throw th;
                        }
                    } else if (slave.isProjection()) {
                        RecordCursorFactory projectionBase = slave.getBaseFactory();
                        // We know projectionBase does not support supportsTimeFrameCursor, because
                        // Projections forward this call to its base factory and if we are in this branch
                        // then slave.supportsTimeFrameCursor() returned false in one the previous branches.
                        // There is still chance that projectionBase is just a filter
                        // and its own base supports timeFrameCursor. let's see.
                        if (LegacyRecordCursorFactory.supportsFilterStealing(projectionBase)) {
                            // ok cool, it's used only as a filter.
                            RecordCursorFactory filterStealingBase = projectionBase.getBaseFactory();
                            if (filterStealingBase.supportsTimeFrameCursor()) {
                                IntList stolenCrossIndex = slave.getColumnCrossIndex();
                                assert stolenCrossIndex != null;
                                Function stolenFilter = projectionBase.getFilter();
                                assert stolenFilter != null;

                                // index *after* applying the projection
                                int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
                                assert stolenCrossIndex.get(slaveTimestampIndex) == filterStealingBase.getMetadata().getTimestampIndex();

                                int[][] projFilteredSymbolKeyIndices = convertSymbolJoinKeysToInt(masterMetadata, slaveMetadata);
                                RecordSink masterCopier = createRecordCopierMaster(masterMetadata);
                                RecordSink slaveCopier = createRecordCopierSlave(slaveMetadata);
                                Record slaveNullRecord = NullRecordFactory.getInstance(slaveMetadata);
                                int columnSplit = masterMetadata.getColumnCount();

                                var compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(projectionBase);
                                var bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(projectionBase);
                                var bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(projectionBase);
                                LegacyRecordCursorFactory.releaseStolenFilter(projectionBase);
                                try {
                                    compiledFilter = Misc.free(compiledFilter);
                                    bindVarMemory = Misc.free(bindVarMemory);
                                    Misc.freeObjList(bindVarFunctions);
                                    bindVarFunctions = null;
                                    LegacyRecordCursorFactory.halfClose(projectionBase);
                                    slave = null;
                                    return new FilteredAsOfJoinFastRecordCursorFactory(
                                            configuration,
                                            joinMetadata,
                                            master,
                                            masterCopier,
                                            filterStealingBase,
                                            slaveCopier,
                                            stolenFilter,
                                            columnSplit,
                                            slaveNullRecord,
                                            stolenCrossIndex,
                                            slaveTimestampIndex,
                                            toleranceInterval,
                                            projFilteredSymbolKeyIndices != null ? projFilteredSymbolKeyIndices[0] : null,
                                            projFilteredSymbolKeyIndices != null ? projFilteredSymbolKeyIndices[1] : null
                                    );
                                } catch (Throwable th) {
                                    Misc.free(compiledFilter, th);
                                    Misc.free(bindVarMemory, th);
                                    Misc.freeObjList(bindVarFunctions, th);
                                    Misc.free(stolenFilter, th);
                                    Misc.free(filterStealingBase, th);
                                    slave = null;
                                    throw th;
                                }
                            }
                        }
                    }
                }

                // fallback for keyed join when no optimizations are applicable, or when asof_linear hint is used:
                if (isSingleSymbolJoin(symbolShortCircuit, listColumnFilterA)) {
                    // We're falling back to the default Light scan. We can still optimize one thing:
                    // join key equality check. Instead of comparing symbols as strings, compare symbol keys.
                    // For that to work, we need code that maps master symbol key to slave symbol key.
                    int slaveSymbolColumnIndex = listColumnFilterA.getColumnIndexFactored(0);
                    writeSymbolAsStringA.unset(slaveSymbolColumnIndex);
                    SymbolJoinKeyMapping joinKeyMapping = (SymbolJoinKeyMapping) symbolShortCircuit;
                    keyTypes.clear();
                    keyTypes.add(ColumnType.INT);
                    return new AsOfJoinLightRecordCursorFactory(
                            configuration,
                            joinMetadata,
                            master,
                            slave,
                            keyTypes,
                            new SymbolKeyMappingRecordCopier(joinKeyMapping),
                            createRecordCopierSlave(slaveMetadata),
                            joinKeyMapping,
                            joinColumnSplit,
                            slaveContext,
                            toleranceInterval,
                            null,
                            null
                    );
                } else {
                    int[][] lightSymbolKeyIndices = convertSymbolJoinKeysToInt(masterMetadata, slaveMetadata);
                    return new AsOfJoinLightRecordCursorFactory(
                            configuration,
                            joinMetadata,
                            master,
                            slave,
                            keyTypes,
                            createRecordCopierMaster(masterMetadata),
                            createRecordCopierSlave(slaveMetadata),
                            null,
                            joinColumnSplit,
                            slaveContext,
                            toleranceInterval,
                            lightSymbolKeyIndices != null ? lightSymbolKeyIndices[0] : null,
                            lightSymbolKeyIndices != null ? lightSymbolKeyIndices[1] : null
                    );
                }
            }

            // reaching this point means the join is non-keyed
            if (!hasLinearHint) {
                if (slave.supportsTimeFrameCursor()) {
                    final int columnSplit = masterMetadata.getColumnCount();
                    final JoinRecordMetadata adoptedMetadata = joinMetadata;
                    final RecordCursorFactory adoptedMaster = master;
                    final RecordCursorFactory adoptedSlave = slave;
                    joinMetadata = null;
                    master = null;
                    slave = null;
                    return new AsOfJoinNoKeyFastRecordCursorFactory(
                            configuration,
                            adoptedMetadata,
                            adoptedMaster,
                            adoptedSlave,
                            columnSplit,
                            toleranceInterval
                    );
                }
                if (LegacyRecordCursorFactory.supportsFilterStealing(slave) && slave.getBaseFactory().supportsTimeFrameCursor()) {
                    // Try to steal the filter from the slave. This downgrades to
                    // single-threaded Java-level filtering, so it's only worth it if the filter
                    // selectivity is low. We don't have statistics to tell selectivity, so
                    // we allow the user to disable this with the asof_linear_search hint.
                    RecordCursorFactory slaveBase = slave.getBaseFactory();
                    int slaveTimestampIndex = validateAndGetSlaveTimestampIndex(slaveMetadata, slaveBase);

                    Function stolenFilter = slave.getFilter();
                    assert stolenFilter != null;

                    final int columnSplit = masterMetadata.getColumnCount();
                    final Record slaveNullRecord = NullRecordFactory.getInstance(slaveMetadata);
                    var compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(slave);
                    var bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(slave);
                    var bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(slave);
                    LegacyRecordCursorFactory.releaseStolenFilter(slave);
                    try {
                        compiledFilter = Misc.free(compiledFilter);
                        bindVarMemory = Misc.free(bindVarMemory);
                        Misc.freeObjList(bindVarFunctions);
                        bindVarFunctions = null;
                        LegacyRecordCursorFactory.halfClose(slave);
                    } catch (Throwable th) {
                        Misc.free(compiledFilter, th);
                        Misc.free(bindVarMemory, th);
                        Misc.freeObjList(bindVarFunctions, th);
                        Misc.free(stolenFilter, th);
                        Misc.free(slaveBase, th);
                        slave = null;
                        throw th;
                    }
                    // The join frees the stolen filter and its adopted owners on its own failure.
                    final JoinRecordMetadata adoptedMetadata = joinMetadata;
                    final RecordCursorFactory adoptedMaster = master;
                    joinMetadata = null;
                    master = null;
                    slave = null;
                    return new FilteredAsOfJoinNoKeyFastRecordCursorFactory(
                            configuration,
                            adoptedMetadata,
                            adoptedMaster,
                            slaveBase,
                            stolenFilter,
                            columnSplit,
                            slaveNullRecord,
                            null,
                            slaveTimestampIndex,
                            toleranceInterval
                    );
                }
                if (slave.isProjection()) {
                    RecordCursorFactory projectionBase = slave.getBaseFactory();
                    // We know projectionBase does not support supportsTimeFrameCursor, because
                    // projections forward this call to its base factory, and if we are in this branch,
                    // slave.supportsTimeFrameCursor() returned false in a previous branch.
                    // There is still chance that projectionBase is just a filter
                    // and its own base supports timeFrameCursor. Let's see.
                    if (LegacyRecordCursorFactory.supportsFilterStealing(projectionBase)) {
                        // ok, cool, it's used only as a filter
                        RecordCursorFactory filterStealingBase = projectionBase.getBaseFactory();
                        if (filterStealingBase.supportsTimeFrameCursor()) {
                            IntList stolenCrossIndex = slave.getColumnCrossIndex();
                            assert stolenCrossIndex != null;
                            Function stolenFilter = projectionBase.getFilter();
                            assert stolenFilter != null;

                            // index *after* applying the projection
                            int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
                            assert stolenCrossIndex.get(slaveTimestampIndex) == filterStealingBase.getMetadata().getTimestampIndex();

                            final int columnSplit = masterMetadata.getColumnCount();
                            final Record slaveNullRecord = NullRecordFactory.getInstance(slaveMetadata);
                            var compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(projectionBase);
                            var bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(projectionBase);
                            var bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(projectionBase);
                            LegacyRecordCursorFactory.releaseStolenFilter(projectionBase);
                            try {
                                compiledFilter = Misc.free(compiledFilter);
                                bindVarMemory = Misc.free(bindVarMemory);
                                Misc.freeObjList(bindVarFunctions);
                                bindVarFunctions = null;
                                LegacyRecordCursorFactory.halfClose(projectionBase);
                            } catch (Throwable th) {
                                Misc.free(compiledFilter, th);
                                Misc.free(bindVarMemory, th);
                                Misc.freeObjList(bindVarFunctions, th);
                                Misc.free(stolenFilter, th);
                                Misc.free(filterStealingBase, th);
                                slave = null;
                                throw th;
                            }

                            final JoinRecordMetadata adoptedMetadata = joinMetadata;
                            final RecordCursorFactory adoptedMaster = master;
                            joinMetadata = null;
                            master = null;
                            slave = null;
                            return new FilteredAsOfJoinNoKeyFastRecordCursorFactory(
                                    configuration,
                                    adoptedMetadata,
                                    adoptedMaster,
                                    filterStealingBase,
                                    stolenFilter,
                                    columnSplit,
                                    slaveNullRecord,
                                    stolenCrossIndex,
                                    slaveTimestampIndex,
                                    toleranceInterval
                            );
                        }
                    }
                }
            }
            // fallback for non-keyed join when no optimizations are applicable, or the asof_linear hint is used:
            final int columnSplit = masterMetadata.getColumnCount();
            final JoinRecordMetadata adoptedMetadata = joinMetadata;
            final RecordCursorFactory adoptedMaster = master;
            final RecordCursorFactory adoptedSlave = slave;
            joinMetadata = null;
            master = null;
            slave = null;
            return new AsOfJoinLightNoKeyRecordCursorFactory(
                    adoptedMetadata,
                    adoptedMaster,
                    adoptedSlave,
                    columnSplit,
                    toleranceInterval
            );
        } catch (Throwable t) {
            Misc.free(joinMetadata, t);
            Misc.free(master, t);
            if (slave != master) {
                Misc.free(slave, t);
            }
            throw t;
        }
    }

    private @NotNull RecordCursorFactory generateJoinLt(
            IQueryModel model,
            IQueryModel slaveModel,
            RecordCursorFactory master,
            RecordMetadata masterMetadata,
            CharSequence masterAlias,
            RecordCursorFactory slave,
            RecordMetadata slaveMetadata
    ) throws SqlException {
        JoinRecordMetadata joinMetadata = null;
        try {
            long toleranceInterval = tolerance(slaveModel, masterMetadata.getTimestampType(), slaveMetadata.getTimestampType());
            CharSequence slaveAlias = slaveModel.getName();

            if (!slave.recordCursorSupportsRandomAccess() || fullFatJoins) {
                return createFullFatJoin(
                        master,
                        masterMetadata,
                        masterAlias,
                        slave,
                        slaveMetadata,
                        slaveAlias,
                        slaveModel.getJoinKeywordPosition(),
                        CREATE_FULL_FAT_LT_JOIN,
                        slaveModel.getJoinContext(),
                        toleranceInterval
                );
            }

            joinMetadata = createJoinMetadata(masterAlias, masterMetadata, slaveAlias, slaveMetadata);
            if (isKeyedTemporalJoin(masterMetadata, slaveMetadata)) {
                int[][] ltSymbolKeyIndices = convertSymbolJoinKeysToInt(masterMetadata, slaveMetadata);
                RecordSink masterKeyCopier = createRecordCopierMaster(masterMetadata);
                RecordSink slaveKeyCopier = createRecordCopierSlave(slaveMetadata);
                int columnSplit = masterMetadata.getColumnCount();
                JoinContext joinContext = slaveModel.getJoinContext();
                valueTypes.clear();
                valueTypes.add(LONG);
                return new LtJoinLightRecordCursorFactory(
                        configuration,
                        joinMetadata,
                        master,
                        slave,
                        keyTypes,
                        valueTypes,
                        masterKeyCopier,
                        slaveKeyCopier,
                        columnSplit,
                        joinContext,
                        toleranceInterval,
                        ltSymbolKeyIndices != null ? ltSymbolKeyIndices[0] : null,
                        ltSymbolKeyIndices != null ? ltSymbolKeyIndices[1] : null
                );
            }

            boolean hasLinearHint = SqlHints.hasAsOfLinearHint(model, masterAlias, slaveAlias);
            final int columnSplit = masterMetadata.getColumnCount();
            if (!hasLinearHint && slave.supportsTimeFrameCursor()) {
                final JoinRecordMetadata adoptedMetadata = joinMetadata;
                final RecordCursorFactory adoptedMaster = master;
                final RecordCursorFactory adoptedSlave = slave;
                joinMetadata = null;
                master = null;
                slave = null;
                return new LtJoinNoKeyFastRecordCursorFactory(
                        configuration,
                        adoptedMetadata,
                        adoptedMaster,
                        adoptedSlave,
                        columnSplit,
                        toleranceInterval
                );
            }

            final JoinRecordMetadata adoptedMetadata = joinMetadata;
            final RecordCursorFactory adoptedMaster = master;
            final RecordCursorFactory adoptedSlave = slave;
            joinMetadata = null;
            master = null;
            slave = null;
            return new LtJoinNoKeyRecordCursorFactory(
                    adoptedMetadata,
                    adoptedMaster,
                    adoptedSlave,
                    columnSplit,
                    toleranceInterval
            );
        } catch (Throwable t) {
            Misc.free(joinMetadata, t);
            Misc.free(master, t);
            if (slave != master) {
                Misc.free(slave, t);
            }
            throw t;
        }
    }

    private RecordCursorFactory generateJoins(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        IntList ordered = model.getOrderedJoinModels();
        JoinRecordMetadata joinMetadata = null;
        RecordCursorFactory master = null;
        CharSequence masterAlias = null;
        ObjList<RecordCursorFactory> pendingHorizonSlaves = null;
        ObjList<IQueryModel> pendingHorizonSlaveModels = null;
        ObjList<RecordMetadata> pendingHorizonSlaveProjectionMetadatas = null;
        boolean isHorizonJoinCompleted = false;
        // The loop below pushes the timestamp requirement of each join operand. Capture the
        // requirement of the enclosing query first: it applies to the output of the joins.
        final boolean isOutputTimestampRequired = executionContext.isTimestampRequired();

        try {
            int n = ordered.size();
            assert n > 1;
            // SPLICE JOIN and the single-threaded HORIZON JOIN read their operands by row id. HORIZON JOIN shares a
            // query level only with HORIZON JOINs, so it reads operand 0. Every join factory lacks random access, so
            // SPLICE JOIN reads operand 0 only as the first join.
            final boolean isHorizonJoinLevel = IQueryModel.isHorizonJoin(model);
            final boolean isMasterReadByRowId = isHorizonJoinLevel
                    || joinModels.getQuick(ordered.getQuick(1)).getJoinType() == IQueryModel.JOIN_SPLICE;
            for (int i = 0; i < n; i++) {
                int index = ordered.getQuick(i);
                IQueryModel slaveModel = joinModels.getQuick(index);

                if (i > 0) {
                    executionContext.pushTimestampRequiredFlag(joinsRequiringTimestamp[slaveModel.getJoinType()]);
                    executionContext.popHasInterval();
                    executionContext.pushHasInterval(1);
                } else { // i == 0
                    // This is first model in the sequence of joins
                    // TS requirement is symmetrical on both right and left sides
                    // check if any right-side join requires a timestamp
                    boolean isTimestampRequired = false;
                    for (int k = 1; k < n; k++) {
                        if (joinsRequiringTimestamp[joinModels.getQuick(ordered.getQuick(k)).getJoinType()]) {
                            isTimestampRequired = true;
                            break;
                        }
                    }
                    executionContext.pushTimestampRequiredFlag(isTimestampRequired);
                    // For successive JOIN operations, if the left table requires timestamp,
                    // it must be the timestamp from the first table in the JOIN chain
                    executionContext.pushHasInterval(0);
                    executionContext.pushIntervalModel(null);
                }

                RecordCursorFactory slaveToFree = null;
                Function joinFilter = null;
                Function windowHiFunc = null;
                Function windowLoFunc = null;
                ObjList<Function> perWorkerWindowLoFuncs = null;
                ObjList<Function> perWorkerWindowHiFuncs = null;
                ObjList<GroupByFunction> groupByFunctions = null;
                boolean closeSlaveOnFailure = true;
                try {
                    // Skip synthetic horizon offset model - it's handled as part of HORIZON JOIN
                    if (isHorizonOffsetModel(slaveModel)) {
                        continue;
                    }

                    // UNNEST join - no slave query to compile
                    if (slaveModel.getJoinType() == JOIN_UNNEST) {
                        assert master != null : "UNNEST requires a master factory";
                        final RecordCursorFactory unnestMaster = master;
                        master = null;
                        closeSlaveOnFailure = false;
                        master = generateUnnest(unnestMaster, masterAlias, slaveModel, executionContext);
                        masterAlias = null;
                        // Apply post-UNNEST filter (e.g., WHERE u.val > 3.0)
                        ExpressionNode unnestFilter = slaveModel.getPostJoinWhereClause();
                        if (unnestFilter != null) {
                            master = new FilteredRecordCursorFactory(
                                    master,
                                    compileBooleanFilter(unnestFilter, master.getMetadata(), executionContext)
                            );
                        }
                        continue;
                    }

                    // compile
                    RecordMetadata horizonSlaveProjectionMetadata = null;
                    final IQueryModel previousHorizonSlaveModel = horizonJoinSlaveModel;
                    final IQueryModel previousRowIdOrderByModel = rowIdOrderByModel;
                    final boolean previousRowIdOrderByFrameReaderAbove = isRowIdOrderByFrameReaderAbove;
                    if (slaveModel.getJoinType() == IQueryModel.JOIN_HORIZON) {
                        horizonJoinSlaveModel = slaveModel;
                        while (horizonJoinSlaveModel.getNestedModel() != null) {
                            horizonJoinSlaveModel = horizonJoinSlaveModel.getNestedModel();
                        }
                    }
                    try {
                        if (i == 0 ? isMasterReadByRowId : slaveModel.getJoinType() == IQueryModel.JOIN_SPLICE) {
                            // SqlOptimiser anchors a post-join WHERE at a join, never at the first operand.
                            assert i > 0 || slaveModel.getPostJoinWhereClause() == null;
                            findRowIdOrderByModel(
                                    slaveModel,
                                    index > 0,
                                    i == 0 && isHorizonJoinLevel && executionContext.isParallelHorizonJoinEnabled(),
                                    executionContext.isParallelFilterEnabled()
                            );
                        } else {
                            rowIdOrderByModel = null;
                        }
                        slaveToFree = generateQuery(slaveModel, executionContext, index > 0);
                        if (slaveModel.getJoinType() == IQueryModel.JOIN_HORIZON) {
                            // A filtered subquery may project away filter-only columns. Keep
                            // those columns available to the borrowed filter, and resolve the
                            // join against the expanded metadata before compiling its mappings.
                            while (!slaveToFree.supportsTimeFrameCursor() && slaveToFree.isProjection()) {
                                final RecordCursorFactory base = slaveToFree.getBaseFactory();
                                final IntList crossIndex = slaveToFree.getColumnCrossIndex();
                                final int timestampIndex = slaveToFree.getMetadata().getTimestampIndex();
                                if (crossIndex == null || timestampIndex < 0
                                        || crossIndex.getQuick(timestampIndex) != base.getMetadata().getTimestampIndex()) {
                                    break;
                                }
                                boolean hasRenamedColumn = false;
                                for (int c = 0, count = crossIndex.size(); c < count; c++) {
                                    final CharSequence columnName = slaveToFree.getMetadata().getColumnName(c);
                                    // Projection pruning leaves an unnamed designated timestamp.
                                    final boolean isHiddenTimestamp = columnName.length() == 0
                                            && c == slaveToFree.getMetadata().getTimestampIndex()
                                            && crossIndex.getQuick(c) == base.getMetadata().getTimestampIndex();
                                    if ((!isHiddenTimestamp && !Chars.equals(columnName,
                                            base.getMetadata().getColumnName(crossIndex.getQuick(c))))
                                            || slaveToFree.getMetadata().getColumnType(c)
                                            != base.getMetadata().getColumnType(crossIndex.getQuick(c))) {
                                        hasRenamedColumn = true;
                                        break;
                                    }
                                }
                                if (hasRenamedColumn) {
                                    break;
                                }
                                if (horizonSlaveProjectionMetadata == null) {
                                    // Peeling preserves names, so the outermost projection
                                    // names every column the query may reference.
                                    horizonSlaveProjectionMetadata = slaveToFree.getMetadata();
                                }
                                // Projection cursors have not been opened and own no native
                                // resources; the base remains the sole rollback owner.
                                slaveToFree = base;
                            }
                        }
                    } finally {
                        horizonJoinSlaveModel = previousHorizonSlaveModel;
                        rowIdOrderByModel = previousRowIdOrderByModel;
                        isRowIdOrderByFrameReaderAbove = previousRowIdOrderByFrameReaderAbove;
                    }

                    // check if this is the root of joins
                    if (master == null) {
                        // This is an opportunistic check of order by clause
                        // to determine if we can get away ordering main record source only
                        // Ordering main record source could benefit from rowid access thus
                        // making it faster compared to ordering of join record source that
                        // doesn't allow rowid access.
                        master = slaveToFree;
                        closeSlaveOnFailure = false;
                        masterAlias = slaveModel.getName();
                    } else {
                        // not the root, join to "master"
                        final int joinType = slaveModel.getJoinType();
                        if (isLatestByInput && isRandomAccessLostToStream(master)) {
                            final RecordCursorFactory masterToMaterialize = master;
                            master = null;
                            master = materialize(masterToMaterialize, true);
                        }
                        final RecordMetadata masterMetadata = master.getMetadata();
                        final RecordMetadata slaveMetadata = slaveToFree.getMetadata();

                        switch (joinType) {
                            case IQueryModel.JOIN_CROSS_LEFT:
                            case IQueryModel.JOIN_CROSS_RIGHT:
                            case IQueryModel.JOIN_CROSS_FULL:
                                assert slaveModel.getOuterJoinExpressionClause() != null;
                                joinMetadata = createJoinMetadata(
                                        masterAlias,
                                        masterMetadata,
                                        slaveModel.getName(),
                                        slaveMetadata,
                                        joinType == IQueryModel.JOIN_CROSS_LEFT ? masterMetadata.getTimestampIndex() : -1
                                );
                                joinFilter = compileJoinFilter(slaveModel.getOuterJoinExpressionClause(), joinMetadata, executionContext);
                                // The nested loop rewinds its inner side, the master of a right join, per outer row.
                                if (joinType == IQueryModel.JOIN_CROSS_RIGHT) {
                                    if (master.isRewindRecomputing()) {
                                        final RecordCursorFactory masterToMaterialize = master;
                                        master = null;
                                        master = materialize(masterToMaterialize, true);
                                    }
                                } else if (joinType == IQueryModel.JOIN_CROSS_FULL
                                        ? !slaveToFree.recordCursorSupportsRandomAccess()
                                        : slaveToFree.isRewindRecomputing()) {
                                    final RecordCursorFactory slaveToMaterialize = slaveToFree;
                                    slaveToFree = null;
                                    slaveToFree = materialize(slaveToMaterialize, true);
                                }
                                final Record masterNullRecord = joinType == IQueryModel.JOIN_CROSS_LEFT ? null : NullRecordFactory.getInstance(masterMetadata);
                                final Record slaveNullRecord = joinType == IQueryModel.JOIN_CROSS_RIGHT ? null : NullRecordFactory.getInstance(slaveMetadata);
                                // The nested loop owns its metadata, both sides and the filter from the call on,
                                // freeing them on its own failure; clear the references the catch below would
                                // otherwise free a second time.
                                final RecordMetadata nestedLoopMetadata = joinMetadata;
                                final RecordCursorFactory nestedLoopMaster = master;
                                final RecordCursorFactory nestedLoopSlave = slaveToFree;
                                final Function nestedLoopFilter = joinFilter;
                                joinMetadata = null;
                                master = null;
                                closeSlaveOnFailure = false;
                                joinFilter = null;
                                master = switch (joinType) {
                                    case IQueryModel.JOIN_CROSS_LEFT -> new NestedLoopLeftJoinRecordCursorFactory(
                                            nestedLoopMetadata,
                                            nestedLoopMaster,
                                            nestedLoopSlave,
                                            masterMetadata.getColumnCount(),
                                            nestedLoopFilter,
                                            slaveNullRecord
                                    );
                                    case IQueryModel.JOIN_CROSS_RIGHT -> new NestedLoopRightJoinRecordCursorFactory(
                                            nestedLoopMetadata,
                                            nestedLoopMaster,
                                            nestedLoopSlave,
                                            masterMetadata.getColumnCount(),
                                            nestedLoopFilter,
                                            masterNullRecord
                                    );
                                    case IQueryModel.JOIN_CROSS_FULL -> new NestedLoopFullJoinRecordCursorFactory(
                                            configuration,
                                            nestedLoopMetadata,
                                            nestedLoopMaster,
                                            nestedLoopSlave,
                                            masterMetadata.getColumnCount(),
                                            nestedLoopFilter,
                                            masterNullRecord,
                                            slaveNullRecord
                                    );
                                    default -> throw new AssertionError("unreachable");
                                };
                                masterAlias = null;
                                break;
                            case IQueryModel.JOIN_CROSS:
                                validateOuterJoinExpressions(slaveModel, "CROSS");

                                // Try to detect the markout horizon pattern
                                MarkoutHorizonContext horizonInfo = detectMarkoutHorizonPattern(
                                        masterAlias,
                                        model,
                                        masterMetadata,
                                        master,
                                        slaveModel,
                                        slaveMetadata,
                                        slaveToFree
                                );

                                if (horizonInfo != null) {
                                    if (!master.recordCursorSupportsRandomAccess()) {
                                        final RecordCursorFactory masterToMaterialize = master;
                                        master = null;
                                        master = materialize(masterToMaterialize, true);
                                    }
                                    // Create RecordSink for materializing slave records
                                    entityColumnFilter.of(slaveMetadata.getColumnCount());
                                    RecordSink slaveRecordSink = RecordSinkFactory.getInstance(configuration, asm, slaveMetadata, entityColumnFilter);

                                    // Use the optimized MarkoutHorizonRecordCursorFactory
                                    joinMetadata = createJoinMetadata(masterAlias, masterMetadata, slaveModel.getName(), slaveMetadata, -1);
                                    final int markoutColumnSplit = masterMetadata.getColumnCount();
                                    final JoinRecordMetadata markoutMetadata = joinMetadata;
                                    final RecordCursorFactory markoutMaster = master;
                                    final RecordCursorFactory markoutSlave = slaveToFree;
                                    joinMetadata = null;
                                    master = null;
                                    closeSlaveOnFailure = false;
                                    master = new MarkoutHorizonRecordCursorFactory(
                                            configuration,
                                            markoutMetadata,
                                            markoutMaster,
                                            markoutSlave,
                                            markoutColumnSplit,
                                            horizonInfo.masterTimestampColumnIndex,
                                            horizonInfo.slaveSequenceColumnIndex,
                                            slaveRecordSink
                                    );
                                } else {
                                    // Fall back to standard CrossJoinRecordCursorFactory, which rewinds its slave per master row
                                    if (slaveToFree.isRewindRecomputing()) {
                                        final RecordCursorFactory slaveToMaterialize = slaveToFree;
                                        slaveToFree = null;
                                        slaveToFree = materialize(slaveToMaterialize, true);
                                    }
                                    // Nothing above the join can copy a slave value such as a RECORD, so the master
                                    // gives back the random access and cheap rewind of a hash GROUP BY.
                                    if (!isCopySupported(slaveMetadata) && isRandomAccessLostToStream(master)) {
                                        final RecordCursorFactory masterToMaterialize = master;
                                        master = null;
                                        master = materialize(masterToMaterialize, true);
                                    }
                                    joinMetadata = createJoinMetadata(masterAlias, masterMetadata, slaveModel.getName(), slaveMetadata);
                                    final int crossColumnSplit = masterMetadata.getColumnCount();
                                    final JoinRecordMetadata crossMetadata = joinMetadata;
                                    final RecordCursorFactory crossMaster = master;
                                    final RecordCursorFactory crossSlave = slaveToFree;
                                    joinMetadata = null;
                                    master = null;
                                    closeSlaveOnFailure = false;
                                    master = new CrossJoinRecordCursorFactory(
                                            crossMetadata,
                                            crossMaster,
                                            crossSlave,
                                            crossColumnSplit
                                    );
                                }
                                masterAlias = null;
                                break;
                            case IQueryModel.JOIN_ASOF:
                            case IQueryModel.JOIN_LT:
                                validateBothTimestamps(slaveModel, masterMetadata, slaveMetadata);
                                validateOuterJoinExpressions(slaveModel, joinType == IQueryModel.JOIN_ASOF ? "ASOF" : "LT");
                                validateBothTimestampOrders(master, slaveToFree, slaveModel.getJoinKeywordPosition());
                                // isSelfJoin is imperfect and might generate false negatives when using subqueries:
                                //  - if `true`, the join is a self-join for sure
                                //  - if `false`, the join may or may not be self-join
                                boolean isSelfJoin = isSameTable(master, slaveToFree);
                                processJoinContext(index == 1, isSelfJoin, slaveModel.getJoinContext(), masterMetadata, slaveMetadata);
                                validateTimestampNotInJoinKeys(slaveModel, masterMetadata, slaveMetadata);
                                final boolean isFullFatUnsupported = !fullFatJoins
                                        && !slaveToFree.recordCursorSupportsRandomAccess()
                                        && findUnsupportedFullFatJoinColumn(slaveMetadata, listColumnFilterA) != -1;
                                final boolean isStreamCopied = isRandomAccessLostToStream(slaveToFree)
                                        && (isLatestByInput || (!fullFatJoins && hasMixedJoinKeyTypes(masterMetadata, slaveMetadata)));
                                if ((isFullFatUnsupported || isStreamCopied) && isCopySupported(slaveMetadata)) {
                                    // Light temporal joins retain row IDs. Copy only inputs that the full-fat
                                    // value sink cannot store, or whose keys it would expose in their partner's
                                    // type; compatible inputs keep their per-key state.
                                    final RecordCursorFactory slaveToMaterialize = slaveToFree;
                                    slaveToFree = null;
                                    slaveToFree = materialize(slaveToMaterialize, true);
                                }
                                final RecordCursorFactory temporalMaster = master;
                                final RecordCursorFactory temporalSlave = slaveToFree;
                                master = null;
                                closeSlaveOnFailure = false;
                                master = joinType == IQueryModel.JOIN_ASOF
                                        ? generateJoinAsof(isSelfJoin, model, slaveModel, temporalMaster, masterMetadata, masterAlias, temporalSlave, slaveMetadata)
                                        : generateJoinLt(model, slaveModel, temporalMaster, masterMetadata, masterAlias, temporalSlave, slaveMetadata);
                                masterAlias = null;
                                break;
                            case IQueryModel.JOIN_SPLICE:
                                validateBothTimestamps(slaveModel, masterMetadata, slaveMetadata);
                                validateBothTimestampOrders(master, slaveToFree, slaveModel.getJoinKeywordPosition());
                                validateOuterJoinExpressions(slaveModel, "SPLICE");
                                processJoinContext(index == 1, isSameTable(master, slaveToFree), slaveModel.getJoinContext(), masterMetadata, slaveMetadata);
                                if (isRandomAccessLostToStream(master)) {
                                    final RecordCursorFactory masterToMaterialize = master;
                                    master = null;
                                    master = materialize(masterToMaterialize, true);
                                }
                                if (isRandomAccessLostToStream(slaveToFree)) {
                                    final RecordCursorFactory slaveToMaterialize = slaveToFree;
                                    slaveToFree = null;
                                    slaveToFree = materialize(slaveToMaterialize, true);
                                }
                                if (slaveToFree.recordCursorSupportsRandomAccess() && master.recordCursorSupportsRandomAccess() && !fullFatJoins) {
                                    master = createSpliceJoin(
                                            // splice join result does not have timestamp
                                            createJoinMetadata(masterAlias, masterMetadata, slaveModel.getName(), slaveMetadata, -1),
                                            master,
                                            createRecordCopierMaster(masterMetadata),
                                            slaveToFree,
                                            createRecordCopierSlave(slaveMetadata),
                                            masterMetadata.getColumnCount(),
                                            slaveModel.getJoinContext()
                                    );
                                    // from now on, master owns slave, so we don't have to close it
                                    closeSlaveOnFailure = false;
                                } else {
                                    if (!master.recordCursorSupportsRandomAccess()) {
                                        throw SqlException.position(slaveModel.getJoinKeywordPosition()).put("left side of splice join doesn't support random access");
                                    } else if (!slaveToFree.recordCursorSupportsRandomAccess()) {
                                        throw SqlException.position(slaveModel.getJoinKeywordPosition()).put("right side of splice join doesn't support random access");
                                    } else {
                                        throw SqlException.position(slaveModel.getJoinKeywordPosition()).put("splice join doesn't support full fat mode");
                                    }
                                }
                                // the splice join result carries fully qualified column names, so a
                                // subsequent join must not re-apply the master alias
                                masterAlias = null;
                                break;
                            case IQueryModel.JOIN_WINDOW:
                                validateBothTimestamps(slaveModel, masterMetadata, slaveMetadata);
                                validateBothTimestampOrders(master, slaveToFree, slaveModel.getJoinKeywordPosition());
                                final WindowJoinContext context = slaveModel.getWindowJoinContext();
                                // Convert through the same guard the plain RANGE frame uses: from()
                                // neither checks its multiply for overflow nor its int narrowing for
                                // width, so an out-of-range bound would silently become a different
                                // frame instead of an error.
                                final int masterTimestampType = masterMetadata.getTimestampType();
                                final TimestampDriver timestampDriver = getTimestampDriver(masterTimestampType);
                                long hi = context.getHi();
                                if (!context.isDynamicHi() && context.getHiExprTimeUnit() != 0) {
                                    hi = WindowContextImpl.toTimestampUnits(
                                            masterTimestampType, hi, context.getHiExprTimeUnit(), context.getHiExprPos(), "end");
                                }
                                long lo = context.getLo();
                                if (!context.isDynamicLo() && context.getLoExprTimeUnit() != 0) {
                                    lo = WindowContextImpl.toTimestampUnits(
                                            masterTimestampType, lo, context.getLoExprTimeUnit(), context.getLoExprPos(), "start");
                                }

                                // Compile dynamic bound functions against master metadata.
                                final boolean isDynamicWindow = context.isDynamicLo() || context.isDynamicHi();
                                int loSign = 0;
                                int hiSign = 0;
                                char loTimeUnit = 0;
                                char hiTimeUnit = 0;
                                if (context.isDynamicLo()) {
                                    windowLoFunc = functionParser.parseFunction(context.getLoExpr(), masterMetadata, executionContext);
                                    loSign = context.getLoKind() == WindowJoinContext.PRECEDING ? 1 : -1;
                                    loTimeUnit = context.getLoExprTimeUnit();
                                }
                                if (context.isDynamicHi()) {
                                    windowHiFunc = functionParser.parseFunction(context.getHiExpr(), masterMetadata, executionContext);
                                    hiSign = context.getHiKind() == WindowJoinContext.FOLLOWING ? 1 : -1;
                                    hiTimeUnit = context.getHiExprTimeUnit();
                                }

                                if (!isDynamicWindow && hi < lo * -1) {
                                    throw SqlException.position(Math.max(context.getHiExprPos(), context.getLoExprPos())).put("WINDOW join hi value cannot be less than lo value");
                                }

                                // For multiple consecutive window joins:
                                // - Intermediate window joins return metadata combining master metadata + aggregated columns from current slave model
                                // - The last window join returns metadata mapped according to the final projection
                                final boolean isLastWindowJoin = i + 1 == n;
                                processJoinContext(index == 1, isSameTable(master, slaveToFree), slaveModel.getJoinContext(), masterMetadata, slaveMetadata);
                                joinMetadata = createJoinMetadata(masterAlias, masterMetadata, slaveModel.getName(), slaveMetadata, masterMetadata.getTimestampIndex());
                                masterAlias = null;
                                ObjList<QueryColumn> aggregateCols = new ObjList<>();
                                final int splitIndex = masterMetadata.getColumnCount();
                                int timestampIndex = -1;
                                IntList columnIndex = null;
                                final IQueryModel aggModel = context.getParentModel();
                                final ObjList<QueryColumn> columns = aggModel.getColumns();

                                if (!isLastWindowJoin) {
                                    // intermediate window join - keep only aggregate columns
                                    for (int j = 0, m = columns.size(); j < m; j++) {
                                        ExpressionNode ast = columns.get(j).getAst();
                                        if (!functionParser.getFunctionFactoryCache().isGroupBy(ast.token)) {
                                            int colIndex = SqlUtil.getColumnIndexQuiet(joinMetadata, ast.token);
                                            if (colIndex >= splitIndex) {
                                                throw SqlException.position(ast.position).put("WINDOW join cannot reference right table non-aggregate column: ").put(ast.token);
                                            }
                                        } else {
                                            sqlNodeStack.clear();
                                            windowJoinColCheckVisitor.of(joinMetadata);
                                            traversalAlgo.traverse(ast, windowJoinColCheckVisitor);
                                            if (windowJoinColCheckVisitor.shouldInclude) {
                                                QueryColumn column = columns.get(j);
                                                aggregateCols.add(columns.get(j));
                                                aggModel.replaceColumn(j, SqlUtil.nextColumn(queryColumnPool, expressionNodePool, column.getAlias(), column.getAlias(), column.isIncludeIntoWildcard(), ast.position));
                                            } else if (windowJoinColCheckVisitor.hasIncludeCol) {
                                                throw SqlException.position(ast.position).put("WINDOW join aggregate function cannot reference columns from multiple models");
                                            }
                                        }
                                    }
                                } else {
                                    columnIndex = new IntList(columns.size());
                                    int groupByCnt = 0;

                                    // validate columns in aggregate model
                                    for (int j = 0, m = columns.size(); j < m; j++) {
                                        final ExpressionNode ast = columns.get(j).getAst();
                                        if (!functionParser.getFunctionFactoryCache().isGroupBy(ast.token)) {
                                            int colIndex = SqlUtil.getColumnIndexQuiet(joinMetadata, ast.token);
                                            if (colIndex == -1) {
                                                throw SqlException.invalidColumn(ast.position, ast.token);
                                            }
                                            if (colIndex >= splitIndex) {
                                                throw SqlException.position(ast.position).put("WINDOW join cannot reference right table non-aggregate column: ").put(ast.token);
                                            }
                                            // outerProjectionMetadata is indexed by projection position, so the
                                            // designated timestamp is the first projection slot that holds it.
                                            if (colIndex == masterMetadata.getTimestampIndex() && timestampIndex == -1) {
                                                timestampIndex = j;
                                            }
                                            columnIndex.add(colIndex);
                                        } else {
                                            columnIndex.add(splitIndex + groupByCnt);
                                            groupByCnt++;
                                            aggregateCols.add(columns.get(j));
                                        }
                                    }

                                    if (columnIndex.size() == splitIndex + groupByCnt) {
                                        boolean skipColumnIndex = true;
                                        for (int j = 0, m = columnIndex.size(); j < m; j++) {
                                            if (j != columnIndex.getQuick(j)) {
                                                skipColumnIndex = false;
                                                break;
                                            }
                                        }
                                        if (skipColumnIndex) {
                                            columnIndex = null;
                                        }
                                    }
                                }

                                // assemble groupBy function
                                keyTypes.clear();
                                valueTypes.clear();
                                listColumnFilterA.clear();
                                final int columnCount = isLastWindowJoin ? columns.size() : aggregateCols.size();
                                groupByFunctions = new ObjList<>(columnCount);
                                final ObjList<Function> innerProjectionFunctions = new ObjList<>(columnCount);
                                final ObjList<Function> outerProjectionFunctions = new ObjList<>(columnCount);
                                GenericRecordMetadata outerProjectionMetadata = new GenericRecordMetadata();
                                final IntList projectionFunctionFlags = new IntList(columnCount);
                                GroupByUtils.assembleGroupByFunctions(
                                        functionParser,
                                        sqlNodeStack,
                                        aggModel,
                                        executionContext,
                                        joinMetadata,
                                        masterMetadata.getTimestampIndex(),
                                        false,
                                        true,
                                        groupByFunctions,
                                        groupByFunctionPositions,
                                        outerProjectionFunctions,
                                        innerProjectionFunctions,
                                        recordFunctionPositions,
                                        projectionFunctionFlags,
                                        outerProjectionMetadata,
                                        valueTypes,
                                        keyTypes,
                                        listColumnFilterA,
                                        null,
                                        validateSampleByFillType,
                                        isLastWindowJoin ? columns : aggregateCols,
                                        null
                                );
                                // SqlOptimiser rejects GROUP BY with WINDOW JOIN, so GROUPING() never has grouping sets here.
                                guardAgainstGroupingFunctionWithoutGroupingSets(groupByFunctions);

                                if (!isLastWindowJoin) {
                                    final GenericRecordMetadata metadata = GenericRecordMetadata.copyOfNew(joinMetadata, splitIndex);
                                    for (int j = 0, m = outerProjectionMetadata.getColumnCount(); j < m; j++) {
                                        metadata.add(outerProjectionMetadata.getColumnMetadata(j));
                                    }
                                    outerProjectionMetadata = metadata;
                                } else {
                                    outerProjectionMetadata.setTimestampIndex(timestampIndex);
                                }

                                ExpressionNode node = slaveModel.getOuterJoinExpressionClause();
                                // try to extract symbols equal function from join filter
                                int leftSymbolIndex = -1;
                                int rightSymbolIndex = -1;
                                ExpressionNode parent = null;
                                if (node != null && !isDynamicWindow) {
                                    // Only extract symbol equality for the fast path.
                                    // When isDynamicWindow, the general path handles all filtering via joinFilter.
                                    final int columnSplit = master.getMetadata().getColumnCount();
                                    ExpressionNode nn = node;
                                    sqlNodeStack.clear();
                                    sqlNodeStack2.clear();
                                    boolean isLeft = false;
                                    while (!sqlNodeStack.isEmpty() || nn != null) {
                                        if (nn != null) {
                                            if (Chars.equals(nn.token, "=")) {
                                                final ExpressionNode l = nn.lhs;
                                                final ExpressionNode r = nn.rhs;
                                                if (l != null && r != null && l.type == ExpressionNode.LITERAL && r.type == ExpressionNode.LITERAL) {
                                                    final int leftColumnIndex = SqlUtil.getColumnIndexQuiet(joinMetadata, l.token);
                                                    final int rightColumnIndex = SqlUtil.getColumnIndexQuiet(joinMetadata, r.token);
                                                    if (leftColumnIndex >= 0 && rightColumnIndex >= 0) {
                                                        final boolean leftIsSymbol = joinMetadata.getColumnType(leftColumnIndex) == ColumnType.SYMBOL;
                                                        final boolean rightIsSymbol = joinMetadata.getColumnType(rightColumnIndex) == ColumnType.SYMBOL;
                                                        final boolean leftIsMaster = leftColumnIndex < columnSplit;
                                                        final boolean rightIsMaster = rightColumnIndex < columnSplit;
                                                        isLeft = parent != null && parent.lhs == nn;

                                                        // Both sides must expose a static symbol table; the fast path
                                                        // enumerates master symbols up front to build the slave lookup map.
                                                        if (leftIsSymbol && rightIsSymbol && leftIsMaster != rightIsMaster
                                                                && joinMetadata.isSymbolTableStatic(leftColumnIndex)
                                                                && joinMetadata.isSymbolTableStatic(rightColumnIndex)) {
                                                            leftSymbolIndex = leftIsMaster ? leftColumnIndex : rightColumnIndex;
                                                            rightSymbolIndex = leftIsMaster ? rightColumnIndex : leftColumnIndex;
                                                            rightSymbolIndex = rightSymbolIndex - columnSplit;
                                                            break;
                                                        }
                                                    }
                                                }
                                                nn = null;
                                            } else if (Chars.equals(nn.token, "and")) {
                                                if (nn.rhs != null) {
                                                    sqlNodeStack.push(nn.rhs);
                                                    sqlNodeStack2.push(nn);
                                                }
                                                parent = nn;
                                                nn = nn.lhs;
                                            } else {
                                                nn = null;
                                            }
                                        } else {
                                            nn = sqlNodeStack.poll();
                                            parent = sqlNodeStack2.pop();
                                        }
                                    }

                                    if (leftSymbolIndex != -1) {
                                        // extract success!
                                        if (parent != null && Chars.equals(parent.token, "and")) {
                                            if (isLeft) {
                                                parent.copyFrom(parent.rhs);
                                            } else {
                                                parent.copyFrom(parent.lhs);
                                            }
                                            parent = node;
                                        } else {
                                            parent = null;
                                        }
                                    } else {
                                        parent = node;
                                    }
                                    if (parent != null) {
                                        joinFilter = compileJoinFilter(parent, joinMetadata, executionContext);
                                    }
                                } else if (node != null) {
                                    // Dynamic window: compile the full filter without symbol extraction,
                                    // since the fast path (WindowJoinFastRecordCursorFactory) is not used.
                                    joinFilter = compileJoinFilter(node, joinMetadata, executionContext);
                                }

                                if (joinFilter != null && joinFilter.isConstant()) {
                                    joinFilter.init(null, executionContext);
                                    if (!joinFilter.getBool(null)) {
                                        // An empty window still has a value for some aggregates, e.g. count() is 0,
                                        // isOrdered() is true and haversine_dist_deg() is 0.0. Spliced column k maps
                                        // to groupByFunctions[k] only when every aggregate column assembled into a
                                        // group-by function. When an aggregate folds to a constant, the lists no
                                        // longer line up, and the shortcut keeps NULL mode.
                                        final IntList emptyValueTypes = new IntList();
                                        final LongList emptyValues = groupByFunctions.size() == aggregateCols.size()
                                                ? GroupByUtils.computeNonNullEmptyValues(groupByFunctions, valueTypes.getColumnCount(), emptyValueTypes)
                                                : null;
                                        final IntList spliceEmptyValueTypes = emptyValues != null ? emptyValueTypes : null;
                                        RecordCursorFactory factory;
                                        if (isLastWindowJoin) {
                                            if (columnIndex == null) {
                                                factory = new ExtraNullColumnCursorFactory(outerProjectionMetadata, masterMetadata.getColumnCount(), master, emptyValues, spliceEmptyValueTypes);
                                            } else {
                                                // SelectedRecordCursorFactory exposes outerProjectionMetadata and reads the splice by index, so
                                                // spliced column k takes the projection slot that maps to it, the metadata the regular path
                                                // reports. A parallel Top K peels the SelectedRecord and prints its sort keys by the splice's
                                                // column names, so the splice names no column in a way the query does not.
                                                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                                                for (int c = 0; c < splitIndex; c++) {
                                                    metadata.add(spliceMasterColumnMetadata(masterMetadata, c, outerProjectionMetadata, columnIndex));
                                                }
                                                metadata.setTimestampIndex(masterMetadata.getTimestampIndex());
                                                for (int j = 0, m = columnIndex.size(); j < m; j++) {
                                                    if (columnIndex.getQuick(j) >= splitIndex) {
                                                        metadata.add(outerProjectionMetadata.getColumnMetadata(j));
                                                    }
                                                }
                                                factory = new LegacySelectedRecordCursorFactory(outerProjectionMetadata, columnIndex,
                                                        new ExtraNullColumnCursorFactory(metadata, splitIndex, master, emptyValues, spliceEmptyValueTypes));
                                            }
                                        } else {
                                            factory = new ExtraNullColumnCursorFactory(outerProjectionMetadata, masterMetadata.getColumnCount(), master, emptyValues, spliceEmptyValueTypes);
                                        }

                                        Misc.free(slaveToFree);
                                        Misc.free(joinMetadata);
                                        Misc.free(joinFilter);
                                        Misc.free(windowLoFunc);
                                        Misc.free(windowHiFunc);
                                        Misc.freeObjList(groupByFunctions);
                                        master = factory;
                                        break;
                                    } else {
                                        joinFilter = Misc.free(joinFilter);
                                        parent = null;
                                    }
                                }

                                // check that all group by functions can be vectorized
                                boolean allVectorized = joinFilter == null;
                                if (allVectorized) {
                                    if (aggregateCols.size() == 0) {
                                        allVectorized = false;
                                    } else {
                                        windowJoinAggColumnVectorizedCheck.of(joinMetadata, splitIndex);
                                        for (int j = 0, m = groupByFunctions.size(); j < m; j++) {
                                            var func = groupByFunctions.getQuick(j);
                                            if (!func.supportsBatchComputation()) {
                                                allVectorized = false;
                                                break;
                                            }
                                            traversalAlgo.traverse(aggregateCols.get(j).getAst(), windowJoinAggColumnVectorizedCheck);
                                            if (!windowJoinAggColumnVectorizedCheck.vectorized) {
                                                allVectorized = false;
                                                break;
                                            }
                                        }
                                    }
                                }

                                // is parallel windowJoin?
                                final boolean parallelWindowJoinEnabled = executionContext.isParallelWindowJoinEnabled();
                                final boolean masterSupportsPageFrames = master.supportsPageFrameCursor()
                                        || (LegacyRecordCursorFactory.supportsFilterStealing(master) && master.getBaseFactory().supportsPageFrameCursor());
                                if (parallelWindowJoinEnabled
                                        && masterSupportsPageFrames
                                        && GroupByUtils.isParallelismSupported(groupByFunctions)
                                        && slaveToFree.supportsConcurrentTimeFrameCursor()) {
                                    // try to steal master filter
                                    CompiledFilter compiledFilter = null;
                                    MemoryCARW bindVarMemory = null;
                                    ObjList<Function> bindVarFunctions = null;
                                    Function masterFilter = null;
                                    ExpressionNode masterFilterExpr = null;
                                    IntHashSet masterFilterUsedColumnIndexes = null;
                                    // Ownership of the four stolen handles between halfClose() and the
                                    // factory constructor. halfClose() deliberately frees none of them -
                                    // it hands them to the window-join factory - so until the constructor
                                    // takes them they belong to nobody but this frame, and the enclosing
                                    // catch frees only master.
                                    boolean isFilterStolen = false;
                                    boolean isStolenFilterAdopted = false;
                                    try {
                                        // Steal only when the master cannot provide page frames itself:
                                        // the runtime-const gate supports both, and its passthrough
                                        // (zero per-row filter cost, empty frames when false) dominates
                                        // a stolen per-row filter.
                                        if (!master.supportsPageFrameCursor() && LegacyRecordCursorFactory.supportsFilterStealing(master) && master.getBaseFactory().supportsPageFrameCursor()) {
                                            RecordCursorFactory filterFactory = master;
                                            compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                                            bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                                            bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                                            masterFilter = filterFactory.getFilter();
                                            masterFilterExpr = LegacyRecordCursorFactory.getStealFilterExpr(filterFactory);
                                            masterFilterUsedColumnIndexes = new IntHashSet();
                                            // Read the base metadata through filterFactory rather than
                                            // reassigning master first: allocating the set or walking the
                                            // filter expression can throw, and while master still points at
                                            // filterFactory the enclosing catch frees the whole factory -
                                            // handles included. Closing it here instead would double-free
                                            // the base, which master would point at.
                                            collectColumnIndexes(sqlNodeStack, filterFactory.getBaseFactory().getMetadata(), masterFilterExpr, masterFilterUsedColumnIndexes);
                                            // Commit the steal. halfClose() CAN throw - it rethrows
                                            // whatever its own cleanup failed with - and then the steal
                                            // simply does not happen, while the cleanup contract holds:
                                            // isFilterStolen is still false, so the catch below leaves
                                            // the four handles to their owner, and master still points
                                            // at filterFactory, so the outer catch closes that whole
                                            // factory exactly once - handles included, nothing
                                            // double-freed. That close re-runs the cleanup halfClose()
                                            // had already half-done, which is idempotent - see
                                            // AsyncFilteredRecordCursorFactoryCleanupTest, which
                                            // repeats the same cleanup after a failure under
                                            // assertMemoryLeak. The two statements after the call - the
                                            // master reassignment and setting isFilterStolen - cannot
                                            // throw, so once halfClose() returns the steal commits in
                                            // full.
                                            LegacyRecordCursorFactory.halfClose(filterFactory);
                                            master = filterFactory.getBaseFactory();
                                            isFilterStolen = true;
                                        }

                                        // WINDOW JOIN tasks are "heavy", hence smaller frame sizes
                                        master.changePageFrameSizes(configuration.getSqlSmallPageFrameMinRows(), configuration.getSqlSmallPageFrameMaxRows());
                                        if (leftSymbolIndex != -1 && !isDynamicWindow) {
                                            assert rightSymbolIndex != -1;
                                            // Build the per-worker clones into locals first, freeing earlier
                                            // ones if a later build throws (the factory ctor never runs to
                                            // adopt them). Then null-transfer joinFilter / groupByFunctions,
                                            // which the factory now frees on its own failure, so the enclosing
                                            // catch does not double-free them. Nothing between the null-out and
                                            // the ctor call can throw.
                                            ObjList<Function> fastWorkerJoinFilters = null;
                                            ObjList<ObjList<GroupByFunction>> fastWorkerGroupByFuncs = null;
                                            ObjList<Function> fastWorkerMasterFilters = null;
                                            final IntList fastArgumentColumns;
                                            final AsyncFilterResources fastFilterResources;
                                            try {
                                                fastWorkerJoinFilters = compileWorkerFiltersConditionally(
                                                        executionContext,
                                                        joinFilter,
                                                        executionContext.getSharedQueryWorkerCount(),
                                                        parent,
                                                        joinMetadata
                                                );
                                                fastWorkerGroupByFuncs = compileWorkerGroupByFunctionsConditionally(
                                                        executionContext,
                                                        isLastWindowJoin ? columns : aggregateCols,
                                                        innerProjectionFunctions,
                                                        executionContext.getSharedQueryWorkerCount(),
                                                        joinMetadata,
                                                        projectionFunctionFlags
                                                );
                                                fastWorkerMasterFilters = compileWorkerFiltersConditionally(
                                                        executionContext,
                                                        masterFilter,
                                                        executionContext.getSharedQueryWorkerCount(),
                                                        masterFilterExpr,
                                                        master.getMetadata()
                                                );
                                                fastArgumentColumns = LegacyRuntimeArguments.argumentColumns(allVectorized, groupByFunctions);
                                                fastFilterResources = LegacyRuntimeArguments.filterResources(
                                                        compiledFilter,
                                                        bindVarMemory,
                                                        bindVarFunctions,
                                                        masterFilter,
                                                        masterFilterUsedColumnIndexes,
                                                        fastWorkerMasterFilters
                                                );
                                            } catch (Throwable th) {
                                                Misc.freeObjList(fastWorkerMasterFilters, th);
                                                Misc.freeObjList(fastWorkerJoinFilters, th);
                                                if (fastWorkerGroupByFuncs != null) {
                                                    for (int wi = 0, wn = fastWorkerGroupByFuncs.size(); wi < wn; wi++) {
                                                        PerWorkerFunctionList.close(fastWorkerGroupByFuncs.getQuick(wi), th);
                                                    }
                                                }
                                                throw th;
                                            }
                                            final JoinRecordMetadata fastJoinMetadata = joinMetadata;
                                            final RecordCursorFactory fastMaster = master;
                                            final RecordCursorFactory fastSlave = slaveToFree;
                                            final Function fastJoinFilter = joinFilter;
                                            final ObjList<GroupByFunction> fastGroupByFunctions = groupByFunctions;
                                            joinMetadata = null;
                                            master = null;
                                            closeSlaveOnFailure = false;
                                            joinFilter = null;
                                            groupByFunctions = null;
                                            // Both constructors free every adopted handle on their
                                            // own failure, so hand ownership over BEFORE the call.
                                            isStolenFilterAdopted = true;
                                            master = new AsyncWindowJoinFastRecordCursorFactory(
                                                    executionContext.getCairoEngine(),
                                                    configuration,
                                                    asm,
                                                    executionContext.getMessageBus(),
                                                    fastJoinMetadata,
                                                    outerProjectionMetadata,
                                                    columnIndex,
                                                    fastMaster,
                                                    fastSlave,
                                                    fastJoinFilter,
                                                    fastWorkerJoinFilters,
                                                    context.isIncludePrevailing(),
                                                    leftSymbolIndex,
                                                    rightSymbolIndex,
                                                    lo,
                                                    hi,
                                                    valueTypes,
                                                    fastGroupByFunctions,
                                                    fastWorkerGroupByFuncs,
                                                    fastFilterResources,
                                                    fastArgumentColumns,
                                                    reduceTaskFactory,
                                                    executionContext.getSharedQueryWorkerCount()
                                            );
                                        } else {
                                            perWorkerWindowLoFuncs = compileWorkerFunctionsConditionally(
                                                    executionContext,
                                                    windowLoFunc,
                                                    executionContext.getSharedQueryWorkerCount(),
                                                    context.getLoExpr(),
                                                    masterMetadata
                                            );
                                            perWorkerWindowHiFuncs = compileWorkerFunctionsConditionally(
                                                    executionContext,
                                                    windowHiFunc,
                                                    executionContext.getSharedQueryWorkerCount(),
                                                    context.getHiExpr(),
                                                    masterMetadata
                                            );
                                            // Build the per-worker clones into locals (freeing earlier ones on
                                            // a later build's throw), then null-transfer every owner resource
                                            // the factory now frees on its own failure so the enclosing catch
                                            // does not double-free them. The window-func builds above precede
                                            // this: their throw is still covered by the enclosing catch, which
                                            // owns them until the null-out below. Nothing between the null-out
                                            // and the ctor call can throw.
                                            ObjList<Function> stdWorkerJoinFilters = null;
                                            ObjList<ObjList<GroupByFunction>> stdWorkerGroupByFuncs = null;
                                            ObjList<Function> stdWorkerMasterFilters = null;
                                            final IntList stdArgumentColumns;
                                            final AsyncFilterResources stdFilterResources;
                                            try {
                                                stdWorkerJoinFilters = compileWorkerFiltersConditionally(
                                                        executionContext,
                                                        joinFilter,
                                                        executionContext.getSharedQueryWorkerCount(),
                                                        node,
                                                        joinMetadata
                                                );
                                                stdWorkerGroupByFuncs = compileWorkerGroupByFunctionsConditionally(
                                                        executionContext,
                                                        isLastWindowJoin ? columns : aggregateCols,
                                                        innerProjectionFunctions,
                                                        executionContext.getSharedQueryWorkerCount(),
                                                        joinMetadata,
                                                        projectionFunctionFlags
                                                );
                                                stdWorkerMasterFilters = compileWorkerFiltersConditionally(
                                                        executionContext,
                                                        masterFilter,
                                                        executionContext.getSharedQueryWorkerCount(),
                                                        masterFilterExpr,
                                                        master.getMetadata()
                                                );
                                                stdArgumentColumns = LegacyRuntimeArguments.argumentColumns(allVectorized, groupByFunctions);
                                                stdFilterResources = LegacyRuntimeArguments.filterResources(
                                                        compiledFilter,
                                                        bindVarMemory,
                                                        bindVarFunctions,
                                                        masterFilter,
                                                        masterFilterUsedColumnIndexes,
                                                        stdWorkerMasterFilters
                                                );
                                            } catch (Throwable th) {
                                                Misc.freeObjList(stdWorkerMasterFilters, th);
                                                Misc.freeObjList(stdWorkerJoinFilters, th);
                                                if (stdWorkerGroupByFuncs != null) {
                                                    for (int wi = 0, wn = stdWorkerGroupByFuncs.size(); wi < wn; wi++) {
                                                        PerWorkerFunctionList.close(stdWorkerGroupByFuncs.getQuick(wi), th);
                                                    }
                                                }
                                                throw th;
                                            }
                                            final JoinRecordMetadata stdJoinMetadata = joinMetadata;
                                            final RecordCursorFactory stdMaster = master;
                                            final RecordCursorFactory stdSlave = slaveToFree;
                                            final Function stdJoinFilter = joinFilter;
                                            final ObjList<GroupByFunction> stdGroupByFunctions = groupByFunctions;
                                            final Function stdWindowLoFunc = windowLoFunc;
                                            final Function stdWindowHiFunc = windowHiFunc;
                                            final ObjList<Function> stdPerWorkerWindowLoFuncs = perWorkerWindowLoFuncs;
                                            final ObjList<Function> stdPerWorkerWindowHiFuncs = perWorkerWindowHiFuncs;
                                            joinMetadata = null;
                                            master = null;
                                            closeSlaveOnFailure = false;
                                            joinFilter = null;
                                            groupByFunctions = null;
                                            windowLoFunc = null;
                                            windowHiFunc = null;
                                            perWorkerWindowLoFuncs = null;
                                            perWorkerWindowHiFuncs = null;
                                            // See the note on the fast sibling above: ownership moves
                                            // to the constructor, so flag it before the call.
                                            isStolenFilterAdopted = true;
                                            master = new AsyncWindowJoinRecordCursorFactory(
                                                    executionContext.getCairoEngine(),
                                                    configuration,
                                                    asm,
                                                    executionContext.getMessageBus(),
                                                    stdJoinMetadata,
                                                    outerProjectionMetadata,
                                                    columnIndex,
                                                    stdMaster,
                                                    stdSlave,
                                                    context.isIncludePrevailing(),
                                                    stdJoinFilter,
                                                    stdWorkerJoinFilters,
                                                    lo,
                                                    hi,
                                                    stdWindowLoFunc,
                                                    stdWindowHiFunc,
                                                    stdPerWorkerWindowLoFuncs,
                                                    stdPerWorkerWindowHiFuncs,
                                                    loSign,
                                                    hiSign,
                                                    loTimeUnit,
                                                    hiTimeUnit,
                                                    isDynamicWindow ? timestampDriver : null,
                                                    valueTypes,
                                                    stdGroupByFunctions,
                                                    stdWorkerGroupByFuncs,
                                                    stdFilterResources,
                                                    stdArgumentColumns,
                                                    reduceTaskFactory,
                                                    executionContext.getSharedQueryWorkerCount()
                                            );
                                        }
                                    } catch (Throwable th) {
                                        if (isFilterStolen && !isStolenFilterAdopted) {
                                            // halfClose() released the filter factory's own cursors and
                                            // frame sequence but deliberately kept these four alive for
                                            // the window-join factory, which never took them. Closing the
                                            // filter factory instead would double-free both those and the
                                            // base factory that master now points at, so free exactly the
                                            // four. The base factory stays with master for the catch below.
                                            // Suppress cleanup failures into th rather than reassigning
                                            // it: a reassigned catch parameter loses precise rethrow and
                                            // would force Throwable onto every caller's signature.
                                            Misc.free(masterFilter, th);
                                            Misc.free(compiledFilter, th);
                                            Misc.free(bindVarMemory, th);
                                            Misc.freeObjList(bindVarFunctions, th);
                                        }
                                        throw th;
                                    }
                                    executionContext.storeTelemetry(TelemetryEvent.PARALLEL_WINDOW_JOIN, TelemetryOrigin.NO_MATTERS);
                                } else if (slaveToFree.supportsTimeFrameCursor()) {
                                    // Both serial constructors adopt joinFilter and groupByFunctions -
                                    // and the general one below also adopts the window functions - so
                                    // their _close() frees them, and each closes itself on its own ctor
                                    // failure. Null those fields BEFORE the call, exactly as the
                                    // parallel siblings above do: transferring afterwards leaves the
                                    // catch below free to close them a second time, and
                                    // Function.close() carries no idempotency guarantee.
                                    // groupByFunctions belongs in that transfer. The catch owns it only
                                    // on failure, so leaving it behind gives the success path no owner
                                    // at all - the cursor merely clears the list - and every aggregate
                                    // that allocates in its constructor leaks.
                                    if (leftSymbolIndex != -1 && !isDynamicWindow) {
                                        final IntList serialArgumentColumns = LegacyRuntimeArguments.argumentColumns(allVectorized, groupByFunctions);
                                        final JoinRecordMetadata serialJoinMetadata = joinMetadata;
                                        final RecordCursorFactory serialMaster = master;
                                        final RecordCursorFactory serialSlave = slaveToFree;
                                        final Function serialJoinFilter = joinFilter;
                                        final ObjList<GroupByFunction> serialGroupByFunctions = groupByFunctions;
                                        joinMetadata = null;
                                        master = null;
                                        closeSlaveOnFailure = false;
                                        joinFilter = null;
                                        groupByFunctions = null;
                                        master = new WindowJoinFastRecordCursorFactory(
                                                asm,
                                                configuration,
                                                outerProjectionMetadata,
                                                serialJoinMetadata,
                                                serialMaster,
                                                serialSlave,
                                                columnIndex,
                                                context.isIncludePrevailing(),
                                                lo,
                                                hi,
                                                serialGroupByFunctions,
                                                valueTypes,
                                                rightSymbolIndex,
                                                leftSymbolIndex,
                                                serialJoinFilter,
                                                serialArgumentColumns
                                        );
                                    } else {
                                        final JoinRecordMetadata serialJoinMetadata = joinMetadata;
                                        final RecordCursorFactory serialMaster = master;
                                        final RecordCursorFactory serialSlave = slaveToFree;
                                        final Function serialJoinFilter = joinFilter;
                                        final Function serialWindowLoFunc = windowLoFunc;
                                        final Function serialWindowHiFunc = windowHiFunc;
                                        final ObjList<GroupByFunction> serialGroupByFunctions = groupByFunctions;
                                        joinMetadata = null;
                                        master = null;
                                        closeSlaveOnFailure = false;
                                        joinFilter = null;
                                        windowLoFunc = null;
                                        windowHiFunc = null;
                                        groupByFunctions = null;
                                        master = new WindowJoinRecordCursorFactory(
                                                asm,
                                                configuration,
                                                outerProjectionMetadata,
                                                serialJoinMetadata,
                                                serialMaster,
                                                serialSlave,
                                                context.isIncludePrevailing(),
                                                columnIndex,
                                                lo,
                                                hi,
                                                serialWindowLoFunc,
                                                serialWindowHiFunc,
                                                loSign,
                                                hiSign,
                                                loTimeUnit,
                                                hiTimeUnit,
                                                isDynamicWindow ? timestampDriver : null,
                                                serialGroupByFunctions,
                                                valueTypes,
                                                serialJoinFilter
                                        );
                                    }
                                    executionContext.storeTelemetry(TelemetryEvent.SINGLE_THREAD_WINDOW_JOIN, TelemetryOrigin.NO_MATTERS);
                                } else {
                                    throw unsupportedTimeFrameSlave(
                                            slaveModel,
                                            "right side of window join",
                                            false,
                                            "right side of window join must be a table, not sub-query"
                                    );
                                }
                                break;
                            case IQueryModel.JOIN_HORIZON:
                                // Find the synthetic offset model (previous join model with HorizonJoinContext)
                                final HorizonJoinContext horizonContext = findHorizonOffsetContext(model, index);

                                if (horizonContext == null) {
                                    // Non-last HORIZON JOIN (no RANGE/LIST). Save the slave for later
                                    // and continue. The last HORIZON JOIN will collect all slaves.
                                    if (isHorizonJoinCompleted) {
                                        throw SqlException.position(slaveModel.getJoinKeywordPosition())
                                                .put("RANGE or LIST must only appear on the last HORIZON JOIN");
                                    }
                                    validateHorizonJoinFilter(sqlNodeStack, model, index, slaveModel);
                                    validateBothTimestamps(slaveModel, masterMetadata, slaveMetadata);
                                    validateBothTimestampOrders(master, slaveToFree, slaveModel.getJoinKeywordPosition());
                                    processJoinContext(index == 1, isSameTable(master, slaveToFree), slaveModel.getJoinContext(), masterMetadata, slaveMetadata);
                                    if (pendingHorizonSlaves == null) {
                                        pendingHorizonSlaves = new ObjList<>();
                                        pendingHorizonSlaveModels = new ObjList<>();
                                        pendingHorizonSlaveProjectionMetadatas = new ObjList<>();
                                    }
                                    pendingHorizonSlaves.add(slaveToFree);
                                    pendingHorizonSlaveModels.add(slaveModel);
                                    pendingHorizonSlaveProjectionMetadatas.add(horizonSlaveProjectionMetadata);
                                    closeSlaveOnFailure = false;
                                    break;
                                }

                                if (isHorizonJoinCompleted) {
                                    throw SqlException.position(slaveModel.getJoinKeywordPosition())
                                            .put("RANGE or LIST must only appear on the last HORIZON JOIN");
                                }

                                // Validate: WHERE clause can only reference master table columns
                                validateHorizonJoinFilter(sqlNodeStack, model, index, slaveModel);

                                // Get parent model for GROUP BY context (may be null for implicit aggregation)
                                // If parentModel is null, we'll use the join model itself which contains the SELECT columns
                                IQueryModel parentModel = horizonContext.getParentModel();
                                if (parentModel == null) {
                                    parentModel = model;
                                }

                                // Validate both sides have timestamps (required for ASOF semantics)
                                validateBothTimestamps(slaveModel, masterMetadata, slaveMetadata);
                                validateBothTimestampOrders(master, slaveToFree, slaveModel.getJoinKeywordPosition());

                                // Process join context for key-based matching (similar to ASOF JOIN)
                                processJoinContext(index == 1, isSameTable(master, slaveToFree), slaveModel.getJoinContext(), masterMetadata, slaveMetadata);

                                if (horizonContext.isProjection() || pendingHorizonSlaves != null && pendingHorizonSlaves.size() > 0) {
                                    // The streaming projection uses the same cursor for one or many slaves.
                                    if (pendingHorizonSlaves == null) {
                                        pendingHorizonSlaves = new ObjList<>();
                                        pendingHorizonSlaveModels = new ObjList<>();
                                        pendingHorizonSlaveProjectionMetadatas = new ObjList<>();
                                    }
                                    // Multi-slave HORIZON JOIN: collect all slaves.
                                    // Ownership of all slave factories transfers to generateMultiHorizonJoinFactory,
                                    // which frees them on error. Clear the pending list and set closeSlaveOnFailure
                                    // to false so the outer catch block doesn't double-free.
                                    pendingHorizonSlaves.add(slaveToFree);
                                    pendingHorizonSlaveModels.add(slaveModel);
                                    pendingHorizonSlaveProjectionMetadatas.add(horizonSlaveProjectionMetadata);
                                    closeSlaveOnFailure = false;
                                    ObjList<RecordCursorFactory> slaves = pendingHorizonSlaves;
                                    ObjList<IQueryModel> slaveModels = pendingHorizonSlaveModels;
                                    ObjList<RecordMetadata> slaveProjectionMetadatas = pendingHorizonSlaveProjectionMetadatas;
                                    pendingHorizonSlaves = null;
                                    pendingHorizonSlaveModels = null;
                                    pendingHorizonSlaveProjectionMetadatas = null;
                                    final RecordCursorFactory masterToTransfer = master;
                                    master = null;
                                    slaveToFree = null;
                                    master = generateMultiHorizonJoinFactory(
                                            parentModel,
                                            horizonContext,
                                            masterToTransfer,
                                            masterAlias,
                                            masterMetadata,
                                            slaves,
                                            slaveModels,
                                            slaveProjectionMetadatas,
                                            executionContext,
                                            isOutputTimestampRequired
                                    );
                                } else {
                                    // Single-slave HORIZON JOIN (existing path)
                                    final RecordCursorFactory masterToTransfer = master;
                                    final RecordCursorFactory slaveToTransfer = slaveToFree;
                                    master = null;
                                    slaveToFree = null;
                                    closeSlaveOnFailure = false;
                                    master = generateHorizonJoinFactory(
                                            parentModel,
                                            horizonContext,
                                            masterToTransfer,
                                            masterAlias,
                                            masterMetadata,
                                            slaveToTransfer,
                                            slaveModel,
                                            slaveMetadata,
                                            horizonSlaveProjectionMetadata,
                                            executionContext
                                    );
                                }
                                // from now on, master owns slave, so we don't have to close it
                                closeSlaveOnFailure = false;
                                isHorizonJoinCompleted = true;
                                break;
                            default:
                                processJoinContext(index == 1, isSameTable(master, slaveToFree), slaveModel.getJoinContext(), masterMetadata, slaveMetadata);
                                joinMetadata = createJoinMetadata(masterAlias, masterMetadata, slaveModel.getName(), slaveMetadata, joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER ? -1 : masterMetadata.getTimestampIndex());
                                if (slaveModel.getOuterJoinExpressionClause() != null) {
                                    joinFilter = compileJoinFilter(slaveModel.getOuterJoinExpressionClause(), joinMetadata, executionContext);
                                }

                                if (joinFilter != null && joinFilter.isConstant() && !joinFilter.getBool(null)) {
                                    if (joinType == IQueryModel.JOIN_LEFT_OUTER) {
                                        Misc.free(slaveToFree);
                                        slaveToFree = new EmptyTableRecordCursorFactory(slaveMetadata);
                                    } else if (joinType == IQueryModel.JOIN_INNER) {
                                        Misc.free(master);
                                        Misc.free(slaveToFree);
                                        return new EmptyTableRecordCursorFactory(joinMetadata);
                                    } else if (joinType == IQueryModel.JOIN_RIGHT_OUTER) {
                                        Misc.free(master);
                                        master = new EmptyTableRecordCursorFactory(masterMetadata);
                                    }
                                }

                                if (joinType == IQueryModel.JOIN_INNER) {
                                    validateOuterJoinExpressions(slaveModel, "INNER");
                                }

                                if (!fullFatJoins && isOverStreamGroupBy(slaveToFree)) {
                                    final RecordCursorFactory slaveToMaterialize = slaveToFree;
                                    slaveToFree = null;
                                    slaveToFree = materialize(slaveToMaterialize, true, true);
                                }

                                master = createHashJoin(
                                        joinMetadata,
                                        master,
                                        slaveToFree,
                                        joinType,
                                        joinFilter,
                                        slaveModel.getJoinContext()
                                );
                                masterAlias = null;
                                break;
                        }
                    }
                } catch (Throwable th) {
                    Misc.free(joinMetadata, th);
                    Misc.free(joinFilter, th);
                    Misc.free(windowHiFunc, th);
                    Misc.free(windowLoFunc, th);
                    Misc.freeObjList(perWorkerWindowLoFuncs, th);
                    Misc.freeObjList(perWorkerWindowHiFuncs, th);
                    Misc.freeObjList(groupByFunctions, th);
                    final RecordCursorFactory masterToFree = master;
                    master = null;
                    Misc.free(masterToFree, th);
                    if (closeSlaveOnFailure) {
                        Misc.free(slaveToFree, th);
                    }
                    Misc.freeObjList(pendingHorizonSlaves, th);
                    throw th;
                } finally {
                    executionContext.popTimestampRequiredFlag();
                }

                // check if there are post-filters
                ExpressionNode filterExpr = slaveModel.getPostJoinWhereClause();
                if (filterExpr != null) {
                    final RecordMetadata postJoinFilterMetadata = master.getMetadata();
                    // Compile the post-join filter ONCE, then branch on its runtime-constant-ness.
                    // From here on `filter` must be freed on every path that does not hand it to a
                    // retained factory. The enclosing join-loop catch frees `joinFilter`/`master`,
                    // not this filter, so a throw from any pre-adoption step below (argument
                    // evaluation or a factory constructor) would otherwise leak it. Adoption is the
                    // terminal statement of each branch, so on success the catch is never reached
                    // and cannot double-free an already-owned filter.
                    final Function filter = compileJoinFilter(filterExpr, postJoinFilterMetadata, executionContext);
                    // deepClone() runs after compileWorkerFiltersConditionally() (which restores the
                    // filter models) and can throw a node-pool OOM before the constructor adopts the
                    // filter and per-worker filters. Keep the list catch-visible until construction
                    // succeeds; constructor cleanup nulls every released slot, so the catch safely
                    // closes only the remaining entries on failure.
                    ObjList<Function> postFilterPerWorkerFilters = null;
                    try {
                        if (filter.isRuntimeConstant()) {
                            // The whole post-join filter is a runtime constant (e.g. a scalar
                            // boolean sub-query used directly, now(), or a bind variable). Gate the
                            // join output behind a single per-execution evaluation instead of an
                            // async/serial per-row filter: false returns an empty cursor without
                            // scanning the join output, true delegates straight to it with the
                            // join's page-frame capability preserved. The gate retains `master` as
                            // its base and frees it once on close, so - unlike the const-false
                            // branch that builds EmptyTableRecordCursorFactory over the freed
                            // master's JoinRecordMetadata - no incrementRefCount is needed here.
                            master = new RuntimeConstGateRecordCursorFactory(master, filter, deepClone(expressionNodePool, filterExpr));
                        } else if (executionContext.isParallelFilterEnabled() && master.supportsPageFrameCursor()) {
                            IntHashSet filterUsedColumnIndexes = new IntHashSet();
                            collectColumnIndexes(sqlNodeStack, postJoinFilterMetadata, filterExpr, filterUsedColumnIndexes);

                            postFilterPerWorkerFilters = compileWorkerFiltersConditionally(
                                    executionContext,
                                    filter,
                                    executionContext.getSharedQueryWorkerCount(),
                                    filterExpr,
                                    postJoinFilterMetadata
                            );
                            final ExpressionNode postFilterClone = deepClone(expressionNodePool, filterExpr);
                            final ObjList<Function> postFilterPerWorkerFilters0 = postFilterPerWorkerFilters;
                            master = new AsyncFilteredRecordCursorFactory(
                                    executionContext.getCairoEngine(),
                                    configuration,
                                    executionContext.getMessageBus(),
                                    master,
                                    filter,
                                    filterUsedColumnIndexes,
                                    reduceTaskFactory,
                                    postFilterPerWorkerFilters0,
                                    postFilterClone,
                                    null,
                                    0,
                                    executionContext.getSharedQueryWorkerCount(),
                                    SqlHints.hasEnablePreTouchHint(model, masterAlias)
                            );
                            postFilterPerWorkerFilters = null;
                        } else {
                            master = new FilteredRecordCursorFactory(master, filter);
                        }
                    } catch (Throwable th) {
                        Misc.freeObjList(postFilterPerWorkerFilters, th);
                        Misc.free(filter, th);
                        throw th;
                    }
                }
            }

            if (pendingHorizonSlaves != null && pendingHorizonSlaves.size() > 0) {
                // Build the validation failure before cleanup so a throwing pending factory cannot
                // replace it or prevent later pending factories from seeing a close attempt.
                final int errorPosition = pendingHorizonSlaveModels.getQuick(0).getJoinKeywordPosition();
                final SqlException failure = SqlException.position(errorPosition)
                        .put("HORIZON JOIN requires offset configuration (RANGE or LIST)");
                Misc.freeObjList(pendingHorizonSlaves, failure);
                throw failure;
            }

            if (master == null) {
                throw SqlException.position(model.getModelPosition()).put("no tables to join");
            }

            // unfortunately we had to go all out to create join metadata
            // now it is time to check if we have constant conditions
            ExpressionNode constFilterExpr = model.getConstWhereClause();
            if (constFilterExpr != null) {
                Function filter = functionParser.parseFunction(constFilterExpr, null, executionContext);
                if (!isBoolean(filter.getType())) {
                    // a scalar boolean sub-query used directly as a predicate evaluates once per execution
                    final Function coerced = BooleanSubQueryFunction.maybeWrap(filter, constFilterExpr.position);
                    if (coerced == null) {
                        Misc.free(filter);
                        throw SqlException.position(constFilterExpr.position).put("boolean expression expected");
                    }
                    filter = coerced;
                }
                // From here on `filter` must be freed on every path that does not hand it to a
                // retained/returned factory. The enclosing catch only frees `master`, so a throw
                // from filter.init() (or any pre-adoption step below) would otherwise leak the
                // filter. Null out `filter` once it is freed or adopted so this catch never
                // double-frees an already-freed or now-owned filter.
                ObjList<Function> constFilterPerWorkerFilters = null;
                try {
                    filter.init(null, executionContext);
                    if (filter.isConstant()) {
                        boolean filterValue = filter.getBool(null);
                        filter = Misc.free(filter);
                        if (!filterValue) {
                            // do not copy metadata here
                            // this would have been JoinRecordMetadata, which is new instance anyway
                            // we have to make sure that this metadata is safely transitioned
                            // to empty cursor factory
                            RecordMetadata metadata = master.getMetadata();
                            if (metadata instanceof LegacyJoinRecordMetadata that) {
                                that.incrementRefCount();
                            }
                            RecordCursorFactory factory = new EmptyTableRecordCursorFactory(metadata);
                            Misc.free(master);
                            return factory;
                        }
                    } else {
                        // make it a post-join filter (same as for post join where clause above)
                        if (executionContext.isParallelFilterEnabled() && master.supportsPageFrameCursor()) {
                            IntHashSet filterUsedColumnIndexes = new IntHashSet();
                            collectColumnIndexes(sqlNodeStack, master.getMetadata(), constFilterExpr, filterUsedColumnIndexes);

                            // See the post-join-filter path above: keep the list catch-visible until
                            // construction succeeds; constructor cleanup nulls every released slot.
                            constFilterPerWorkerFilters = compileWorkerFiltersConditionally(
                                    executionContext,
                                    filter,
                                    executionContext.getSharedQueryWorkerCount(),
                                    constFilterExpr,
                                    master.getMetadata()
                            );
                            final ExpressionNode constFilterClone = deepClone(expressionNodePool, constFilterExpr);
                            final ObjList<Function> constFilterPerWorkerFilters0 = constFilterPerWorkerFilters;
                            master = new AsyncFilteredRecordCursorFactory(
                                    executionContext.getCairoEngine(),
                                    configuration,
                                    executionContext.getMessageBus(),
                                    master,
                                    filter,
                                    filterUsedColumnIndexes,
                                    reduceTaskFactory,
                                    constFilterPerWorkerFilters0,
                                    constFilterClone,
                                    null,
                                    0,
                                    executionContext.getSharedQueryWorkerCount(),
                                    SqlHints.hasEnablePreTouchHint(model, masterAlias)
                            );
                            constFilterPerWorkerFilters = null;
                        } else {
                            master = new FilteredRecordCursorFactory(master, filter);
                        }
                        filter = null;
                    }
                } catch (Throwable th) {
                    Misc.freeObjList(constFilterPerWorkerFilters, th);
                    Misc.free(filter, th);
                    throw th;
                }
            }
            return master;
        } catch (Throwable e) {
            Misc.free(master, e);
            executionContext.popIntervalModel();
            executionContext.popHasInterval();
            throw e;
        }
    }

    // Generates the sub-query of an IN list whose values a scan looks up in the index of its key column. The scan
    // takes only the values of its first column, so the sub-query requires no timestamp of its source, whatever the
    // query around the scan requires, as FunctionParser.createCursorFunction() generates the sub-query of an IN that
    // a filter evaluates. A scan of the timestamp would read a column the sub-query does not name, which a view the
    // sub-query reads through does not lend, see SqlUtil.collectTableColumnReads().
    private RecordCursorFactory generateKeySubQuery(
            IntrinsicModel intrinsicModel,
            SqlExecutionContext executionContext
    ) throws SqlException {
        executionContext.pushTimestampRequiredFlag(false);
        try {
            return generate(intrinsicModel.keySubQuery, executionContext);
        } finally {
            executionContext.popTimestampRequiredFlag();
        }
    }

    @NotNull
    private RecordCursorFactory generateLatestBy(RecordCursorFactory factory, IQueryModel model) throws SqlException {
        final ObjList<ExpressionNode> latestBy = model.getLatestBy();
        if (latestBy.size() == 0) {
            return factory;
        }

        // From here on the factory is ours to wrap. Every step below can reject the query -
        // getTimestampIndex on a missing designated timestamp, prepareLatestByColumnIndexes on an
        // unsupported latest-by key type (e.g. DECIMAL), the record sink compiler, or the wrapping
        // cursor factory constructors - so free the input on any failure to avoid leaking it (and the
        // async page-frame circuit breaker it may transitively own) when latest by sits over a subquery.
        try {
            // We require timestamp with any order.
            final int timestampIndex = getTimestampIndex(model, factory);
            if (timestampIndex == -1) {
                throw SqlException.$(model.getModelPosition(), "latest by query does not provide dedicated TIMESTAMP column");
            }

            // The light factory would drop the designated timestamp.
            final boolean hasRandomAccess = factory.recordCursorSupportsRandomAccess();
            if (isRandomAccessLostToStream(factory)) {
                final RecordCursorFactory factoryToMaterialize = factory;
                factory = null;
                factory = materialize(factoryToMaterialize, true);
            }

            final RecordMetadata metadata = factory.getMetadata();
            prepareLatestByColumnIndexes(latestBy, metadata);

            if (!hasRandomAccess) {
                final RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, metadata, listColumnFilterA);
                // LatestByRecordCursorFactory's constructor frees the base factory on failure, so null
                // our reference before handing it off to keep the catch below from double-freeing it.
                final RecordCursorFactory base = factory;
                factory = null;
                return new LatestByRecordCursorFactory(
                        configuration,
                        base,
                        recordSink,
                        keyTypes,
                        timestampIndex
                );
            }

            // A table function leaf holds the latest-by nodes itself, and LATEST ON designates its column whatever the
            // order of the rows. The cursor then compares timestamps instead of trusting the scan.
            final boolean orderedByTimestampAsc = model.getNestedModel() != null
                    && timestampIndex == metadata.getTimestampIndex()
                    && factory.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_FORWARD;

            // LatestByLightRecordCursorFactory's constructor frees the base on failure, so null our
            // reference before handing it off to keep the catch below from double-freeing it.
            final RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, metadata, listColumnFilterA);
            final RecordCursorFactory base = factory;
            factory = null;
            return new LatestByLightRecordCursorFactory(
                    configuration,
                    base,
                    recordSink,
                    keyTypes,
                    timestampIndex,
                    orderedByTimestampAsc
            );
        } catch (Throwable e) {
            Misc.free(factory);
            throw e;
        }
    }

    @NotNull
    private RecordCursorFactory generateLatestByTableQuery(
            IQueryModel model,
            @Transient TableReader reader,
            RecordMetadata metadata,
            TableToken tableToken,
            IntrinsicModel intrinsicModel,
            Function filter,
            @Transient SqlExecutionContext executionContext,
            int timestampIndex,
            @NotNull IntList columnIndexes,
            @NotNull IntList columnSizeShifts,
            @NotNull LongList prefixes,
            int hasInterval
    ) throws SqlException {
        final ExpressionNode viewExpr = model.getViewNameExpr();
        // Not final: a covering backup adopts it, and the reference is cleared so the catch
        // below does not free what the backup now owns.
        PartitionFrameCursorFactory partitionFrameCursorFactory;
        if (intrinsicModel.hasIntervalFilters()) {
            RuntimeIntrinsicIntervalModel intervalModel = intrinsicModel.buildIntervalModel();
            if (hasInterval == 0) {
                executionContext.popIntervalModel();
                executionContext.pushIntervalModel(intervalModel);
            }
            partitionFrameCursorFactory = new IntervalPartitionFrameCursorFactory(
                    tableToken,
                    model.getMetadataVersion(),
                    intervalModel,
                    LegacyRuntimeArguments.tableDescriptor(reader.getMetadata()),
                    ORDER_DESC,
                    viewRead(viewExpr),
                    model.isUpdate()
            );
        } else {
            partitionFrameCursorFactory = new FullPartitionFrameCursorFactory(
                    tableToken,
                    model.getMetadataVersion(),
                    LegacyRuntimeArguments.tableDescriptor(reader.getMetadata()),
                    ORDER_DESC,
                    viewRead(viewExpr),
                    model.isUpdate()
            );
        }

        try {
            configureParquetRowGroupPruning(partitionFrameCursorFactory, intrinsicModel.filter, reader, executionContext);

            assert model.getLatestBy() != null && model.getLatestBy().size() > 0;
            ObjList<ExpressionNode> latestBy = new ObjList<>(model.getLatestBy().size());
            latestBy.addAll(model.getLatestBy());
            final ExpressionNode latestByNode = latestBy.get(0);
            final int latestByIndex = SqlUtil.getColumnIndexQuiet(metadata, latestByNode.token);
            final boolean indexed = IndexType.isIndexed(metadata.getColumnIndexType(latestByIndex))
                    && !SqlHints.hasNoIndexHint(model);
            final boolean isSingleSymbolKey = latestBy.size() == 1 && isSymbol(metadata.getColumnType(latestByIndex));
            final boolean isIndexedKeyLookup = isSingleSymbolKey && indexed && intrinsicModel.keyColumn != null
                    && (intrinsicModel.keySubQuery != null || intrinsicModel.keyExcludedValueFuncs.size() == 0);

            if (filter != null && !isIndexedKeyLookup && prefixes.size() == 0
                    && !SqlUtil.containsWithin(intrinsicModel.filter, sqlNodeStack)) {
                filter = compileLatestByFilter(filter, intrinsicModel.filter, metadata, reader, columnIndexes, model, executionContext);
            }

            // 'latest by' clause takes over the filter and the latest by nodes,
            // so that the later generateFilter() and generateLatestBy() are no-op
            model.setWhereClause(null);
            model.getLatestBy().clear();

            // if there are > 1 columns in the latest by statement, we cannot use indexes
            if (!isSingleSymbolKey) {
                boolean symbolKeysOnly = true;
                for (int i = 0, n = keyTypes.getColumnCount(); i < n; i++) {
                    symbolKeysOnly &= isSymbol(keyTypes.getColumnType(i));
                }
                if (symbolKeysOnly) {
                    final IntList partitionByColumnIndexes = new IntList(listColumnFilterA.size());
                    for (int i = 0, n = listColumnFilterA.size(); i < n; i++) {
                        partitionByColumnIndexes.add(listColumnFilterA.getColumnIndexFactored(i));
                    }
                    final IntList partitionBySymbolCounts = symbolEstimator.estimate(
                            model,
                            intrinsicModel.filter,
                            metadata,
                            partitionByColumnIndexes
                    );
                    final PartitionFrameCursorFactory adoptedFrameFactory = partitionFrameCursorFactory;
                    final Function adoptedFilter = filter;
                    partitionFrameCursorFactory = null;
                    filter = null;
                    return new LatestByAllSymbolsFilteredRecordCursorFactory(
                            configuration,
                            metadata,
                            adoptedFrameFactory,
                            partitionByColumnIndexes,
                            partitionBySymbolCounts,
                            adoptedFilter,
                            columnIndexes,
                            columnSizeShifts
                    );
                }
                final RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, metadata, listColumnFilterA);
                final PartitionFrameCursorFactory adoptedFrameFactory = partitionFrameCursorFactory;
                final Function adoptedFilter = filter;
                partitionFrameCursorFactory = null;
                filter = null;
                return new LatestByAllFilteredRecordCursorFactory(
                        configuration,
                        metadata,
                        adoptedFrameFactory,
                        recordSink,
                        keyTypes,
                        adoptedFilter,
                        columnIndexes,
                        columnSizeShifts
                );
            }

            if (intrinsicModel.keyColumn != null) {
                // key column must always be the same as latest by column
                assert latestByIndex == SqlUtil.getColumnIndexQuiet(metadata, intrinsicModel.keyColumn);

                if (intrinsicModel.keySubQuery != null) {
                    RecordCursorFactory rcf = null;
                    final Record.CharSequenceFunction func;
                    try {
                        rcf = generateKeySubQuery(intrinsicModel, executionContext);
                        func = validateSubQueryColumnAndGetGetter(intrinsicModel, rcf.getMetadata());
                    } catch (Throwable th) {
                        Misc.free(rcf);
                        throw th;
                    }

                    final PartitionFrameCursorFactory adoptedFrameFactory = partitionFrameCursorFactory;
                    final Function adoptedFilter = filter;
                    partitionFrameCursorFactory = null;
                    filter = null;
                    return new LatestBySubQueryRecordCursorFactory(
                            configuration,
                            metadata,
                            adoptedFrameFactory,
                            latestByIndex,
                            rcf,
                            adoptedFilter,
                            indexed,
                            func,
                            columnIndexes,
                            columnSizeShifts
                    );
                }

                final int nKeyValues = intrinsicModel.keyValueFuncs.size();
                final int nExcludedKeyValues = intrinsicModel.keyExcludedValueFuncs.size();
                if (isIndexedKeyLookup) {
                    assert nKeyValues > 0;
                    // deal with key values as a list
                    // 1. resolve each value of the list to "int"
                    // 2. get first row in index for each value (stream)

                    final RowCursorFactory rcf;
                    if (nKeyValues == 1) {
                        Function symbolValueFunc = intrinsicModel.keyValueFuncs.get(0);
                        try {
                            if (!SqlHints.hasNoCoveringHint(model) && executionContext.isCoveringIndexEnabled()) {
                                // Check if covering index can serve LATEST ON (with or without filter)
                                int keyReaderColIdx = columnIndexes.getQuick(latestByIndex);
                                int[] coveringMapping = buildCoveringIndexMapping(
                                        reader, keyReaderColIdx, columnIndexes, metadata
                                );
                                if (coveringMapping != null) {
                                    // See the WHERE sym = ? site below: a NULL key over a partition
                                    // that carries a column top has no posting, so nothing in the
                                    // sidecar to decode. Whether any partition carries a top is
                                    // runtime state, but whether the key CAN be null is a property
                                    // of the SQL, so build the plain LATEST ON plan for those keys
                                    // and let the factory choose per open.
                                    final PartitionFrameCursorFactory sharedDfc = partitionFrameCursorFactory;
                                    final Function sharedKeyFunc = symbolValueFunc;
                                    final Function sharedFilter = filter;
                                    RecordCursorFactory backup = null;
                                    // The backup, and the covering factory after it, own them from the
                                    // call on, freeing them on their own failure; clear the references the
                                    // outer catch and the finally would otherwise free a second time.
                                    partitionFrameCursorFactory = null;
                                    filter = null;
                                    symbolValueFunc = null;
                                    if (isBackupNeeded(sharedKeyFunc, model)) {
                                        backup = buildLatestByIndexScan(
                                                configuration,
                                                metadata,
                                                sharedDfc,
                                                latestByIndex,
                                                sharedKeyFunc,
                                                sharedFilter,
                                                columnIndexes,
                                                columnSizeShifts
                                        );
                                    }
                                    return new CoveringIndexRecordCursorFactory(
                                            metadata,
                                            sharedDfc,
                                            keyReaderColIdx,
                                            sharedKeyFunc,
                                            columnIndexes,
                                            coveringMapping,
                                            null,
                                            true,
                                            sharedFilter,
                                            null,
                                            backup,
                                            backup == null && canKeyBeNull(sharedKeyFunc)
                                    );
                                }
                            }

                            if (filter == null) {
                                rcf = new LatestByValueDeferredIndexedRowCursorFactory(
                                        latestByIndex,
                                        symbolValueFunc
                                );
                                symbolValueFunc = null;
                                final PartitionFrameCursorFactory adoptedFrameFactory = partitionFrameCursorFactory;
                                partitionFrameCursorFactory = null;
                                return new PageFrameRecordCursorFactory(
                                        configuration,
                                        metadata,
                                        adoptedFrameFactory,
                                        rcf,
                                        false,
                                        null,
                                        false,
                                        columnIndexes,
                                        columnSizeShifts,
                                        true,
                                        false,
                                        true
                                );
                            }

                            RecordCursorFactory result = new LatestByValueDeferredIndexedFilteredRecordCursorFactory(
                                    configuration,
                                    metadata,
                                    partitionFrameCursorFactory,
                                    latestByIndex,
                                    symbolValueFunc,
                                    filter,
                                    columnIndexes,
                                    columnSizeShifts
                            );
                            symbolValueFunc = null;
                            return result;
                        } finally {
                            Misc.free(symbolValueFunc);
                        }
                    }

                    // Check if covering index can serve LATEST ON multi-key (with or without filter)
                    if (!SqlHints.hasNoCoveringHint(model) && executionContext.isCoveringIndexEnabled()) {
                        int keyReaderColIdx = columnIndexes.getQuick(latestByIndex);
                        int[] coveringMapping = buildCoveringIndexMapping(
                                reader, keyReaderColIdx, columnIndexes, metadata
                        );
                        if (coveringMapping != null) {
                            // See the single-key site above. Any element of the list that is a
                            // literal null, or whose value is not known until it is bound, can
                            // make this scan ask for the NULL key.
                            final PartitionFrameCursorFactory sharedDfc = partitionFrameCursorFactory;
                            final Function sharedFilter = filter;
                            RecordCursorFactory backup = null;
                            partitionFrameCursorFactory = null;
                            filter = null;
                            if (isBackupNeededForList(intrinsicModel.keyValueFuncs, model)) {
                                backup = new LatestByValuesIndexedFilteredRecordCursorFactory(
                                        configuration,
                                        metadata,
                                        sharedDfc,
                                        latestByIndex,
                                        intrinsicModel.keyValueFuncs,
                                        sharedFilter,
                                        columnIndexes,
                                        columnSizeShifts
                                );
                            }
                            return new CoveringIndexRecordCursorFactory(
                                    metadata,
                                    sharedDfc,
                                    keyReaderColIdx,
                                    null,
                                    columnIndexes,
                                    coveringMapping,
                                    intrinsicModel.keyValueFuncs,
                                    true,
                                    sharedFilter,
                                    null,
                                    backup,
                                    backup == null && canAnyKeyBeNull(intrinsicModel.keyValueFuncs)
                            );
                        }
                    }


                    final PartitionFrameCursorFactory adoptedFrameFactory = partitionFrameCursorFactory;
                    final Function adoptedFilter = filter;
                    partitionFrameCursorFactory = null;
                    filter = null;
                    return new LatestByValuesIndexedFilteredRecordCursorFactory(
                            configuration,
                            metadata,
                            adoptedFrameFactory,
                            latestByIndex,
                            intrinsicModel.keyValueFuncs,
                            adoptedFilter,
                            columnIndexes,
                            columnSizeShifts
                    );
                }

                assert nKeyValues > 0 || nExcludedKeyValues > 0;

                // we have "latest by" column values, but no index

                if (nKeyValues > 1 || nExcludedKeyValues > 0) {
                    final PartitionFrameCursorFactory adoptedFrameFactory = partitionFrameCursorFactory;
                    final Function adoptedFilter = filter;
                    partitionFrameCursorFactory = null;
                    filter = null;
                    return new LatestByDeferredListValuesFilteredRecordCursorFactory(
                            configuration,
                            metadata,
                            adoptedFrameFactory,
                            latestByIndex,
                            intrinsicModel.keyValueFuncs,
                            intrinsicModel.keyExcludedValueFuncs,
                            adoptedFilter,
                            columnIndexes,
                            columnSizeShifts
                    );
                }

                assert nExcludedKeyValues == 0;

                // we have a single symbol key
                Function symbolKeyFunc = intrinsicModel.keyValueFuncs.get(0);
                try {
                    final RecordCursorFactory result = new LatestByValueDeferredFilteredRecordCursorFactory(
                            configuration,
                            metadata,
                            partitionFrameCursorFactory,
                            latestByIndex,
                            symbolKeyFunc,
                            filter,
                            columnIndexes,
                            columnSizeShifts
                    );
                    symbolKeyFunc = null;
                    return result;
                } finally {
                    Misc.free(symbolKeyFunc);
                }
            }
            // we select all values of "latest by" column

            assert intrinsicModel.keyValueFuncs.size() == 0;
            // get the latest rows for all values of "latest by" column

            if (indexed && filter == null && configuration.useWithinLatestByOptimisation()
                    && metadata.getColumnIndexType(latestByIndex) == IndexType.BITMAP) {
                final PartitionFrameCursorFactory adoptedFrameFactory = partitionFrameCursorFactory;
                partitionFrameCursorFactory = null;
                return new LatestByAllIndexedRecordCursorFactory(
                        executionContext.getCairoEngine(),
                        configuration,
                        metadata,
                        adoptedFrameFactory,
                        latestByIndex,
                        columnIndexes,
                        columnSizeShifts,
                        prefixes
                );
            } else {
                final PartitionFrameCursorFactory adoptedFrameFactory = partitionFrameCursorFactory;
                final Function adoptedFilter = filter;
                partitionFrameCursorFactory = null;
                filter = null;
                return new LatestByDeferredListValuesFilteredRecordCursorFactory(
                        configuration,
                        metadata,
                        adoptedFrameFactory,
                        latestByIndex,
                        adoptedFilter,
                        columnIndexes,
                        columnSizeShifts
                );
            }
        } catch (Throwable e) {
            Misc.free(filter);
            Misc.free(partitionFrameCursorFactory);
            throw e;
        }
    }

    private RecordCursorFactory generateLimit(
            RecordCursorFactory factory,
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        ExpressionNode limitLo = model.getLimitLo();
        ExpressionNode limitHi = model.getLimitHi();

        // we've to check model otherwise we could be skipping limit in outer query that's actually different from the one in inner query!
        if ((limitLo == null && limitHi == null) || (factory.implementsLimit() && (limitLo != null && limitLo.implemented))) {
            return factory;
        }

        // Catch-visible owners: the hi parse can reject an expression the lo parse already
        // materialised - and a LIMIT expression can own native memory, e.g. an ARRAY constant holds
        // a DirectArray - so the catch has to free them. LimitRecordCursorFactory adopts both, so
        // null them out before the call rather than freeing them twice.
        Function loFunc = null;
        Function hiFunc = null;
        try {
            loFunc = getLoFunction(model, executionContext);
            hiFunc = getHiFunction(model, executionContext);
            // A negative bound makes the limit count the base rows and then rewind the base, which reruns
            // a stream GROUP BY.
            if (factory.isRewindRecomputing() && !isOverLaxCopy(factory)
                    && (mayBeNegativeLimit(loFunc, executionContext) || (hiFunc != null && mayBeNegativeLimit(hiFunc, executionContext)))) {
                final RecordCursorFactory base = factory;
                factory = null;
                factory = materialize(base, false);
            }
            final Function adoptedLoFunc = loFunc;
            final Function adoptedHiFunc = hiFunc;
            loFunc = null;
            hiFunc = null;
            return new LimitRecordCursorFactory(
                    factory,
                    LegacyRuntimeArguments.limitBounds(adoptedLoFunc, adoptedHiFunc, getLimitPosition(model)),
                    null
            );
        } catch (Throwable e) {
            Misc.free(loFunc, e);
            Misc.free(hiFunc, e);
            Misc.free(factory);
            throw e;
        }
    }

    private RecordCursorFactory generateMergeUnionAllFactory(
            IQueryModel model,
            SqlExecutionContext executionContext,
            RecordCursorFactory factoryA,
            RecordCursorFactory factoryB,
            ObjList<Function> castFunctionsA,
            ObjList<Function> castFunctionsB,
            RecordMetadata mergeMetadata,
            @Nullable IntList symbolUnionColumns
    ) throws SqlException {
        final MergeUnionAllRecordCursorFactory mergeFactory = MergeUnionAllRecordCursorFactoryBuilder.build(
                mergeMetadata,
                factoryA,
                model.getModelPosition(),
                factoryB,
                model.getUnionModel().getModelPosition(),
                castFunctionsA,
                castFunctionsB,
                factoryA.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_FORWARD,
                symbolUnionColumns,
                (toMetadata, fromMetadata, modelPosition) -> generateCastFunctions(
                        executionContext,
                        toMetadata,
                        fromMetadata,
                        modelPosition
                )
        );

        if (model.getUnionModel().getUnionModel() != null) {
            return generateSetFactory(model.getUnionModel(), mergeFactory, executionContext, symbolUnionColumns);
        }
        // Finalise every merge before a parent binds its metadata. The N-way builder can unwrap the
        // SYMBOL projection when this factory is an immediate operand of another compatible merge.
        mergeFactory.prepareCursor();
        return maybeResymboliseUnion(mergeFactory, symbolUnionColumns);
    }

    private RecordCursorFactory generateMultiHorizonJoinFactory(
            IQueryModel parentModel,
            HorizonJoinContext horizonContext,
            RecordCursorFactory masterFactory,
            CharSequence masterAlias,
            RecordMetadata masterMetadata,
            ObjList<RecordCursorFactory> slaveFactories,
            ObjList<IQueryModel> slaveModels,
            ObjList<RecordMetadata> slaveProjectionMetadatas,
            SqlExecutionContext executionContext,
            boolean isOutputTimestampRequired
    ) throws SqlException {
        long[] offsets;
        final int slaveCount = slaveFactories.size();

        CompiledFilter compiledFilter = null;
        MemoryCARW bindVarMemory = null;
        ObjList<Function> bindVarFunctions = null;
        Function filter = null;
        ObjList<Function> slaveFilters = null;
        ObjList<ExpressionNode> slaveFilterExprs = null;
        ExpressionNode filterExpr = null;
        boolean canStealFilter = false;
        boolean supportsParallelism = false;

        LegacyJoinRecordMetadata innerMetadata = null;
        ObjList<GroupByFunction> groupByFunctions = null;
        ObjList<Function> keyFunctions = null;
        // Catch-visible owners of the per-worker projection clones between compilation and
        // adoption by the factory constructor; the transfer block nulls them on adoption.
        ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions = null;
        ObjList<ObjList<Function>> perWorkerKeyFunctions = null;
        ObjList<Function> perWorkerFilters = null;
        ObjList<HorizonJoinSlaveState> slaveStates = null;
        boolean isMasterFactoryTransferred = false;
        boolean isSlaveFactoriesTransferred = false;

        try {
            slaveFilters = new ObjList<>(slaveCount);
            slaveFilterExprs = new ObjList<>(slaveCount);
            slaveFilters.setPos(slaveCount);
            slaveFilterExprs.setPos(slaveCount);
            // This method adopts the master and every slave factory on entry. Until a cursor
            // factory constructor adopts them, this catch owns their rollback.
            offsets = computeHorizonOffsets(horizonContext, masterMetadata);
            // A projection evaluates its output expressions on the thread that reads the rows, so
            // only the master filter and the right-hand filters have to be safe to run on workers.
            final boolean isProjection = horizonContext.isProjection();
            if (executionContext.isParallelHorizonJoinEnabled()) {
                // !supportsPageFrameCursor(): prefer the runtime-const gate's direct page-frame
                // passthrough over stealing its filter, same as the single-slave horizon path.
                canStealFilter = !masterFactory.supportsPageFrameCursor()
                        && LegacyRecordCursorFactory.supportsFilterStealing(masterFactory)
                        && masterFactory.getBaseFactory().supportsPageFrameCursor();
                supportsParallelism = masterFactory.supportsPageFrameCursor() || canStealFilter;
                // The parallel projection cuts the master into frames that shrink as the offsets
                // times the slaves grow, and every frame costs a reduce task whether or not its
                // rows pass the filter. Past the slot cap the serial projection takes over, which
                // leaves the filter on the master, so it scans frames of the usual size. A master
                // that lacks random access, such as a covering index scan, stays parallel: the
                // serial projection cannot read it.
                if (supportsParallelism
                        && isProjection
                        && !isWithinHorizonSlotCap(offsets.length, slaveCount)
                        && masterFactory.recordCursorSupportsRandomAccess()) {
                    supportsParallelism = false;
                }
            }

            // validateBothTimestamps() already checks this before we get here
            final int masterTimestampColumnIndex = masterMetadata.getTimestampIndex();
            assert masterTimestampColumnIndex != -1 : "master timestamp must be validated before entering generateMultiHorizonJoinFactory";

            // Validate all slave factories
            for (int s = 0; s < slaveCount; s++) {
                RecordCursorFactory slaveFactory = slaveFactories.getQuick(s);
                if (!slaveFactory.supportsTimeFrameCursor()
                        && LegacyRecordCursorFactory.supportsFilterStealing(slaveFactory)
                        && slaveFactory.getBaseFactory().supportsTimeFrameCursor()) {
                    final RecordCursorFactory filterFactory = slaveFactory;
                    final Function stolenFilter = filterFactory.getFilter();
                    final ExpressionNode stolenFilterExpr = LegacyRecordCursorFactory.getStealFilterExpr(filterFactory);
                    final CompiledFilter unusedCompiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                    final MemoryCARW unusedBindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                    final ObjList<Function> unusedBindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                    // Commit ownership only after the wrapper's cleanup succeeds.
                    LegacyRecordCursorFactory.halfClose(filterFactory);
                    slaveFactory = filterFactory.getBaseFactory();
                    slaveFactories.setQuick(s, slaveFactory);
                    slaveFilters.setQuick(s, stolenFilter);
                    slaveFilterExprs.setQuick(s, stolenFilterExpr);
                    Throwable cleanupFailure = Misc.freeBestEffort(null, unusedCompiledFilter);
                    cleanupFailure = Misc.freeBestEffort(cleanupFailure, unusedBindVarMemory);
                    cleanupFailure = Misc.freeObjListBestEffort(cleanupFailure, unusedBindVarFunctions);
                    CairoException.rethrowCleanupFailure(cleanupFailure);
                }
                if (!slaveFactory.supportsTimeFrameCursor()) {
                    throw unsupportedTimeFrameSlave(
                            slaveModels.getQuick(s),
                            "right-hand side of HORIZON JOIN",
                            true,
                            "right-hand side of HORIZON JOIN can only be a table with an optional filter"
                    );
                }
                if (!slaveFactory.supportsConcurrentTimeFrameCursor()) {
                    supportsParallelism = false;
                }
            }

            // Build combined metadata: [master cols] [offset, timestamp] [slave0 cols] [slave1 cols] ...
            final CharSequence horizonAlias = horizonContext.getAlias().token;
            final CharSequence[] slaveAliases = new CharSequence[slaveCount];
            final RecordMetadata[] slaveMetadatas = new RecordMetadata[slaveCount];
            for (int s = 0; s < slaveCount; s++) {
                IQueryModel sm = slaveModels.getQuick(s);
                slaveAliases[s] = sm.getAlias() != null ? sm.getAlias().token : sm.getName();
                slaveMetadatas[s] = slaveFactories.getQuick(s).getMetadata();
            }

            int totalSlaveColumns = 0;
            for (int s = 0; s < slaveCount; s++) {
                totalSlaveColumns += slaveMetadatas[s].getColumnCount();
            }
            innerMetadata = new LegacyJoinRecordMetadata(configuration, masterMetadata.getColumnCount() + 2 + totalSlaveColumns);
            for (int col = 0, n = masterMetadata.getColumnCount(); col < n; col++) {
                innerMetadata.add(masterAlias, masterMetadata.getColumnMetadata(col));
            }
            innerMetadata.add(horizonAlias, new TableColumnMetadata("offset", ColumnType.LONG));
            innerMetadata.add(horizonAlias, new TableColumnMetadata("timestamp", masterMetadata.getTimestampType()));
            for (int s = 0; s < slaveCount; s++) {
                addHorizonJoinSlaveColumns(innerMetadata, slaveAliases[s], slaveMetadatas[s], slaveProjectionMetadatas.getQuick(s));
            }
            int masterTsIdx = masterMetadata.getTimestampIndex();
            if (masterTsIdx >= 0) {
                innerMetadata.setTimestampIndex(masterTsIdx);
            }

            // GROUP BY setup
            final int timestampIndex = getTimestampIndex(parentModel, innerMetadata);
            keyTypes.clear();
            valueTypes.clear();
            listColumnFilterA.clear();

            final int columnCount = parentModel.getColumns().size();
            groupByFunctions = new ObjList<>(columnCount);
            final ObjList<Function> innerProjectionFunctions = new ObjList<>(columnCount);
            final ObjList<Function> outerProjectionFunctions = new ObjList<>(columnCount);
            final GenericRecordMetadata outerProjectionMetadata = new GenericRecordMetadata();
            final IntList projectionFunctionFlags = new IntList(columnCount);

            if (!isProjection) {
                GroupByUtils.assembleGroupByFunctions(
                        functionParser,
                        sqlNodeStack,
                        parentModel,
                        executionContext,
                        innerMetadata,
                        timestampIndex,
                        false,
                        true,
                        groupByFunctions,
                        groupByFunctionPositions,
                        outerProjectionFunctions,
                        innerProjectionFunctions,
                        recordFunctionPositions,
                        projectionFunctionFlags,
                        outerProjectionMetadata,
                        valueTypes,
                        keyTypes,
                        listColumnFilterA,
                        null,
                        validateSampleByFillType,
                        parentModel.getColumns(),
                        null
                );

                keyFunctions = extractVirtualFunctionsFromProjection(innerProjectionFunctions, projectionFunctionFlags);
                // SqlOptimiser rejects grouping sets with HORIZON JOIN, so GROUPING() never has any here.
                guardAgainstGroupingFunctionWithoutGroupingSets(groupByFunctions);
                if (!SqlUtil.isParallelismSupported(keyFunctions) || !GroupByUtils.isParallelismSupported(groupByFunctions)) {
                    supportsParallelism = false;
                }
            }

            // Now that we know parallelism is confirmed, steal the filter from the
            // master factory. If parallelism was downgraded, the filter stays in the
            // master factory and the non-parallel path applies it correctly.
            IntHashSet filterUsedColumnIndexes = null;
            if (supportsParallelism && canStealFilter) {
                RecordCursorFactory filterFactory = masterFactory;
                masterFactory = masterFactory.getBaseFactory();
                assert masterFactory.supportsPageFrameCursor();
                compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                filter = filterFactory.getFilter();
                filterExpr = LegacyRecordCursorFactory.getStealFilterExpr(filterFactory);
                filterUsedColumnIndexes = new IntHashSet();
                collectColumnIndexes(sqlNodeStack, masterFactory.getMetadata(), filterExpr, filterUsedColumnIndexes);
                filterUsedColumnIndexes.add(masterTimestampColumnIndex);
                LegacyRecordCursorFactory.halfClose(filterFactory);
            }

            // Copy the group by key/value types and the key column filter before compiling
            // per-worker function clones. Cloning re-parses the projection expressions, and an
            // expression containing a scalar sub-query recursively re-enters query generation,
            // which clears and repopulates the shared keyTypes/valueTypes/listColumnFilterA
            // scratch fields mid-flight.
            final ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes().addAll(keyTypes);
            final ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes().addAll(valueTypes);
            final ListColumnFilter groupByColumnFilter = listColumnFilterA.copy();

            final int workerCount = executionContext.getSharedQueryWorkerCount();
            // The keyed parallel branch clones the whole projection per worker below and reuses
            // the GROUP_BY-flagged clones from it, so only the not-keyed parallel branch compiles
            // dedicated worker group-by clones here.
            if (supportsParallelism && !isProjection && keyTypesCopy.getColumnCount() == 0) {
                perWorkerGroupByFunctions = compileWorkerGroupByFunctionsConditionally(
                        executionContext,
                        parentModel.getColumns(),
                        innerProjectionFunctions,
                        workerCount,
                        innerMetadata,
                        projectionFunctionFlags
                );
            }

            // Build column mappings for multi-slave
            final int baseColumnCount = innerMetadata.getColumnCount();
            final int[] columnSources = new int[baseColumnCount];
            final int[] columnIndices = new int[baseColumnCount];
            buildMultiHorizonColumnMappings(
                    innerMetadata,
                    masterAlias,
                    masterMetadata,
                    horizonAlias,
                    slaveAliases,
                    slaveMetadatas,
                    columnSources,
                    columnIndices,
                    slaveModels.getQuick(0).getJoinKeywordPosition()
            );

            // Process ASOF join keys and create HorizonJoinSlaveState for each slave
            final int masterTsType = masterMetadata.getTimestampType();
            slaveStates = new ObjList<>(slaveCount);
            ColumnTypes[] perSlaveAsOfJoinKeyTypes = new ColumnTypes[slaveCount];
            for (int s = 0; s < slaveCount; s++) {
                RecordMetadata slaveMeta = slaveMetadatas[s];
                IQueryModel slaveModel = slaveModels.getQuick(s);
                RecordCursorFactory slaveFactory = slaveFactories.getQuick(s);

                // Compute per-slave timestamp scales
                final int slaveTsType = slaveMeta.getTimestampType();
                long perSlaveMasterTsScale = 1;
                long perSlaveSlaveTsScale = 1;
                if (masterTsType != slaveTsType) {
                    perSlaveMasterTsScale = ColumnType.getTimestampDriver(masterTsType).toNanosScale();
                    perSlaveSlaveTsScale = ColumnType.getTimestampDriver(slaveTsType).toNanosScale();
                }

                // Process ASOF join keys for this slave
                ArrayColumnTypes asOfJoinKeyTypes = null;
                RecordSinkTemplate masterAsOfJoinMapSinkTemplate = null;
                RecordSinkTemplate slaveAsOfJoinMapSinkTemplate = null;
                int[] masterSymbolKeyColumnIndices = null;
                int[] slaveSymbolKeyColumnIndices = null;

                JoinContext asOfJoinContext = slaveModel.getJoinContext();
                if (asOfJoinContext != null && !asOfJoinContext.isEmpty()) {
                    // The sink templates keep the filters and bit sets, so they can't be the
                    // shared scratch fields.
                    final ListColumnFilter slaveKeyColumnFilter = new ListColumnFilter();
                    final ListColumnFilter masterKeyColumnFilter = new ListColumnFilter();
                    lookupColumnIndexesUsingVanillaNames(slaveKeyColumnFilter, asOfJoinContext.aNames, slaveMeta);
                    lookupColumnIndexes(masterKeyColumnFilter, asOfJoinContext.bNodes, masterMetadata);

                    asOfJoinKeyTypes = new ArrayColumnTypes();
                    final BitSet asOfWriteSymbolAsStringA = new BitSet();
                    final BitSet asOfWriteSymbolAsStringB = new BitSet();
                    final BitSet asOfWriteStringAsVarcharA = new BitSet();
                    final BitSet asOfWriteStringAsVarcharB = new BitSet();
                    final BitSet asOfWriteTimestampAsNanosA = new BitSet();
                    final BitSet asOfWriteTimestampAsNanosB = new BitSet();
                    IntList masterSymbolKeyCols = null;
                    IntList slaveSymbolKeyCols = null;

                    for (int k = 0, m = slaveKeyColumnFilter.getColumnCount(); k < m; k++) {
                        final int columnIndexA = slaveKeyColumnFilter.getColumnIndexFactored(k);
                        final int columnIndexB = masterKeyColumnFilter.getColumnIndexFactored(k);
                        final int columnTypeA = slaveMeta.getColumnType(columnIndexA);
                        final int columnTypeB = masterMetadata.getColumnType(columnIndexB);

                        if (columnTypeB != columnTypeA
                                && !(isSymbolOrStringOrVarchar(columnTypeB) && isSymbolOrStringOrVarchar(columnTypeA))
                                && !(isTimestamp(columnTypeB) && isTimestamp(columnTypeA))) {
                            throw SqlException.$(asOfJoinContext.aNodes.getQuick(k).position, "join column type mismatch");
                        }

                        if (ColumnType.isVarchar(columnTypeA) || ColumnType.isVarchar(columnTypeB)) {
                            asOfJoinKeyTypes.add(ColumnType.VARCHAR);
                            if (ColumnType.isVarchar(columnTypeA)) {
                                asOfWriteStringAsVarcharB.set(columnIndexB);
                            } else {
                                asOfWriteStringAsVarcharA.set(columnIndexA);
                            }
                            asOfWriteSymbolAsStringA.set(columnIndexA);
                            asOfWriteSymbolAsStringB.set(columnIndexB);
                        } else if (columnTypeA == ColumnType.SYMBOL && columnTypeB == ColumnType.SYMBOL) {
                            asOfJoinKeyTypes.add(ColumnType.SYMBOL);
                        } else if (columnTypeB == ColumnType.SYMBOL || columnTypeA == ColumnType.SYMBOL) {
                            asOfJoinKeyTypes.add(ColumnType.STRING);
                            asOfWriteSymbolAsStringA.set(columnIndexA);
                            asOfWriteSymbolAsStringB.set(columnIndexB);
                        } else if (ColumnType.isString(columnTypeA) || ColumnType.isString(columnTypeB)) {
                            asOfJoinKeyTypes.add(columnTypeB);
                            asOfWriteSymbolAsStringA.set(columnIndexA);
                            asOfWriteSymbolAsStringB.set(columnIndexB);
                        } else if (columnTypeA != columnTypeB && isTimestamp(columnTypeA) && isTimestamp(columnTypeB)) {
                            asOfJoinKeyTypes.add(TIMESTAMP_NANO);
                            if (!isTimestampNano(columnTypeA)) {
                                asOfWriteTimestampAsNanosA.set(columnIndexA);
                            }
                            if (!isTimestampNano(columnTypeB)) {
                                asOfWriteTimestampAsNanosB.set(columnIndexB);
                            }
                        } else {
                            asOfJoinKeyTypes.add(columnTypeA);
                        }
                    }
                    unifyRepeatedKeyColumnEncodings(
                            asOfJoinKeyTypes,
                            slaveKeyColumnFilter,
                            masterKeyColumnFilter,
                            masterMetadata,
                            slaveMeta,
                            asOfWriteSymbolAsStringA,
                            asOfWriteSymbolAsStringB,
                            asOfWriteStringAsVarcharA,
                            asOfWriteStringAsVarcharB,
                            asOfWriteTimestampAsNanosA,
                            asOfWriteTimestampAsNanosB
                    );
                    // the SYMBOL pairs that stay SYMBOL translate the master's symbol keys
                    for (int k = 0, m = slaveKeyColumnFilter.getColumnCount(); k < m; k++) {
                        if (asOfJoinKeyTypes.getColumnType(k) == ColumnType.SYMBOL) {
                            if (masterSymbolKeyCols == null) {
                                masterSymbolKeyCols = new IntList();
                                slaveSymbolKeyCols = new IntList();
                            }
                            masterSymbolKeyCols.add(masterKeyColumnFilter.getColumnIndexFactored(k));
                            slaveSymbolKeyCols.add(slaveKeyColumnFilter.getColumnIndexFactored(k));
                        }
                    }

                    if (masterSymbolKeyCols != null) {
                        masterSymbolKeyColumnIndices = masterSymbolKeyCols.toArray();
                        slaveSymbolKeyColumnIndices = slaveSymbolKeyCols.toArray();
                    }

                    // Store ASOF join sink templates for this slave.
                    // RecordSink instances have mutable fields (e.g. Decimal128/Decimal256)
                    // and must not be shared across workers. HorizonJoinSlaveState creates
                    // instances from these templates: the MultiHorizonJoin*RecordCursorFactory
                    // constructor takes one per slave for the single-threaded cursor, and the
                    // BaseAsyncMultiHorizonJoinAtom constructor takes owner + per-worker ones.
                    masterAsOfJoinMapSinkTemplate = new RecordSinkTemplate(
                            configuration, asm, masterMetadata, masterKeyColumnFilter,
                            asOfWriteSymbolAsStringB, asOfWriteStringAsVarcharB, asOfWriteTimestampAsNanosB
                    );
                    slaveAsOfJoinMapSinkTemplate = new RecordSinkTemplate(
                            configuration, asm, slaveMeta, slaveKeyColumnFilter,
                            asOfWriteSymbolAsStringA, asOfWriteStringAsVarcharA, asOfWriteTimestampAsNanosA
                    );
                }
                perSlaveAsOfJoinKeyTypes[s] = asOfJoinKeyTypes;

                slaveStates.add(new HorizonJoinSlaveState(
                        slaveFactory,
                        perSlaveMasterTsScale,
                        perSlaveSlaveTsScale,
                        asOfJoinKeyTypes,
                        masterAsOfJoinMapSinkTemplate,
                        slaveAsOfJoinMapSinkTemplate,
                        masterMetadata.getColumnCount(),
                        masterSymbolKeyColumnIndices,
                        slaveSymbolKeyColumnIndices
                ));
                final HorizonJoinSlaveState state = slaveStates.getQuick(s);
                state.setFilter(slaveFilters.getQuick(s));
                slaveFilters.setQuick(s, null);
                if (supportsParallelism) {
                    state.setPerWorkerFilters(compileWorkerFiltersConditionally(
                            executionContext,
                            state.getFilter(),
                            workerCount,
                            slaveFilterExprs.getQuick(s),
                            slaveMeta
                    ));
                }
            }

            if (!supportsParallelism) {
                if (isRandomAccessLostToStream(masterFactory)) {
                    final RecordCursorFactory masterToMaterialize = masterFactory;
                    masterFactory = null;
                    masterFactory = materialize(masterToMaterialize, true);
                }
                // Verify master supports random access for ST path
                if (!masterFactory.recordCursorSupportsRandomAccess()) {
                    throw SqlException.position(slaveModels.getQuick(0).getJoinKeywordPosition())
                            .put("left-hand side of HORIZON JOIN can only be a table with an optional filter");
                }

                if (isProjection) {
                    // The cursor emits the master rows in order, so the master's designated
                    // timestamp stays the designated timestamp of the projection.
                    final JoinRecordMetadata projectionMetadata = innerMetadata;
                    final ObjList<HorizonJoinSlaveState> projectionSlaves = slaveStates;
                    innerMetadata = null;
                    slaveStates = null;
                    isMasterFactoryTransferred = true;
                    isSlaveFactoriesTransferred = true;
                    return generateHorizonJoinProjection(
                            parentModel,
                            executionContext,
                            new HorizonJoinProjectionRecordCursorFactory(
                                    configuration,
                                    projectionMetadata,
                                    masterFactory,
                                    projectionSlaves,
                                    offsets,
                                    masterTimestampColumnIndex,
                                    columnSources,
                                    columnIndices
                            ),
                            isOutputTimestampRequired
                    );
                }

                // Before passing the objects to the cursor factory,
                // transfer ownership away from variables handled in our local try-catch block.
                // keyFunctions is empty on the not-keyed branch (no keys means no virtual key
                // functions), so nulling it out for both branches transfers ownership correctly.
                final JoinRecordMetadata innerMetadata0 = innerMetadata;
                innerMetadata = null;
                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                groupByFunctions = null;
                final ObjList<Function> keyFunctions0 = keyFunctions;
                keyFunctions = null;
                final ObjList<HorizonJoinSlaveState> slaveStates0 = slaveStates;
                slaveStates = null;
                isSlaveFactoriesTransferred = true;

                if (keyTypesCopy.getColumnCount() == 0) {
                    isMasterFactoryTransferred = true;
                    return new MultiHorizonJoinNotKeyedRecordCursorFactory(
                            configuration,
                            asm,
                            outerProjectionMetadata,
                            innerMetadata0,
                            masterFactory,
                            slaveStates0,
                            offsets,
                            masterTimestampColumnIndex,
                            groupByFunctions0,
                            valueTypesCopy.getColumnCount(),
                            columnSources,
                            columnIndices
                    );
                }

                isMasterFactoryTransferred = true;
                return new MultiHorizonJoinRecordCursorFactory(
                        configuration,
                        asm,
                        outerProjectionMetadata,
                        innerMetadata0,
                        masterFactory,
                        slaveStates0,
                        offsets,
                        masterTimestampColumnIndex,
                        groupByFunctions0,
                        outerProjectionFunctions,
                        keyFunctions0,
                        keyTypesCopy,
                        valueTypesCopy,
                        groupByColumnFilter,
                        columnSources,
                        columnIndices
                );
            }

            // Parallel path
            if (isProjection) {
                perWorkerFilters = compileWorkerFiltersConditionally(
                        executionContext,
                        filter,
                        workerCount,
                        filterExpr,
                        masterFactory.getMetadata()
                );
                // Transfer ownership to the factory, which frees every adopted resource when its
                // constructor fails. The factory sizes the master page frames per execution.
                final JoinRecordMetadata projectionMetadata = innerMetadata;
                final ObjList<HorizonJoinSlaveState> projectionSlaves = slaveStates;
                final AsyncHorizonJoinResources resources = new AsyncHorizonJoinResources(
                        null,
                        null,
                        null,
                        LegacyRuntimeArguments.filterResources(compiledFilter, bindVarMemory, bindVarFunctions, filter, filterUsedColumnIndexes, perWorkerFilters),
                        null,
                        null,
                        null
                );
                innerMetadata = null;
                slaveStates = null;
                isSlaveFactoriesTransferred = true;
                compiledFilter = null;
                bindVarMemory = null;
                bindVarFunctions = null;
                filter = null;
                perWorkerFilters = null;
                isMasterFactoryTransferred = true;
                return generateHorizonJoinProjection(
                        parentModel,
                        executionContext,
                        new AsyncHorizonJoinProjectionRecordCursorFactory(
                                configuration,
                                executionContext.getCairoEngine(),
                                executionContext.getMessageBus(),
                                projectionMetadata,
                                masterFactory,
                                projectionSlaves,
                                offsets,
                                masterTimestampColumnIndex,
                                columnSources,
                                columnIndices,
                                resources,
                                reduceTaskFactory,
                                workerCount
                        ),
                        isOutputTimestampRequired
                );
            }

            masterFactory.changePageFrameSizes(configuration.getSqlSmallPageFrameMinRows(), configuration.getSqlSmallPageFrameMaxRows());

            perWorkerFilters = compileWorkerFiltersConditionally(
                    executionContext,
                    filter,
                    workerCount,
                    filterExpr,
                    masterFactory.getMetadata()
            );

            if (keyTypesCopy.getColumnCount() == 0) {
                // Transfer ownership to the factory. keyFunctions is empty on this not-keyed
                // branch (no keys means no virtual key functions), so nulling it out transfers
                // ownership correctly.
                final JoinRecordMetadata innerMetadata0 = innerMetadata;
                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<HorizonJoinSlaveState> slaveStates0 = slaveStates;
                final AsyncHorizonJoinResources resources = new AsyncHorizonJoinResources(
                        perWorkerGroupByFunctions,
                        null,
                        null,
                        LegacyRuntimeArguments.filterResources(compiledFilter, bindVarMemory, bindVarFunctions, filter, filterUsedColumnIndexes, perWorkerFilters),
                        null,
                        null,
                        null
                );
                innerMetadata = null;
                groupByFunctions = null;
                keyFunctions = null;
                perWorkerGroupByFunctions = null;
                slaveStates = null;
                isSlaveFactoriesTransferred = true;
                compiledFilter = null;
                bindVarMemory = null;
                bindVarFunctions = null;
                filter = null;
                perWorkerFilters = null;

                isMasterFactoryTransferred = true;
                return new AsyncMultiHorizonJoinNotKeyedRecordCursorFactory(
                        configuration,
                        asm,
                        executionContext.getCairoEngine(),
                        executionContext.getMessageBus(),
                        outerProjectionMetadata,
                        innerMetadata0,
                        masterFactory,
                        slaveStates0,
                        perSlaveAsOfJoinKeyTypes,
                        offsets,
                        masterTimestampColumnIndex,
                        groupByFunctions0,
                        valueTypesCopy.getColumnCount(),
                        columnSources,
                        columnIndices,
                        resources,
                        workerCount
                );
            }

            // These calls may throw, so ownership transfer must happen after them. The compiled
            // clones arrive partitioned into disjoint GROUP_BY and VIRTUAL ownership views.
            final WorkerFunctionLists workerFunctions = compilePerWorkerInnerProjectionFunctions(
                    executionContext,
                    parentModel.getColumns(),
                    innerProjectionFunctions,
                    workerCount,
                    innerMetadata,
                    projectionFunctionFlags
            );
            if (workerFunctions != null) {
                perWorkerGroupByFunctions = workerFunctions.getGroupByFunctions();
                perWorkerKeyFunctions = workerFunctions.getKeyFunctions();
            }

            // Transfer ownership to the factory
            final JoinRecordMetadata innerMetadata0 = innerMetadata;
            final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
            final ObjList<HorizonJoinSlaveState> slaveStates0 = slaveStates;
            final AsyncHorizonJoinResources resources = new AsyncHorizonJoinResources(
                    perWorkerGroupByFunctions,
                    keyFunctions,
                    perWorkerKeyFunctions,
                    LegacyRuntimeArguments.filterResources(compiledFilter, bindVarMemory, bindVarFunctions, filter, filterUsedColumnIndexes, perWorkerFilters),
                    null,
                    null,
                    null
            );
            innerMetadata = null;
            groupByFunctions = null;
            keyFunctions = null;
            perWorkerGroupByFunctions = null;
            perWorkerKeyFunctions = null;
            slaveStates = null;
            isSlaveFactoriesTransferred = true;
            compiledFilter = null;
            bindVarMemory = null;
            bindVarFunctions = null;
            filter = null;
            perWorkerFilters = null;

            isMasterFactoryTransferred = true;
            return new AsyncMultiHorizonJoinRecordCursorFactory(
                    configuration,
                    asm,
                    executionContext.getCairoEngine(),
                    executionContext.getMessageBus(),
                    outerProjectionMetadata,
                    innerMetadata0,
                    masterFactory,
                    slaveStates0,
                    perSlaveAsOfJoinKeyTypes,
                    offsets,
                    masterTimestampColumnIndex,
                    groupByFunctions0,
                    outerProjectionFunctions,
                    keyTypesCopy,
                    valueTypesCopy,
                    groupByColumnFilter,
                    columnSources,
                    columnIndices,
                    resources,
                    workerCount
            );
        } catch (Throwable th) {
            Misc.free(innerMetadata, th);
            Misc.freeObjList(groupByFunctions, th);
            // The extracted owner key functions are the only owner of the VIRTUAL projection
            // slots (the GROUP_BY slots are owned by groupByFunctions and the COLUMN slots hold
            // no resources), so freeing them here covers the projection lists without
            // double-freeing.
            Misc.freeObjList(keyFunctions, th);
            // The per-worker views are disjoint owners of the worker clones (each clone reaches
            // exactly one view), so closing both frees every clone exactly once.
            if (perWorkerGroupByFunctions != null) {
                for (int i = 0, n = perWorkerGroupByFunctions.size(); i < n; i++) {
                    final ObjList<GroupByFunction> workerFunctions = perWorkerGroupByFunctions.getQuick(i);
                    perWorkerGroupByFunctions.setQuick(i, null);
                    PerWorkerFunctionList.close(workerFunctions, th);
                }
            }
            if (perWorkerKeyFunctions != null) {
                for (int i = 0, n = perWorkerKeyFunctions.size(); i < n; i++) {
                    final ObjList<Function> workerFunctions = perWorkerKeyFunctions.getQuick(i);
                    perWorkerKeyFunctions.setQuick(i, null);
                    PerWorkerFunctionList.close(workerFunctions, th);
                }
            }
            Misc.free(compiledFilter, th);
            Misc.free(bindVarMemory, th);
            Misc.freeObjList(bindVarFunctions, th);
            Misc.free(filter, th);
            Misc.freeObjList(slaveFilters, th);
            Misc.freeObjList(perWorkerFilters, th);
            if (slaveStates != null) {
                // States own their wrapped factories. Close and detach every state before moving
                // on to factories that construction had not wrapped yet.
                final int wrappedFactoryCount = slaveStates.size();
                Misc.freeObjList(slaveStates, th);
                for (int s = wrappedFactoryCount, n = slaveFactories.size(); s < n; s++) {
                    final RecordCursorFactory slaveFactory = slaveFactories.getQuick(s);
                    slaveFactories.setQuick(s, null);
                    Misc.free(slaveFactory, th);
                }
            } else if (!isSlaveFactoriesTransferred) {
                // Ownership has not been transferred yet: free all slave factories.
                Misc.freeObjList(slaveFactories, th);
            }
            // When transfer is true and slaveStates is null, the factory constructor owns the
            // slave factories and its own catch handles cleanup on error. Don't double-free.
            if (!isMasterFactoryTransferred) {
                Misc.free(masterFactory, th);
            }
            throw th;
        }
    }

    private RecordCursorFactory generateNoSelect(
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        ExpressionNode tableNameExpr = model.getTableNameExpr();
        if (tableNameExpr != null) {
            if (tableNameExpr.type == FUNCTION) {
                return generateFunctionQuery(model, executionContext);
            } else {
                return generateTableQuery(model, executionContext);
            }
        }
        return generateSubQuery(model, executionContext);
    }

    private RecordCursorFactory generateOrderBy(
            RecordCursorFactory recordCursorFactory,
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        // Rows that already arrive in ORDER BY order skip the sort, unless SPLICE JOIN or the single-threaded HORIZON
        // JOIN reads them by row id and only the sort can give them random access.
        final boolean isRowIdSortRequired = isRowIdSortRequired(recordCursorFactory, model);
        if (recordCursorFactory.followedOrderByAdvice() && !isRowIdSortRequired) {
            return recordCursorFactory;
        }
        // A limited sort factory takes over the LIMIT functions, and the code that builds it nulls
        // these locals; every other plan leaves them unused, and the finally block frees them.
        Function loFunc = null;
        Function hiFunc = null;
        try {
            final LowerCaseCharSequenceIntHashMap orderByColumnNameToIndexMap = model.getOrderHash();
            final ObjList<CharSequence> orderByColumnNames = orderByColumnNameToIndexMap.keys();
            final int orderByColumnCount = orderByColumnNames.size();

            if (orderByColumnCount > 0) {
                final RecordMetadata metadata = recordCursorFactory.getMetadata();
                final int timestampIndex = metadata.getTimestampIndex();

                listColumnFilterA.clear();
                intHashSet.clear();

                int orderedByTimestampIndex = -1;
                // column index sign indicates a direction;
                // therefore, 0 index is not allowed
                for (int i = 0; i < orderByColumnCount; i++) {
                    final CharSequence column = orderByColumnNames.getQuick(i);
                    int index = SqlUtil.getColumnIndexQuiet(metadata, column);

                    // check if the column type is supported
                    final int columnType = metadata.getColumnType(index);
                    if (!isComparable(columnType)) {
                        // find position of offending column
                        ObjList<ExpressionNode> nodes = model.getOrderBy();
                        int position = 0;
                        for (int j = 0, y = nodes.size(); j < y; j++) {
                            if (Chars.equals(column, nodes.getQuick(j).token)) {
                                position = nodes.getQuick(j).position;
                                break;
                            }
                        }
                        throw SqlException.$(position, ColumnType.nameOf(columnType)).put(" is not a supported type in ORDER BY clause");
                    }

                    // we also maintain a unique set of column indexes for better performance
                    if (intHashSet.add(index)) {
                        if (orderByColumnNameToIndexMap.get(column) == IQueryModel.ORDER_DIRECTION_DESCENDING) {
                            listColumnFilterA.add(-index - 1);
                        } else {
                            listColumnFilterA.add(index + 1);
                        }
                        if (i == 0 && isTimestamp(metadata.getColumnType(index))) {
                            orderedByTimestampIndex = index;
                        }
                    }
                }

                boolean preSortedByTs = false;
                // if first column index is the same as timestamp of underlying record cursor factory
                // we could have two possibilities:
                // 1. if we only have one column to order by - the cursor would already be ordered
                //    by timestamp (either ASC or DESC); we have nothing to do
                // 2. metadata of the new cursor will have the timestamp
                if (timestampIndex != -1) {
                    CharSequence column = orderByColumnNames.getQuick(0);
                    int index = SqlUtil.getColumnIndexQuiet(metadata, column);
                    if (index == timestampIndex) {
                        if (orderByColumnCount == 1) {
                            if (directionMatchesScan(orderByColumnNameToIndexMap.get(column), recordCursorFactory.getScanDirection())
                                    && !isRowIdSortRequired) {
                                return recordCursorFactory;
                            }
                        } else { // orderByColumnCount > 1
                            preSortedByTs = directionMatchesScan(orderByColumnNameToIndexMap.get(column), recordCursorFactory.getScanDirection());
                        }
                    }
                }

                GenericRecordMetadata orderedMetadata;
                int firstOrderByColumnIndex = SqlUtil.getColumnIndexQuiet(metadata, orderByColumnNames.getQuick(0));
                if (firstOrderByColumnIndex == timestampIndex) {
                    orderedMetadata = GenericRecordMetadata.copyOf(metadata);
                } else {
                    orderedMetadata = GenericRecordMetadata.copyOfSansTimestamp(metadata);
                    orderedMetadata.setTimestampIndex(orderedByTimestampIndex);
                }
                loFunc = getLoFunction(model, executionContext);
                hiFunc = getHiFunction(model, executionContext);
                final boolean isEncodedSortSupported = configuration.isSqlOrderBySortEnabled()
                        && SortKeyEncoder.isSupported(metadata, listColumnFilterA);

                if (recordCursorFactory.recordCursorSupportsRandomAccess()) {
                    if (canSortAndLimitBeOptimized(model, executionContext, loFunc, hiFunc)) {
                        if (!preSortedByTs && loFunc.isConstant() && hiFunc == null) {
                            final long lo = loFunc.getLong(null);
                            if (lo > 0 && lo <= Integer.MAX_VALUE) {
                                // Long top K has decent performance even though being single-threaded,
                                // so we prefer it over the parallel top K factory.
                                if (listColumnFilterA.size() == 1) {
                                    final int index = listColumnFilterA.getQuick(0);
                                    final int columnIndex = (index > 0 ? index : -index) - 1;
                                    if (recordCursorFactory.recordCursorSupportsLongTopK(columnIndex)) {
                                        final RecordCursorFactory sortBase = recordCursorFactory;
                                        recordCursorFactory = null;
                                        return new LongTopKRecordCursorFactory(
                                                orderedMetadata,
                                                sortBase,
                                                columnIndex,
                                                (int) lo,
                                                index > 0
                                        );
                                    }
                                }

                                // Unified parallel top-K gate: handles the direct page-frame,
                                // direct filter-stealing, and projection-peel shapes through a
                                // single branch. The wrapper (if any) answers two questions via
                                // default methods on RecordCursorFactory: how to translate an
                                // ORDER BY column index into the base metadata, and how to
                                // re-wrap the freshly-built top-K so the output shape is
                                // preserved. See io.questdb.cairo.sql.RecordCursorFactory
                                // for the default methods and the per-wrapper overrides.
                                final boolean parallelTopKEnabled = executionContext.isParallelTopKEnabled();
                                if (parallelTopKEnabled && canReachPageFrameLeafForTopK(recordCursorFactory)) {
                                    final RecordCursorFactory projectionWrapper = LegacyRecordCursorFactory.canPeelForTopK(recordCursorFactory)
                                            ? recordCursorFactory : null;
                                    final RecordCursorFactory filterFactory = projectionWrapper != null
                                            ? projectionWrapper.getBaseFactory() : recordCursorFactory;
                                    // A factory may support BOTH page frames and filter stealing
                                    // (the runtime-const gate). Riding its page frames directly
                                    // dominates stealing - zero per-row filter cost, zero frames
                                    // when false - so unwrap only when page frames are missing.
                                    // Must stay consistent with buildAsyncTopKOverStolenFilter's
                                    // steal condition.
                                    final RecordCursorFactory pageFrameLeaf = !filterFactory.supportsPageFrameCursor() && LegacyRecordCursorFactory.supportsFilterStealing(filterFactory)
                                            ? filterFactory.getBaseFactory() : filterFactory;

                                    if (pageFrameLeaf != null && pageFrameLeaf.supportsPageFrameCursor()) {
                                        final RecordMetadata baseMetadata = pageFrameLeaf.getMetadata();
                                        final ListColumnFilter baseOrderByFilter = new ListColumnFilter();
                                        int baseFirstOrderByIdx = -1;
                                        boolean allKeysResolved = true;
                                        for (int i = 0, n = listColumnFilterA.size(); i < n; i++) {
                                            int signed = listColumnFilterA.getQuick(i);
                                            int projectedIdx = (signed > 0 ? signed : -signed) - 1;
                                            int baseIdx = LegacyRecordCursorFactory.translateOrderByColumnToBase(recordCursorFactory, projectedIdx);
                                            if (baseIdx < 0) {
                                                allKeysResolved = false;
                                                break;
                                            }
                                            baseOrderByFilter.add(signed > 0 ? (baseIdx + 1) : -(baseIdx + 1));
                                            if (i == 0) {
                                                baseFirstOrderByIdx = baseIdx;
                                            }
                                        }

                                        if (allKeysResolved) {
                                            IQueryModel.restoreWhereClause(expressionNodePool, model);

                                            final RecordCursorFactory topK = buildAsyncTopKOverStolenFilter(
                                                    executionContext,
                                                    filterFactory,
                                                    pageFrameLeaf,
                                                    baseMetadata,
                                                    baseOrderByFilter,
                                                    baseFirstOrderByIdx,
                                                    lo
                                            );

                                            return projectionWrapper == null
                                                    ? topK
                                                    : LegacyRecordCursorFactory.rewrapOverTopK(projectionWrapper, topK, orderedMetadata);
                                        }
                                    }
                                }
                            }
                        }

                        final int baseCursorTimestampIndex = preSortedByTs ? timestampIndex : -1;
                        if (isEncodedSortSupported) {
                            final long sortValueMaxBytes = configuration.getSqlSortValueMaxBytes();
                            final LimitBounds bounds = LegacyRuntimeArguments.limitBounds(loFunc, hiFunc, getLimitPosition(model));
                            loFunc = null;
                            hiFunc = null;
                            final RecordCursorFactory sortBase = recordCursorFactory;
                            recordCursorFactory = null;
                            return new EncodedSortLimitedLightRecordCursorFactory(
                                    configuration,
                                    orderedMetadata,
                                    sortBase,
                                    bounds,
                                    listColumnFilterA.copy(),
                                    baseCursorTimestampIndex,
                                    baseCursorTimestampIndex != -1
                                            && sortBase.getScanDirection() != SortedRecordCursorFactory.getScanDirection(listColumnFilterA),
                                    null,
                                    sortValueMaxBytes
                            );
                        }
                        final RecordComparator comparator = recordComparatorCompiler.newInstance(metadata, listColumnFilterA);
                        final LimitBounds bounds = LegacyRuntimeArguments.limitBounds(loFunc, hiFunc, getLimitPosition(model));
                        loFunc = null;
                        hiFunc = null;
                        final RecordCursorFactory sortBase = recordCursorFactory;
                        recordCursorFactory = null;
                        return new LimitedSizeSortedLightRecordCursorFactory(
                                configuration,
                                orderedMetadata,
                                sortBase,
                                comparator,
                                bounds,
                                listColumnFilterA.copy(),
                                baseCursorTimestampIndex
                        );
                    } else {
                        if (isEncodedSortSupported) {
                            final RecordCursorFactory sortBase = recordCursorFactory;
                            recordCursorFactory = null;
                            return new EncodedSortLightRecordCursorFactory(
                                    configuration,
                                    orderedMetadata,
                                    sortBase,
                                    listColumnFilterA.copy()
                            );
                        }

                        if (recordCursorFactory instanceof VirtualRecordCursorFactory virtualFactory) {
                            IntList materializedColIndices = null;
                            IntList materializedColTypes = null;
                            final int threshold = configuration.getSqlSortKeyMaterializationThreshold();
                            for (int i = 0, n = listColumnFilterA.size(); i < n; i++) {
                                int encoded = listColumnFilterA.getQuick(i);
                                int colIdx = (encoded > 0 ? encoded : -encoded) - 1;
                                int colType = metadata.getColumnType(colIdx);
                                final short colTypeTag = ColumnType.tagOf(colType);
                                if (ColumnType.isFixedSize(colTypeTag)
                                        && colTypeTag != ColumnType.IPv4
                                        && (ColumnType.sizeOf(colType) <= Long.BYTES
                                        || colTypeTag == ColumnType.DECIMAL128
                                        || colTypeTag == ColumnType.DECIMAL256)
                                        && virtualFactory.getColumnComplexity(colIdx) > threshold) {
                                    if (materializedColIndices == null) {
                                        materializedColIndices = new IntList();
                                        materializedColTypes = new IntList();
                                    }
                                    materializedColIndices.add(colIdx);
                                    materializedColTypes.add(colType);
                                }
                            }
                            if (materializedColIndices != null) {
                                // Reassign recordCursorFactory so the outer catch
                                // closes the wrapper too; otherwise a throw from
                                // the comparator compilation below leaks the
                                // materializing cursor's native buffers
                                // (NATIVE_TREE_CHAIN). The constructor frees the
                                // base on its own failure, so hand it over first.
                                final RecordCursorFactory materializedBase = recordCursorFactory;
                                recordCursorFactory = null;
                                recordCursorFactory = new SortKeyMaterializingRecordCursorFactory(
                                        configuration,
                                        orderedMetadata,
                                        materializedBase,
                                        materializedColIndices,
                                        materializedColTypes
                                );
                            }
                        }

                        // Null-before-risky: SortedLightRecordCursorFactory's
                        // ctor catch frees recordCursorFactory (which here
                        // already wraps any SortKeyMaterializingRecordCursorFactory
                        // bolt-on), so not nulling would let the outer catch
                        // double-free. Risky-arg calls run before the null so
                        // the outer catch still owns it on their failure.
                        final RecordComparator sortLightComparator = recordComparatorCompiler.newInstance(metadata, listColumnFilterA);
                        final ListColumnFilter sortLightFilterCopy = listColumnFilterA.copy();
                        final RecordCursorFactory sortBaseForSort = recordCursorFactory;
                        recordCursorFactory = null;
                        return new SortedLightRecordCursorFactory(
                                configuration,
                                orderedMetadata,
                                sortBaseForSort,
                                sortLightComparator,
                                sortLightFilterCopy
                        );
                    }
                }

                // when base record cursor does not support random access
                // we have to copy entire record into ordered structure
                entityColumnFilter.of(orderedMetadata.getColumnCount());
                if (isEncodedSortSupported) {
                    if (canSortAndLimitBeOptimized(model, executionContext, loFunc, hiFunc)) {
                        // copies only the rows that can enter the LIMIT window
                        final int sortTimestampIndex = firstOrderByColumnIndex == timestampIndex
                                && recordCursorFactory.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_OTHER
                                ? timestampIndex : -1;
                        final RecordSink sortSink = RecordSinkFactory.getInstance(configuration, asm, orderedMetadata, entityColumnFilter);
                        final long sortValueMaxBytes = sortValueMaxBytes(recordCursorFactory);
                        final LimitBounds bounds = LegacyRuntimeArguments.limitBounds(loFunc, hiFunc, getLimitPosition(model));
                        loFunc = null;
                        hiFunc = null;
                        final RecordCursorFactory sortBase = recordCursorFactory;
                        recordCursorFactory = null;
                        return new EncodedSortLimitedLightRecordCursorFactory(
                                configuration,
                                orderedMetadata,
                                sortBase,
                                bounds,
                                listColumnFilterA.copy(),
                                sortTimestampIndex,
                                sortTimestampIndex != -1
                                        && sortBase.getScanDirection() != SortedRecordCursorFactory.getScanDirection(listColumnFilterA),
                                sortSink,
                                sortValueMaxBytes
                        );
                    }
                    final RecordSink sortSink = RecordSinkFactory.getInstance(configuration, asm, orderedMetadata, entityColumnFilter);
                    final long sortValueMaxBytes = sortValueMaxBytes(recordCursorFactory);
                    final RecordCursorFactory sortBase = recordCursorFactory;
                    recordCursorFactory = null;
                    return new EncodedSortRecordCursorFactory(
                            configuration,
                            orderedMetadata,
                            sortBase,
                            sortSink,
                            listColumnFilterA.copy(),
                            sortValueMaxBytes
                    );
                }
                // Null-before-risky: SortedRecordCursorFactory's ctor catch
                // frees `base`, so retaining recordCursorFactory would
                // double-free. Risky-arg calls run before the null so the
                // outer catch still owns base on their failure.
                final RecordSink fullSortSink = RecordSinkFactory.getInstance(configuration, asm, orderedMetadata, entityColumnFilter);
                final RecordComparator fullSortComparator = recordComparatorCompiler.newInstance(metadata, listColumnFilterA);
                final ListColumnFilter fullSortFilterCopy = listColumnFilterA.copy();
                final long fullSortValueMaxBytes = sortValueMaxBytes(recordCursorFactory);
                final RecordCursorFactory baseForFullSort = recordCursorFactory;
                recordCursorFactory = null;
                return new SortedRecordCursorFactory(
                        configuration,
                        orderedMetadata,
                        baseForFullSort,
                        fullSortSink,
                        fullSortComparator,
                        fullSortFilterCopy,
                        fullSortValueMaxBytes
                );
            }

            return recordCursorFactory;
        } catch (Throwable e) {
            // ImplicitCastException, NumericException etc. are RuntimeException
            // and would bypass a narrower catch, leaking the partially-built factory
            // tree (which can hold native memory via PageFrameSequence).
            // recordCursorFactory may be null if a wrap-and-go ctor above took
            // ownership before throwing; Misc.free is null-safe.
            Misc.free(recordCursorFactory);
            throw e;
        } finally {
            Misc.free(loFunc);
            Misc.free(hiFunc);
        }
    }

    private RecordCursorFactory generateQuery(IQueryModel model, SqlExecutionContext executionContext, boolean processJoins) throws SqlException {
        final RecordCursorFactory factory = generateQuery0(model, executionContext, processJoins);
        if (model.getUnionModel() != null) {
            return generateSetFactory(model, factory, executionContext, null);
        }
        return factory;
    }

    private RecordCursorFactory generateQuery0(IQueryModel model, SqlExecutionContext executionContext, boolean processJoins) throws SqlException {
        if (model instanceof QueryModelWrapper wrapper) {
            QueryModel delegate = wrapper.getDelegate();
            int sid = wrapper.getShareId();
            RecordCursorFactory primaryFactory = sharedFactoryCache.get(delegate);
            boolean cached = true;
            if (primaryFactory == null) {
                primaryFactory = generateSharedSource(delegate, executionContext, processJoins);
                cached = false;
            }
            if (primaryFactory.supportsSharedCursors()) {
                sharedFactoryCache.put(delegate, primaryFactory);
                return new SharedRecordCursorFactory(primaryFactory, sid);
            }
            return cached ? generateSharedSource(delegate, executionContext, processJoins) : primaryFactory;
        }

        if (model instanceof QueryModel qm && qm.hasSharedRefs()) {
            RecordCursorFactory factory = generateSharedSource(model, executionContext, processJoins);
            if (factory.supportsSharedCursors()) {
                sharedFactoryCache.put(qm, factory);
            }
            return factory;
        }

        return generateQuery0Inner(model, executionContext, processJoins);
    }

    private RecordCursorFactory generateSharedSource(IQueryModel model, SqlExecutionContext executionContext, boolean processJoins) throws SqlException {
        final boolean hasEntered = generationState.enterRegion(model, expressionNodePool);
        try {
            return generateQuery0Inner(model, executionContext, processJoins);
        } finally {
            generationState.exitRegion(hasEntered);
        }
    }

    private RecordCursorFactory generateQuery0Inner(IQueryModel model, SqlExecutionContext executionContext, boolean processJoins) throws SqlException {
        generationState.enterModel(model);
        // Remember the last model with non-empty ORDER BY as we descend through nested models.
        // We need the ORDER BY clause in the Markout Horizon Join optimization, but it's stored
        // several levels up from the model that holds the join clause.
        boolean pushed = false;
        final ExpressionNode originatingViewNameExpr = model.getOriginatingViewNameExpr();
        final int previousExecutionRequirementPosition = originatingViewNameExpr != null
                ? functionParser.enterExecutionRequirementPosition(originatingViewNameExpr.position)
                : -1;
        final IQueryModel savedOrderByModel = lastSeenOrderByModel;
        final boolean wasLatestByInput = isLatestByInput;
        try {
            final ObjList<ExpressionNode> orderBy = model.getOrderBy();
            if (orderBy != null && orderBy.size() > 0) {
                lastSeenOrderByModel = model;

                // when order-by specific here it would be pointless to require timestamp from the
                // nested models
                executionContext.pushTimestampRequiredFlag(false);
                pushed = true;
            }
            RecordCursorFactory factory;

            isLatestByInput = wasLatestByInput || model.getLatestBy().size() > 0;
            factory = generateSelect(model, executionContext, processJoins);
            isLatestByInput = wasLatestByInput;
            factory = generateFilter(factory, model, executionContext);
            factory = generateLatestBy(factory, model);
            factory = generateOrderBy(factory, model, executionContext);
            factory = generateLimit(factory, model, executionContext);

            return factory;
        } finally {
            generationState.exitModel(model);
            if (originatingViewNameExpr != null) {
                functionParser.restoreExecutionRequirementPosition(previousExecutionRequirementPosition);
            }
            lastSeenOrderByModel = savedOrderByModel;
            isLatestByInput = wasLatestByInput;
            if (pushed) {
                executionContext.popTimestampRequiredFlag();
            }
        }
    }

    @NotNull
    private RecordCursorFactory generateSampleBy(
            IQueryModel model,
            SqlExecutionContext executionContext,
            ExpressionNode sampleByNode,
            ExpressionNode sampleByUnits
    ) throws SqlException {
        final ExpressionNode timezoneName = model.getSampleByTimezoneName();
        Function timezoneNameFunc = null;
        final int timezoneNameFuncPos;
        final ExpressionNode offset = model.getSampleByOffset();
        Function offsetFunc = null;
        final int offsetFuncPos;
        Function sampleFromFunc = null;
        final int sampleFromFuncPos;
        Function sampleToFunc = null;
        final int sampleToFuncPos;

        RecordCursorFactory factory = null;
        // Catch-visible owners of the assembled group-by/projection functions. The transfer
        // blocks before the adopting factory constructors null them out; until then the catch
        // frees them via GroupByUtils.freeAssembledProjectionFunctions(). groupByFunctions is
        // intentionally not freed in the catch - its entries are aliased in the outer projection
        // list.
        ObjList<GroupByFunction> groupByFunctions;
        ObjList<Function> innerProjectionFunctions = null;
        ObjList<Function> outerProjectionFunctions = null;
        try {

            if (timezoneName != null) {
                timezoneNameFunc = functionParser.parseFunction(
                        timezoneName,
                        EmptyRecordMetadata.INSTANCE,
                        executionContext
                );
                timezoneNameFuncPos = timezoneName.position;
                coerceRuntimeConstantType(timezoneNameFunc, STRING, executionContext, "timezone must be a constant expression of STRING or CHAR type", timezoneNameFuncPos);
            } else {
                timezoneNameFunc = StrConstant.NULL;
                timezoneNameFuncPos = 0;
            }

            if (offset != null) {
                offsetFunc = functionParser.parseFunction(
                        offset,
                        EmptyRecordMetadata.INSTANCE,
                        executionContext
                );
                offsetFuncPos = offset.position;
                coerceRuntimeConstantType(offsetFunc, STRING, executionContext, "offset must be a constant expression of STRING or CHAR type", offsetFuncPos);
            } else {
                offsetFunc = StrConstant.NULL;
                offsetFuncPos = 0;
            }
            // We require timestamp with asc order.
            final int timestampIndex;
            // Require timestamp in sub-query when it's not additionally specified as timestamp(col).
            executionContext.pushTimestampRequiredFlag(model.getTimestamp() == null);
            try {
                factory = generateSubQuery(model, executionContext);
                timestampIndex = getTimestampIndex(model, factory);
                if (timestampIndex == -1) {
                    throw SqlException.$(model.getModelPosition(), "base query does not provide designated TIMESTAMP column");
                }
                if (factory.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_FORWARD) {
                    throw SqlException.$(model.getModelPosition(), "base query does not provide ASC order over designated TIMESTAMP column");
                }
            } catch (Throwable e) {
                Misc.free(factory);
                factory = null;
                throw e;
            } finally {
                executionContext.popTimestampRequiredFlag();
            }

            final RecordMetadata baseMetadata = factory.getMetadata();
            ObjList<ExpressionNode> sampleByFill = model.getSampleByFill();
            final int timestampType = baseMetadata.getColumnType(timestampIndex);
            final TimestampDriver timestampDriver = getTimestampDriver(timestampType);

            if (model.getSampleByFrom() != null) {
                sampleFromFunc = functionParser.parseFunction(model.getSampleByFrom(), EmptyRecordMetadata.INSTANCE, executionContext);
                sampleFromFuncPos = model.getSampleByFrom().position;
                coerceRuntimeConstantType(sampleFromFunc, timestampType, executionContext, "from lower bound must be a constant expression convertible to a TIMESTAMP", sampleFromFuncPos);
            } else {
                sampleFromFunc = timestampDriver.getTimestampConstantNull();
                sampleFromFuncPos = 0;
            }

            if (model.getSampleByTo() != null) {
                sampleToFunc = functionParser.parseFunction(model.getSampleByTo(), EmptyRecordMetadata.INSTANCE, executionContext);
                sampleToFuncPos = model.getSampleByTo().position;
                coerceRuntimeConstantType(sampleToFunc, timestampType, executionContext, "to upper bound must be a constant expression convertible to a TIMESTAMP", sampleToFuncPos);
            } else {
                sampleToFunc = timestampDriver.getTimestampConstantNull();
                sampleToFuncPos = 0;
            }

            final boolean isFromTo = sampleFromFunc != timestampDriver.getTimestampConstantNull() || sampleToFunc != timestampDriver.getTimestampConstantNull();
            // The conversion below replaces a bound with a constant, so code generation records first which bounds
            // are constants. A bound that is not a constant, such as an expression over now() or current_user(),
            // can read another value at execution than the conversion reads, see the flags below.
            final boolean isSampleFromConstant = sampleFromFunc.isConstant();
            final boolean isSampleToConstant = sampleToFunc.isConstant();
            boolean isSampleFromUtc = false;
            boolean isSampleToUtc = false;
            // The unit of the stride, not its length, makes a stride sub-day: SAMPLE BY 24h is
            // sub-day, and SAMPLE BY 1d is not, although both strides span a day.
            final ExpressionNode unitNode = model.getSampleByUnit();
            final ExpressionNode strideNode = model.getSampleBy();
            final char unitChar = unitNode != null
                    ? unitNode.token.charAt(0)
                    : strideNode.token.charAt(strideNode.token.length() - 1);
            final boolean isSubDayUnit = CommonUtils.isSubDayUnit(unitChar);
            // For sub-day strides with a timezone, the old SAMPLE BY cursor receives
            // FROM/TO as local time but uses them as UTC for bucket anchoring. Convert
            // FROM/TO to UTC so the cursor anchors correctly. The conversion reads the
            // zone and the bounds here, before execution binds the variables, so it
            // rejects a bind variable in the zone, in FROM or in TO. Without FROM and TO
            // there is nothing to convert, and the zone may be a bind variable.
            if (timezoneName != null && isFromTo) {
                if (isSubDayUnit) {
                    final ExpressionNode timezoneBindVariable = findBindVariable(timezoneName);
                    if (timezoneBindVariable != null) {
                        throw SqlException.$(timezoneBindVariable.position, "timezone must not contain a bind variable when SAMPLE BY has FROM or TO and a stride shorter than a day");
                    }
                    CharSequence tz = timezoneNameFunc.getStrA(null);
                    if (tz != null) {
                        try {
                            TimeZoneRules tzRules = timestampDriver.getTimezoneRules(
                                    DateLocaleFactory.EN_LOCALE,
                                    tz
                            );
                            // Construct each replacement first, swap it into the owner variable,
                            // and only then close the stale original: the owner variable must
                            // hold a live reference at every point, so the catch closes exactly
                            // the still-owned functions if the construction or the later TO
                            // conversion throws.
                            if (sampleFromFunc != timestampDriver.getTimestampConstantNull()) {
                                final ExpressionNode fromBindVariable = findBindVariable(model.getSampleByFrom());
                                if (fromBindVariable != null) {
                                    throw SqlException.$(fromBindVariable.position, "from lower bound must not contain a bind variable when SAMPLE BY has a time zone and a stride shorter than a day");
                                }
                                int fromFuncType = ColumnType.getTimestampType(sampleFromFunc.getType());
                                long fromTs = timestampDriver.from(sampleFromFunc.getTimestamp(null), fromFuncType);
                                if (fromTs != Numbers.LONG_NULL) {
                                    final Function staleFromFunc = sampleFromFunc;
                                    sampleFromFunc = TimestampConstant.newInstance(
                                            timestampDriver.toUTC(fromTs, tzRules),
                                            timestampType
                                    );
                                    Misc.free(staleFromFunc);
                                    isSampleFromUtc = true;
                                }
                            }
                            if (sampleToFunc != timestampDriver.getTimestampConstantNull()) {
                                final ExpressionNode toBindVariable = findBindVariable(model.getSampleByTo());
                                if (toBindVariable != null) {
                                    throw SqlException.$(toBindVariable.position, "to upper bound must not contain a bind variable when SAMPLE BY has a time zone and a stride shorter than a day");
                                }
                                int toFuncType = ColumnType.getTimestampType(sampleToFunc.getType());
                                long toTs = timestampDriver.from(sampleToFunc.getTimestamp(null), toFuncType);
                                if (toTs != Numbers.LONG_NULL) {
                                    final Function staleToFunc = sampleToFunc;
                                    sampleToFunc = TimestampConstant.newInstance(
                                            timestampDriver.toUTC(toTs, tzRules),
                                            timestampType
                                    );
                                    Misc.free(staleToFunc);
                                    isSampleToUtc = true;
                                }
                            }
                        } catch (NumericException e) {
                            throw SqlException.$(timezoneName.position, "invalid timezone: ").put(tz);
                        }
                    }
                }
            }

            final TimestampSampler timestampSampler;
            int fillCount = sampleByFill.size();

            // sampleByFill is originally set up based on GroupByFunctions in BottomUpColumns,
            // but TopDownColumns may have different order and count with BottomUpColumns.
            // Need to reorganize sampleByFill according to the position relationship between
            // TopDownColumns and BottomUpColumns to ensure correct fill value alignment.
            if (fillCount > 1 && model.getTopDownColumns().size() != 0) {
                tempColumnsList.clear();
                for (int i = 0, n = model.getBottomUpColumns().size(); i < n; i++) {
                    final QueryColumn column = model.getBottomUpColumns().getQuick(i);
                    if (!column.isWindowExpression()) {
                        final ExpressionNode node = column.getAst();
                        if (node.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(node.token)) {
                            tempColumnsList.add(column);
                        }
                    }
                }

                tempExpressionNodeList.clear();
                for (int i = 0, n = model.getTopDownColumns().size(); i < n; i++) {
                    int index = tempColumnsList.indexOf(model.getTopDownColumns().getQuick(i));
                    if (index != -1 && fillCount > index) {
                        tempExpressionNodeList.add(sampleByFill.getQuick(index));
                    }
                }
                sampleByFill = tempExpressionNodeList;
                fillCount = sampleByFill.size();
            }

            if (sampleByUnits == null) {
                final CharSequence stride = sampleByNode.token;
                final int unitIndex = CommonUtils.findPositiveIntervalEndIndex(stride, sampleByNode.position, "sample");
                final long interval = CommonUtils.parsePositiveInterval(stride, unitIndex, sampleByNode.position, "sample", Numbers.INT_NULL, '?');
                TimestampSamplerFactory.validateStride(timestampType, interval, stride.charAt(unitIndex), sampleByNode.position);
                timestampSampler = LegacySimpleTimestampSampler.of(TimestampSamplerFactory.getInstance(timestampDriver, interval, stride.charAt(unitIndex), sampleByNode.position + unitIndex));
            } else {
                Function sampleByPeriod = functionParser.parseFunction(
                        sampleByNode,
                        EmptyRecordMetadata.INSTANCE,
                        executionContext
                );
                if (!sampleByPeriod.isConstant() || (sampleByPeriod.getType() != LONG && sampleByPeriod.getType() != INT)) {
                    Misc.free(sampleByPeriod);
                    throw SqlException.$(sampleByNode.position, "sample by period must be a constant expression of INT or LONG type");
                }
                long period = sampleByPeriod.getLong(null);
                sampleByPeriod.close();
                timestampSampler = newTimestampSampler(timestampDriver, period, sampleByUnits.token, sampleByUnits.position);
                TimestampSamplerFactory.validateStride(timestampType, period, sampleByUnits.token.charAt(0), sampleByNode.position);
            }

            keyTypes.clear();
            valueTypes.clear();
            listColumnFilterA.clear();

            if (fillCount == 1 && Chars.equalsLowerCaseAscii(sampleByFill.getQuick(0).token, "linear")) {
                valueTypes.add(BYTE); // gap flag

                final int columnCount = baseMetadata.getColumnCount();
                groupByFunctions = new ObjList<>(columnCount);
                outerProjectionFunctions = new ObjList<>(columnCount);
                innerProjectionFunctions = new ObjList<>(columnCount);
                final GenericRecordMetadata projectionMetadata = new GenericRecordMetadata();
                final IntList projectionFunctionFlags = new IntList(columnCount);

                GroupByUtils.assembleGroupByFunctions(
                        functionParser,
                        sqlNodeStack,
                        model,
                        executionContext,
                        baseMetadata,
                        timestampIndex,
                        isBaseTimestampAscending(factory, timestampIndex),
                        false,
                        groupByFunctions,
                        groupByFunctionPositions,
                        outerProjectionFunctions,
                        innerProjectionFunctions,
                        recordFunctionPositions,
                        projectionFunctionFlags,
                        projectionMetadata,
                        valueTypes,
                        keyTypes,
                        listColumnFilterA,
                        sampleByFill,
                        validateSampleByFillType,
                        model.getColumns(),
                        null
                );

                if (!model.hasGroupingSets()) {
                    guardAgainstGroupingFunctionWithoutGroupingSets(groupByFunctions);
                }

                final ArrayColumnTypes interpolationKeyTypes = new ArrayColumnTypes().addAll(keyTypes);
                final ArrayColumnTypes interpolationValueTypes = new ArrayColumnTypes().addAll(valueTypes);
                final ListColumnFilter interpolationColumnFilter = listColumnFilterA.copy();
                final IntList interpolationFunctionPositions = new IntList(groupByFunctionPositions);
                boolean isPreAggregated = false;
                final long linearOffset = offsetFunc.isConstant() && offsetFunc.getStrA(null) != null
                        ? Dates.parseOffset(offsetFunc.getStrA(null)) : Numbers.LONG_NULL;
                if (executionContext.isStreamGroupByEnabled()
                        && timestampSampler instanceof SimpleTimestampSampler
                        && sampleByUnits == null
                        && model.getSampleByOffset() != null
                        && model.getSampleByFrom() == null
                        && model.getSampleByTo() == null
                        && timezoneNameFunc.isConstant()
                        && (timezoneNameFunc.getStrA(null) == null || Chars.equalsIgnoreCase(timezoneNameFunc.getStrA(null), "UTC"))
                        && linearOffset != Numbers.LONG_NULL
                        && Numbers.decodeLowInt(linearOffset) == 0
                        && isBaseTimestampAscending(factory, timestampIndex)) {
                    boolean isSupported = true;
                    for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
                        final GroupByFunction function = groupByFunctions.getQuick(i);
                        if (!function.isScalar() || !function.isStateSelfContained() || !function.isStableWithinExecution()) {
                            isSupported = false;
                            break;
                        }
                    }
                    if (isSupported) {
                        final RecordCursorFactory base = factory;
                        factory = null;
                        factory = generateSampleByLinearStream(model, executionContext, base, timestampIndex,
                                outerProjectionFunctions, interpolationValueTypes, interpolationKeyTypes);
                        isPreAggregated = factory != base;
                    }
                }

                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                innerProjectionFunctions = null;
                outerProjectionFunctions = null;
                // Transfer ownership of the temporal parameter functions to the factory
                // constructor; the catch no longer frees them once the constructor is entered.
                final Function timezoneNameFunc0 = timezoneNameFunc;
                final Function offsetFunc0 = offsetFunc;
                final Function sampleFromFunc0 = sampleFromFunc;
                final Function sampleToFunc0 = sampleToFunc;
                timezoneNameFunc = null;
                offsetFunc = null;
                sampleFromFunc = null;
                sampleToFunc = null;
                final RecordCursorFactory base0 = factory;
                factory = null;
                return new SampleByInterpolateRecordCursorFactory(
                        asm,
                        configuration,
                        base0,
                        projectionMetadata,
                        groupByFunctions0,
                        outerProjectionFunctions0,
                        timestampSampler,
                        model,
                        interpolationColumnFilter,
                        interpolationKeyTypes,
                        interpolationValueTypes,
                        entityColumnFilter,
                        interpolationFunctionPositions,
                        timestampIndex,
                        timestampType,
                        timezoneNameFunc0,
                        timezoneNameFuncPos,
                        offsetFunc0,
                        offsetFuncPos,
                        sampleFromFunc0,
                        sampleToFunc0,
                        isPreAggregated
                );
            }

            valueTypes.add(timestampType); // first value is always timestamp

            final int columnCount = model.getColumns().size();
            groupByFunctions = new ObjList<>(columnCount);
            innerProjectionFunctions = new ObjList<>(columnCount);
            outerProjectionFunctions = new ObjList<>(columnCount);
            final GenericRecordMetadata projectionMetadata = new GenericRecordMetadata();
            final IntList projectionFunctionFlags = new IntList(columnCount);

            GroupByUtils.assembleGroupByFunctions(
                    functionParser,
                    sqlNodeStack,
                    model,
                    executionContext,
                    baseMetadata,
                    timestampIndex,
                    isBaseTimestampAscending(factory, timestampIndex),
                    false,
                    groupByFunctions,
                    groupByFunctionPositions,
                    outerProjectionFunctions,
                    innerProjectionFunctions,
                    recordFunctionPositions,
                    projectionFunctionFlags,
                    projectionMetadata,
                    valueTypes,
                    keyTypes,
                    listColumnFilterA,
                    sampleByFill,
                    validateSampleByFillType,
                    model.getColumns(),
                    null
            );

            if (!model.hasGroupingSets()) {
                guardAgainstGroupingFunctionWithoutGroupingSets(groupByFunctions);
            }

            boolean isFillNone = fillCount == 0 || fillCount == 1 && Chars.equalsLowerCaseAscii(sampleByFill.getQuick(0).token, "none");
            // The first/last index optimisation reads values straight from raw page addresses
            // with no type-cast guard, so it cannot read a parquet column decoded in its
            // pre-conversion source type. Let the guarded SAMPLE BY group-by handle those.
            boolean allGroupsFirstLast = isFillNone
                    && allGroupsFirstLastWithSingleSymbolFilter(model, baseMetadata)
                    && !factory.hasParquetConvertedColumns(executionContext);
            if (allGroupsFirstLast) {
                SingleSymbolFilter symbolFilter = factory.convertToSampleByIndexPageFrameCursorFactory();
                if (symbolFilter != null) {
                    int symbolColIndex = getSampleBySymbolKeyIndex(model, baseMetadata);
                    // The index-backed first/last factory walks the index through
                    // IndexReader.getFrameCursor(), which hands out a raw address into a contiguous
                    // run of row ids. Only the BITMAP reader can do that -- a posting reader stores
                    // row ids encoded, implements no frame cursor, and inherits the interface
                    // default that throws UnsupportedOperationException on the first frame. So a
                    // POSTING-indexed key belongs on the ordinary SAMPLE BY group-by below, which
                    // reads the same rows through the row cursor and answers correctly.
                    final boolean hasFrameCursor = IndexType.isBitmap(baseMetadata.getColumnIndexType(symbolFilter.getColumnIndex()));
                    if (hasFrameCursor && (symbolColIndex == -1 || symbolFilter.getColumnIndex() == symbolColIndex)) {
                        // The index-backed first/last factory reads its values straight from page
                        // frames and adopts none of the assembled projection functions - it only
                        // needs the projection metadata. Close the assembled graph here instead of
                        // abandoning it to the GC; eligibility limits it to resource-benign
                        // first/last-over-column trees, so this is exact-once hygiene and Java
                        // allocation, never native state.
                        GroupByUtils.freeAssembledProjectionFunctions(outerProjectionFunctions, innerProjectionFunctions);
                        innerProjectionFunctions = null;
                        outerProjectionFunctions = null;
                        // Transfer ownership of the temporal parameter functions to the factory
                        // constructor; the catch no longer frees them once the constructor is entered.
                        final Function timezoneNameFunc0 = timezoneNameFunc;
                        final Function offsetFunc0 = offsetFunc;
                        final Function sampleFromFunc0 = sampleFromFunc;
                        final Function sampleToFunc0 = sampleToFunc;
                        timezoneNameFunc = null;
                        offsetFunc = null;
                        sampleFromFunc = null;
                        sampleToFunc = null;
                        return new SampleByFirstLastRecordCursorFactory(
                                configuration,
                                factory,
                                timestampSampler,
                                projectionMetadata,
                                model.getColumns(),
                                baseMetadata,
                                timezoneNameFunc0,
                                timezoneNameFuncPos,
                                offsetFunc0,
                                offsetFuncPos,
                                timestampIndex,
                                symbolFilter,
                                configuration.getSampleByIndexSearchPageSize(),
                                sampleFromFunc0,
                                sampleFromFuncPos,
                                sampleToFunc0,
                                sampleToFuncPos
                        );
                    }
                    factory.revertFromSampleByIndexPageFrameCursorFactory();
                }
            }

            // The cursors of the not-keyed factories below sample in UTC, as the GROUP BY path does,
            // when the conversion above made FROM UTC, the execution reads the same time zone string
            // as the conversion, and no bound that the cursor reads is a runtime constant that the
            // conversion made UTC, see AbstractNoRecordSampleByCursor.of(). Otherwise, they add the
            // time zone offset to every timestamp, also on top of a bound that the conversion made UTC
            // (#7743). Every such cursor reads FROM, but only the FILL(NULL) and FILL(value) cursor
            // reads TO, in its end fill. of() saves the numeric offset for a rewind before the first
            // read, such as the one LIMIT makes, except for a cursor that reads a bound the conversion
            // changed: that cursor rewinds to a zero offset. The FILL(PREV) and FILL(NONE) factories
            // therefore take isSampleFromUtc and isSampleFromRuntimeUtc, and the FILL(NULL) and
            // FILL(value) factories take isSampleFromOrToUtc and isSampleFromOrToRuntimeUtc. The keyed
            // factories reject FROM and TO, and the FILL(LINEAR) and first/last index factories above
            // do not use that cursor, so they take no flag. The FILL(PREV), FILL(NULL) and FILL(value)
            // factories also take isSubDayUnit: their cursor adds the time zone offset to a FROM that
            // code generation left in local time only for a stride in hours, minutes, seconds or a
            // smaller unit, see AbstractNoRecordSampleByCursor.initTimestamps(), and the FILL(NULL)
            // and FILL(value) cursor starts the end fill from the local calendar grid only for a
            // stride in days, weeks, months or years, see SampleByFillValueNotKeyedRecordCursor.hasNext().
            final boolean isSampleFromOrToUtc = isSampleFromUtc || isSampleToUtc;
            final boolean isSampleFromRuntimeUtc = isSampleFromUtc && !isSampleFromConstant;
            final boolean isSampleFromOrToRuntimeUtc = isSampleFromRuntimeUtc || (isSampleToUtc && !isSampleToConstant);

            if (!isFillNone && keyTypes.getColumnCount() > 0 && factory.isRewindRecomputing() && !isOverLaxCopy(factory)) {
                final RecordCursorFactory base = factory;
                factory = null;
                factory = materialize(base, false);
            }

            if (fillCount == 1 && Chars.equalsLowerCaseAscii(sampleByFill.getQuick(0).token, "prev")) {
                if (keyTypes.getColumnCount() == 0) {
                    final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                    final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                    innerProjectionFunctions = null;
                    outerProjectionFunctions = null;
                    // Transfer ownership of the temporal parameter functions to the factory
                    // constructor; the catch no longer frees them once the constructor is entered.
                    final Function timezoneNameFunc0 = timezoneNameFunc;
                    final Function offsetFunc0 = offsetFunc;
                    final Function sampleFromFunc0 = sampleFromFunc;
                    final Function sampleToFunc0 = sampleToFunc;
                    timezoneNameFunc = null;
                    offsetFunc = null;
                    sampleFromFunc = null;
                    sampleToFunc = null;
                    return new SampleByFillPrevNotKeyedRecordCursorFactory(
                            asm,
                            configuration,
                            factory,
                            timestampSampler,
                            projectionMetadata,
                            groupByFunctions0,
                            outerProjectionFunctions0,
                            timestampIndex,
                            timestampType,
                            valueTypes.getColumnCount(),
                            timezoneNameFunc0,
                            timezoneNameFuncPos,
                            offsetFunc0,
                            offsetFuncPos,
                            sampleFromFunc0,
                            sampleFromFuncPos,
                            sampleToFunc0,
                            sampleToFuncPos,
                            isSampleFromUtc,
                            isSampleFromRuntimeUtc,
                            isSubDayUnit
                    );
                }

                guardAgainstFromToWithKeyedSampleBy(isFromTo);

                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                innerProjectionFunctions = null;
                outerProjectionFunctions = null;
                // Transfer ownership of the temporal parameter functions to the factory
                // constructor; the catch no longer frees them once the constructor is entered.
                final Function timezoneNameFunc0 = timezoneNameFunc;
                final Function offsetFunc0 = offsetFunc;
                final Function sampleFromFunc0 = sampleFromFunc;
                final Function sampleToFunc0 = sampleToFunc;
                timezoneNameFunc = null;
                offsetFunc = null;
                sampleFromFunc = null;
                sampleToFunc = null;
                return new SampleByFillPrevRecordCursorFactory(
                        asm,
                        configuration,
                        factory,
                        timestampSampler,
                        listColumnFilterA,
                        keyTypes,
                        valueTypes,
                        projectionMetadata,
                        groupByFunctions0,
                        outerProjectionFunctions0,
                        timestampIndex,
                        timestampType,
                        timezoneNameFunc0,
                        timezoneNameFuncPos,
                        offsetFunc0,
                        offsetFuncPos,
                        sampleFromFunc0,
                        sampleFromFuncPos,
                        sampleToFunc0,
                        sampleToFuncPos
                );
            }

            if (isFillNone) {
                if (keyTypes.getColumnCount() == 0) {
                    // this sample by is not keyed
                    final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                    final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                    innerProjectionFunctions = null;
                    outerProjectionFunctions = null;
                    // Transfer ownership of the temporal parameter functions to the factory
                    // constructor; the catch no longer frees them once the constructor is entered.
                    final Function timezoneNameFunc0 = timezoneNameFunc;
                    final Function offsetFunc0 = offsetFunc;
                    final Function sampleFromFunc0 = sampleFromFunc;
                    final Function sampleToFunc0 = sampleToFunc;
                    timezoneNameFunc = null;
                    offsetFunc = null;
                    sampleFromFunc = null;
                    sampleToFunc = null;
                    return new SampleByFillNoneNotKeyedRecordCursorFactory(
                            asm,
                            configuration,
                            factory,
                            timestampSampler,
                            projectionMetadata,
                            groupByFunctions0,
                            outerProjectionFunctions0,
                            valueTypes.getColumnCount(),
                            timestampIndex,
                            timestampType,
                            timezoneNameFunc0,
                            timezoneNameFuncPos,
                            offsetFunc0,
                            offsetFuncPos,
                            sampleFromFunc0,
                            sampleFromFuncPos,
                            sampleToFunc0,
                            sampleToFuncPos,
                            isSampleFromUtc,
                            isSampleFromRuntimeUtc
                    );
                }

                guardAgainstFromToWithKeyedSampleBy(isFromTo);

                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                innerProjectionFunctions = null;
                outerProjectionFunctions = null;
                // Transfer ownership of the temporal parameter functions to the factory
                // constructor; the catch no longer frees them once the constructor is entered.
                final Function timezoneNameFunc0 = timezoneNameFunc;
                final Function offsetFunc0 = offsetFunc;
                final Function sampleFromFunc0 = sampleFromFunc;
                final Function sampleToFunc0 = sampleToFunc;
                timezoneNameFunc = null;
                offsetFunc = null;
                sampleFromFunc = null;
                sampleToFunc = null;
                return new SampleByFillNoneRecordCursorFactory(
                        asm,
                        configuration,
                        factory,
                        projectionMetadata,
                        groupByFunctions0,
                        outerProjectionFunctions0,
                        timestampSampler,
                        listColumnFilterA,
                        keyTypes,
                        valueTypes,
                        timestampIndex,
                        timestampType,
                        timezoneNameFunc0,
                        timezoneNameFuncPos,
                        offsetFunc0,
                        offsetFuncPos,
                        sampleFromFunc0,
                        sampleFromFuncPos,
                        sampleToFunc0,
                        sampleToFuncPos
                );
            }

            if (fillCount == 1 && isNullKeyword(sampleByFill.getQuick(0).token)) {
                if (keyTypes.getColumnCount() == 0) {
                    final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                    final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                    innerProjectionFunctions = null;
                    outerProjectionFunctions = null;
                    // Transfer ownership of the temporal parameter functions to the factory
                    // constructor; the catch no longer frees them once the constructor is entered.
                    final Function timezoneNameFunc0 = timezoneNameFunc;
                    final Function offsetFunc0 = offsetFunc;
                    final Function sampleFromFunc0 = sampleFromFunc;
                    final Function sampleToFunc0 = sampleToFunc;
                    timezoneNameFunc = null;
                    offsetFunc = null;
                    sampleFromFunc = null;
                    sampleToFunc = null;
                    return new SampleByFillNullNotKeyedRecordCursorFactory(
                            asm,
                            configuration,
                            factory,
                            timestampSampler,
                            projectionMetadata,
                            groupByFunctions0,
                            outerProjectionFunctions0,
                            recordFunctionPositions,
                            valueTypes.getColumnCount(),
                            timestampIndex,
                            timestampType,
                            timezoneNameFunc0,
                            timezoneNameFuncPos,
                            offsetFunc0,
                            offsetFuncPos,
                            sampleFromFunc0,
                            sampleFromFuncPos,
                            sampleToFunc0,
                            sampleToFuncPos,
                            isSampleFromOrToUtc,
                            isSubDayUnit,
                            isSampleFromOrToRuntimeUtc
                    );
                }

                guardAgainstFromToWithKeyedSampleBy(isFromTo);

                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                innerProjectionFunctions = null;
                outerProjectionFunctions = null;
                // Transfer ownership of the temporal parameter functions to the factory
                // constructor; the catch no longer frees them once the constructor is entered.
                final Function timezoneNameFunc0 = timezoneNameFunc;
                final Function offsetFunc0 = offsetFunc;
                final Function sampleFromFunc0 = sampleFromFunc;
                final Function sampleToFunc0 = sampleToFunc;
                timezoneNameFunc = null;
                offsetFunc = null;
                sampleFromFunc = null;
                sampleToFunc = null;
                return new SampleByFillNullRecordCursorFactory(
                        asm,
                        configuration,
                        factory,
                        timestampSampler,
                        listColumnFilterA,
                        keyTypes,
                        valueTypes,
                        projectionMetadata,
                        groupByFunctions0,
                        outerProjectionFunctions0,
                        recordFunctionPositions,
                        timestampIndex,
                        timestampType,
                        timezoneNameFunc0,
                        timezoneNameFuncPos,
                        offsetFunc0,
                        offsetFuncPos,
                        sampleFromFunc0,
                        sampleFromFuncPos,
                        sampleToFunc0,
                        sampleToFuncPos
                );
            }

            assert fillCount > 0;

            if (keyTypes.getColumnCount() == 0) {
                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                innerProjectionFunctions = null;
                outerProjectionFunctions = null;
                // Transfer ownership of the temporal parameter functions to the factory
                // constructor; the catch no longer frees them once the constructor is entered.
                final Function timezoneNameFunc0 = timezoneNameFunc;
                final Function offsetFunc0 = offsetFunc;
                final Function sampleFromFunc0 = sampleFromFunc;
                final Function sampleToFunc0 = sampleToFunc;
                timezoneNameFunc = null;
                offsetFunc = null;
                sampleFromFunc = null;
                sampleToFunc = null;
                return new SampleByFillValueNotKeyedRecordCursorFactory(
                        asm,
                        configuration,
                        factory,
                        timestampSampler,
                        sampleByFill,
                        projectionMetadata,
                        groupByFunctions0,
                        outerProjectionFunctions0,
                        recordFunctionPositions,
                        valueTypes.getColumnCount(),
                        timestampIndex,
                        timestampType,
                        timezoneNameFunc0,
                        timezoneNameFuncPos,
                        offsetFunc0,
                        offsetFuncPos,
                        sampleFromFunc0,
                        sampleFromFuncPos,
                        sampleToFunc0,
                        sampleToFuncPos,
                        isSampleFromOrToUtc,
                        isSubDayUnit,
                        isSampleFromOrToRuntimeUtc
                );
            }

            guardAgainstFromToWithKeyedSampleBy(isFromTo);

            final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
            final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
            innerProjectionFunctions = null;
            outerProjectionFunctions = null;
            // Transfer ownership of the temporal parameter functions to the factory
            // constructor; the catch no longer frees them once the constructor is entered.
            final Function timezoneNameFunc0 = timezoneNameFunc;
            final Function offsetFunc0 = offsetFunc;
            final Function sampleFromFunc0 = sampleFromFunc;
            final Function sampleToFunc0 = sampleToFunc;
            timezoneNameFunc = null;
            offsetFunc = null;
            sampleFromFunc = null;
            sampleToFunc = null;
            return new SampleByFillValueRecordCursorFactory(
                    asm,
                    configuration,
                    factory,
                    timestampSampler,
                    listColumnFilterA,
                    sampleByFill,
                    keyTypes,
                    valueTypes,
                    projectionMetadata,
                    groupByFunctions0,
                    outerProjectionFunctions0,
                    recordFunctionPositions,
                    timestampIndex,
                    timestampType,
                    timezoneNameFunc0,
                    timezoneNameFuncPos,
                    offsetFunc0,
                    offsetFuncPos,
                    sampleFromFunc0,
                    sampleFromFuncPos,
                    sampleToFunc0,
                    sampleToFuncPos
            );
        } catch (Throwable e) {
            // Free the assembled group-by/projection functions when generation fails after
            // assembly but before a factory adopted them (the transfer blocks null the owner
            // variables on adoption). The helper frees each function exactly once despite the
            // aliasing between the lists; groupByFunctions holds aliases of outer entries and
            // must not be freed separately. Cleanup is best-effort: every owner sees a close
            // attempt and close() failures attach to the primary exception as suppressed.
            GroupByUtils.freeAssembledProjectionFunctions(outerProjectionFunctions, innerProjectionFunctions, e);
            Misc.free(sampleFromFunc, e);
            Misc.free(sampleToFunc, e);
            Misc.free(timezoneNameFunc, e);
            Misc.free(offsetFunc, e);
            Misc.free(factory, e);
            throw e;
        }
    }

    private RecordCursorFactory generateSampleByLinearStream(
            IQueryModel model,
            SqlExecutionContext executionContext,
            RecordCursorFactory base,
            int timestampIndex,
            ObjList<Function> interpolationFunctions,
            ArrayColumnTypes interpolationValueTypes,
            ArrayColumnTypes interpolationKeyTypes
    ) throws SqlException {
        ObjList<Function> recordFunctions = new ObjList<>();
        ObjList<Function> innerFunctions = new ObjList<>();
        ObjList<ObjList<GroupByFunction>> perWorkerFunctions = null;
        ObjList<ObjList<Function>> perWorkerKeys = null;
        ObjList<Function> perWorkerFilters = null;
        Function filter = null;
        CompiledFilter compiledFilter = null;
        MemoryCARW bindVarMemory = null;
        ObjList<Function> bindVarFunctions = null;
        try {
            final RecordMetadata baseMetadata = base.getMetadata();
            final ObjList<QueryColumn> columns = new ObjList<>();
            for (int i = 0, n = interpolationFunctions.size(); i < n; i++) {
                if (interpolationFunctions.getQuick(i) != null) {
                    columns.add(model.getColumns().getQuick(i));
                }
            }
            final ExpressionNode bucket = expressionNodePool.next().of(FUNCTION, "timestamp_floor", 0, model.getSampleBy().position);
            bucket.paramCount = 2;
            bucket.lhs = expressionNodePool.next().of(CONSTANT, "'" + model.getSampleBy().token + "'", 0, bucket.position);
            bucket.rhs = expressionNodePool.next().of(LITERAL, baseMetadata.getColumnName(timestampIndex), 0, bucket.position);
            String bucketAlias = "__sample_by_bucket";
            while (model.getAliasToColumnMap().contains(bucketAlias)) {
                bucketAlias += '_';
            }
            columns.add(queryColumnPool.next().of(bucketAlias, bucket));

            final ObjList<GroupByFunction> functions = new ObjList<>();
            final IntList flags = new IntList();
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            final ArrayColumnTypes values = new ArrayColumnTypes().add(BYTE);
            final ArrayColumnTypes keys = new ArrayColumnTypes();
            final ListColumnFilter columnFilter = new ListColumnFilter();
            GroupByUtils.assembleGroupByFunctions(
                    functionParser, sqlNodeStack, model, executionContext, baseMetadata, timestampIndex, true, true,
                    functions, new IntList(), recordFunctions, innerFunctions, new IntList(), flags, metadata,
                    values, keys, columnFilter, null, false, columns, null
            );
            final ObjList<Function> keyFunctions = extractVirtualFunctionsFromProjection(innerFunctions, flags);
            final int streamKeyIndex = keys.getColumnCount() - 1;
            if (GroupByUtils.getStreamGroupByKeyIndex(base, keys, columnFilter, keyFunctions, functions) != streamKeyIndex
                    || values.getColumnCount() != interpolationValueTypes.getColumnCount()
                    || keys.getColumnCount() != interpolationKeyTypes.getColumnCount() + 1) {
                final ObjList<Function> unusedRecordFunctions = recordFunctions;
                final ObjList<Function> unusedInnerFunctions = innerFunctions;
                recordFunctions = null;
                innerFunctions = null;
                GroupByUtils.freeAssembledProjectionFunctions(unusedRecordFunctions, unusedInnerFunctions);
                return base;
            }
            metadata.setTimestampIndex(columns.size() - 1);
            final Function streamKey = GroupByUtils.getGroupByKeyFunction(base, keys, columnFilter, keyFunctions, streamKeyIndex);
            for (int i = 0, columnIndex = 0, n = interpolationFunctions.size(); i < n; i++) {
                if (interpolationFunctions.getQuick(i) != null) {
                    if (interpolationFunctions.getQuick(i) instanceof MapSymbolColumn symbol) {
                        interpolationFunctions.setQuick(i, new MapSymbolColumn(symbol, columnIndex));
                        symbol.close();
                    }
                    columnIndex++;
                }
            }

            final boolean isParallel = executionContext.isParallelGroupByEnabled()
                    && SqlUtil.isParallelismSupported(keyFunctions)
                    && GroupByUtils.isParallelismSupported(functions)
                    && (base.supportsPageFrameCursor() || LegacyRecordCursorFactory.supportsFilterStealing(base));
            if (isParallel) {
                IntHashSet filterColumns = null;
                ExpressionNode filterExpr = null;
                if (!base.supportsPageFrameCursor()) {
                    final RecordCursorFactory filtered = base;
                    compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filtered);
                    bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filtered);
                    bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filtered);
                    filter = filtered.getFilter();
                    filterExpr = LegacyRecordCursorFactory.getStealFilterExpr(filtered);
                    base = filtered.getBaseFactory();
                    LegacyRecordCursorFactory.halfClose(filtered);
                    filterColumns = new IntHashSet();
                    collectColumnIndexes(sqlNodeStack, base.getMetadata(), filterExpr, filterColumns);
                }
                final WorkerFunctionLists workers = compilePerWorkerInnerProjectionFunctions(
                        executionContext, columns, innerFunctions, executionContext.getSharedQueryWorkerCount(), baseMetadata, flags
                );
                if (workers != null) {
                    perWorkerFunctions = workers.getGroupByFunctions();
                    perWorkerKeys = workers.getKeyFunctions();
                }
                perWorkerFilters = compileWorkerFiltersConditionally(executionContext, filter,
                        executionContext.getSharedQueryWorkerCount(), filterExpr, base.getMetadata());

                final AsyncFilterResources filterResources = LegacyRuntimeArguments.filterResources(
                        compiledFilter,
                        bindVarMemory,
                        bindVarFunctions,
                        filter,
                        filterColumns,
                        perWorkerFilters
                );
                final RecordCursorFactory base0 = base;
                final ObjList<Function> recordFunctions0 = recordFunctions;
                final ObjList<ObjList<GroupByFunction>> perWorkerFunctions0 = perWorkerFunctions;
                final ObjList<ObjList<Function>> perWorkerKeys0 = perWorkerKeys;
                base = null;
                recordFunctions = null;
                innerFunctions = null;
                perWorkerFunctions = null;
                perWorkerKeys = null;
                perWorkerFilters = null;
                filter = null;
                compiledFilter = null;
                bindVarMemory = null;
                bindVarFunctions = null;
                return new AsyncStreamGroupByRecordCursorFactory(
                        executionContext.getCairoEngine(), asm, configuration, executionContext.getMessageBus(),
                        base0, metadata, columnFilter, keys, values, streamKeyIndex, streamKey,
                        functions, perWorkerFunctions0, keyFunctions, perWorkerKeys0, recordFunctions0,
                        filterResources,
                        reduceTaskFactory, executionContext.getSharedQueryWorkerCount(), false
                );
            }
            final RecordCursorFactory base0 = base;
            final ObjList<Function> recordFunctions0 = recordFunctions;
            base = null;
            recordFunctions = null;
            innerFunctions = null;
            return new StreamGroupByRecordCursorFactory(asm, configuration, base0, metadata, keys, values,
                    columnFilter, streamKeyIndex, streamKey, functions, keyFunctions, recordFunctions0);
        } catch (Throwable th) {
            GroupByUtils.freeAssembledProjectionFunctions(recordFunctions, innerFunctions, th);
            if (perWorkerFunctions != null) {
                for (int i = 0, n = perWorkerFunctions.size(); i < n; i++) {
                    PerWorkerFunctionList.close(perWorkerFunctions.getQuick(i), th);
                }
            }
            if (perWorkerKeys != null) {
                for (int i = 0, n = perWorkerKeys.size(); i < n; i++) {
                    PerWorkerFunctionList.close(perWorkerKeys.getQuick(i), th);
                }
            }
            Misc.freeObjList(perWorkerFilters, th);
            Misc.freeObjList(bindVarFunctions, th);
            Misc.free(bindVarMemory, th);
            Misc.free(compiledFilter, th);
            Misc.free(filter, th);
            Misc.free(base, th);
            throw th;
        }
    }

    private RecordCursorFactory generateSelect(
            IQueryModel model,
            SqlExecutionContext executionContext,
            boolean shouldProcessJoins
    ) throws SqlException {
        return switch (model.getSelectModelType()) {
            case IQueryModel.SELECT_MODEL_CHOOSE -> generateSelectChoose(model, executionContext);
            case IQueryModel.SELECT_MODEL_GROUP_BY -> generateSelectGroupBy(model, executionContext);
            case IQueryModel.SELECT_MODEL_VIRTUAL -> generateSelectVirtual(model, executionContext);
            case IQueryModel.SELECT_MODEL_WINDOW -> generateSelectWindow(model, executionContext);
            case IQueryModel.SELECT_MODEL_WINDOW_JOIN -> generateSelectWindowJoin(model, executionContext);
            case IQueryModel.SELECT_MODEL_DISTINCT -> generateSelectDistinct(model, executionContext);
            case IQueryModel.SELECT_MODEL_CURSOR -> generateSelectCursor(model, executionContext);
            case IQueryModel.SELECT_MODEL_SHOW -> generateShowQuery(model, executionContext);
            default -> shouldProcessJoins && model.getJoinModels().size() > 1
                    ? generateJoins(model, executionContext)
                    : generateNoSelect(model, executionContext);
        };
    }

    /**
     * Returns true when every projected token names a column of {@code metadata}. Column order is
     * deliberately not considered, so this preserves the historical timestamp-first reordering of
     * `(...) TIMESTAMP(ts)` sub-queries; it only rejects projections whose names the nested
     * metadata cannot supply.
     */
    private static boolean projectsNestedColumnNames(ObjList<QueryColumn> columns, int selectColumnCount, RecordMetadata metadata) {
        for (int i = 0; i < selectColumnCount; i++) {
            final CharSequence token = columns.getQuick(i).getAst().token;
            if (Chars.equals(metadata.getColumnName(i), token)) {
                continue;
            }
            boolean found = false;
            for (int j = 0, n = metadata.getColumnCount(); j < n; j++) {
                if (j != i && Chars.equals(metadata.getColumnName(j), token)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                return false;
            }
        }
        return true;
    }

    private RecordCursorFactory generateSelectChoose(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        boolean overrideTimestampRequired = model.hasExplicitTimestamp() && executionContext.isTimestampRequired();
        final RecordCursorFactory factory;
        try {
            // if model uses explicit timestamp (e.g. select * from X timestamp(ts))
            // then we shouldn't expect the inner models to produce one
            if (overrideTimestampRequired) {
                executionContext.pushTimestampRequiredFlag(false);
            }
            if (!model.hasGroupingSets() && model instanceof QueryModel qm && qm.getSharedRefCount() > 0) {
                IQueryModel nested = qm.getNestedModel();
                if (nested instanceof QueryModel nestedQm) {
                    nestedQm.setSharedRefByParentCount(qm.getSharedRefCount());
                }
            }
            factory = generateSubQuery(model, executionContext);
        } finally {
            if (overrideTimestampRequired) {
                executionContext.popTimestampRequiredFlag();
            }
        }

        final RecordMetadata metadata = factory.getMetadata();
        final ObjList<QueryColumn> columns = model.getColumns();
        final int selectColumnCount = columns.size();
        final ExpressionNode timestamp = model.getTimestamp();

        // If this is update query and column types don't match exactly
        // to the column type of table to be updated we have to fall back to
        // select-virtual
        if (model.isUpdate()) {
            boolean columnTypeMismatch = false;
            ObjList<CharSequence> updateColumnNames = model.getUpdateTableColumnNames();
            IntList updateColumnTypes = model.getUpdateTableColumnTypes();

            for (int i = 0, n = columns.size(); i < n; i++) {
                QueryColumn queryColumn = columns.getQuick(i);
                CharSequence columnName = queryColumn.getAlias();
                int index = SqlUtil.getColumnIndexQuiet(metadata, queryColumn.getAst().token);
                assert index > -1 : "wtf? " + queryColumn.getAst().token;

                int updateColumnIndex = updateColumnNames.indexOf(columnName);
                int updateColumnType = updateColumnTypes.get(updateColumnIndex);

                if (updateColumnType != metadata.getColumnType(index)) {
                    columnTypeMismatch = true;
                    break;
                }
            }

            if (columnTypeMismatch) {
                return generateSelectVirtualWithSubQuery(model, executionContext, factory, false);
            }
        }

        boolean entity;
        // the model is considered entity when it doesn't add any value to its nested model
        boolean hasRename = false;
        for (int i = 0; i < selectColumnCount; i++) {
            QueryColumn qc = columns.getQuick(i);
            if (qc.getAlias() != null && !Chars.equals(qc.getAlias(), qc.getAst().token)) {
                // user projection renames a column (e.g. `timestamp AS ts`); the wrapper
                // carries real semantics and must not be elided.
                hasRename = true;
                break;
            }
        }
        if (hasRename) {
            entity = false;
        } else if (timestamp == null && metadata.getColumnCount() == selectColumnCount) {
            entity = true;
            for (int i = 0; i < selectColumnCount; i++) {
                QueryColumn qc = columns.getQuick(i);
                if (
                        !Chars.equals(metadata.getColumnName(i), qc.getAst().token) ||
                                (qc.getAlias() != null && !Chars.equals(qc.getAlias(), qc.getAst().token))
                ) {
                    entity = false;
                    break;
                }
            }
        } else {
            final int tsIndex = metadata.getTimestampIndex();
            entity = timestamp != null && tsIndex != -1
                    && Chars.equalsIgnoreCase(timestamp.token, metadata.getColumnName(tsIndex))
                    // Matching the designated timestamp alone does not make the wrapper
                    // redundant: the nested metadata is handed straight back to the caller, so
                    // it must also carry the projection's column count and names. A
                    // JoinRecordMetadata names columns `<alias>.<column>`, which would
                    // otherwise reach the wire and change the result's shape.
                    && metadata.getColumnCount() == selectColumnCount
                    && projectsNestedColumnNames(columns, selectColumnCount, metadata);
        }

        if (entity) {
            model.setSkipped(true);
            return factory;
        }

        // The wrapper takes ownership of the factory only once it is built, so free the factory
        // if anything on the way there throws.
        try {
            // We require timestamp with asc order.
            final int timestampIndex = getTimestampIndex(model, factory);
            if (executionContext.isTimestampRequired()) {
                if (timestampIndex == -1) {
                    throw SqlException.$(model.getModelPosition(), "TIMESTAMP column is required but not provided");
                }
                if (factory.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_FORWARD) {
                    throw SqlException.$(model.getModelPosition(), "ASC order over TIMESTAMP column is required but not provided");
                }
            }

            CharSequence timestampName = null;
            int timestampNameDot = -1;
            if (timestampIndex != -1) {
                timestampName = factory.getMetadata().getColumnName(timestampIndex);
                timestampNameDot = Chars.indexOfLastUnquoted(timestampName, '.');
            }
            final CharSequence firstOrderByColumn = model.getOrderBy().size() > 0 && model.getOrderBy().getQuick(0).type == LITERAL
                    ? model.getOrderBy().getQuick(0).token
                    : null;

            final IntList columnCrossIndex = new IntList(selectColumnCount);
            final GenericRecordMetadata queryMetadata = new GenericRecordMetadata();
            boolean timestampSet = false;
            for (int i = 0; i < selectColumnCount; i++) {
                final QueryColumn queryColumn = columns.getQuick(i);
                int index = SqlUtil.getColumnIndexQuiet(metadata, queryColumn.getAst().token);
                assert index > -1 : "wtf? " + queryColumn.getAst().token;
                columnCrossIndex.add(index);

                if (queryColumn.getAlias() == null) {
                    queryMetadata.add(metadata.getColumnMetadata(index));
                } else {
                    TableColumnMetadata aliasedColumn = new TableColumnMetadata(
                            SqlUtil.toColumnName(queryColumn.getAlias()),
                            metadata.getColumnType(index),
                            metadata.getColumnIndexType(index),
                            metadata.getIndexValueBlockCapacity(index),
                            metadata.isSymbolTableStatic(index),
                            metadata.getMetadata(index)
                    );
                    aliasedColumn.setParquetEncodingConfig(
                            metadata.getColumnMetadata(index).getParquetEncodingConfig()
                    );
                    queryMetadata.add(aliasedColumn);
                }

                if (index == timestampIndex) {
                    // Always prefer the column matching the first ORDER BY column as the designated
                    // timestamp in case of multiple timestamp aliases, e.g. `select ts, ts as ts1, ...`.
                    // That's to choose the optimal plan in generateOrderBy().
                    // Otherwise, prefer columns with aliases matching the base column name, e.g.
                    // prefer `t1.ts as ts` over `t1.ts as ts2`.
                    if (Chars.equalsIgnoreCaseNc(queryColumn.getAlias(), firstOrderByColumn)
                            || Chars.equalsIgnoreCase(queryColumn.getAlias(), timestampName, timestampNameDot + 1, timestampName.length())
                            || !timestampSet) {
                        queryMetadata.setTimestampIndex(i);
                        timestampSet = true;
                    }
                }
            }

            if (!timestampSet && executionContext.isTimestampRequired()) {
                TableColumnMetadata colMetadata = metadata.getColumnMetadata(timestampIndex);
                TableColumnMetadata implicitTs = new TableColumnMetadata(
                        "", // implicitly added timestamp - should never be referenced by a user, we only need the timestamp index position
                        colMetadata.getColumnType(),
                        colMetadata.getIndexType(),
                        colMetadata.getIndexValueBlockCapacity(),
                        colMetadata.isSymbolTableStatic(),
                        metadata
                );
                implicitTs.setParquetEncodingConfig(colMetadata.getParquetEncodingConfig());
                queryMetadata.add(implicitTs);
                queryMetadata.setTimestampIndex(queryMetadata.getColumnCount() - 1);
                columnCrossIndex.add(timestampIndex);
            }

            return new LegacySelectedRecordCursorFactory(queryMetadata, columnCrossIndex, factory);
        } catch (Throwable e) {
            Misc.free(factory);
            throw e;
        }
    }

    private RecordCursorFactory generateSelectCursor(
            @Transient IQueryModel model,
            @Transient SqlExecutionContext executionContext
    ) throws SqlException {
        // sql parser ensures this type of model always has only one column
        return new RecordAsAFieldRecordCursorFactory(
                generate(model.getNestedModel(), executionContext),
                model.getColumns().getQuick(0).getAlias()
        );
    }

    private RecordCursorFactory generateSelectDistinct(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        RecordCursorFactory factory = generateSubQuery(model, executionContext);
        Function limitLoFunc = null;
        Function limitHiFunc = null;
        try {
            if (factory.recordCursorSupportsRandomAccess() && factory.getMetadata().getTimestampIndex() != -1) {
                final RecordCursorFactory distinctBase = factory;
                factory = null;
                return new DistinctTimeSeriesRecordCursorFactory(
                        configuration,
                        distinctBase,
                        entityColumnFilter,
                        asm
                );
            }

            // See generateLimit: the hi parse can reject an expression the lo parse already
            // materialised, and a LIMIT expression can own native memory. The constructor assigns
            // both fields before anything that can throw and frees them through close() on its own
            // failure, so ownership transfers at the call - null them out first.
            if (model.getOrderBy().size() == 0 && (model.getLimitLo() != null || model.getLimitHi() != null)) {
                limitLoFunc = getLoFunction(model, executionContext);
                limitHiFunc = getHiFunction(model, executionContext);
            }
            final LimitBounds limitBounds = LegacyRuntimeArguments.limitBounds(limitLoFunc, limitHiFunc, model.getLimitPosition());
            final RecordCursorFactory distinctBase = factory;
            limitLoFunc = null;
            limitHiFunc = null;
            factory = null;

            return new DistinctRecordCursorFactory(
                    configuration,
                    distinctBase,
                    entityColumnFilter,
                    asm,
                    limitBounds
            );
        } catch (Throwable e) {
            Misc.free(limitLoFunc, e);
            Misc.free(limitHiFunc, e);
            Misc.free(factory, e);
            throw e;
        }
    }

    private RecordCursorFactory generateSelectGroupBy(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        RecordCursorFactory fused = generateHashJoinGroupBy(model, executionContext);
        if (fused != null) {
            return fused;
        }
        // Catch-visible owners of the assembled group-by/projection functions and the per-worker
        // clones compiled for the parallel path. The transfer blocks before the adopting factory
        // constructors null them out; until then the catch frees them. groupByFunctions and the
        // extracted key functions are intentionally not freed in the catch - their entries are
        // aliased in the projection lists.
        ObjList<GroupByFunction> groupByFunctions;
        ObjList<Function> innerProjectionFunctions = null;
        ObjList<Function> outerProjectionFunctions = null;
        ObjList<ObjList<Function>> sharedOuterProjectionFunctions = null;
        ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions = null;
        ObjList<ObjList<Function>> perWorkerKeyFunctions = null;
        ObjList<Function> perWorkerFilters = null;
        final ExpressionNode sampleByNode = model.getSampleBy();
        if (sampleByNode != null) {
            return generateSampleBy(model, executionContext, sampleByNode, model.getSampleByUnit());
        }

        RecordCursorFactory factory = null;
        try {
            ObjList<QueryColumn> columns;
            ExpressionNode columnExpr;

            // generate special case plan for "select count() from somewhere"
            columns = model.getColumns();
            if (!model.hasGroupingSets() && columns.size() == 1) {
                CharSequence columnName = columns.getQuick(0).getName();
                columnExpr = columns.getQuick(0).getAst();
                if (columnExpr.type == FUNCTION && columnExpr.paramCount == 0 && isCountKeyword(columnExpr.token)) {
                    // check if count() was not aliased, if it was, we need to generate new baseMetadata, bummer
                    final RecordMetadata metadata = isCountKeyword(columnName)
                            ? CountRecordCursorFactory.DEFAULT_COUNT_METADATA :
                            new GenericRecordMetadata().add(new TableColumnMetadata(SqlUtil.toColumnName(columnName), LONG));
                    return new CountRecordCursorFactory(metadata, generateSubQuery(model, executionContext));
                }
            }

            // DISTINCT→GROUP BY rewrite: the GROUP BY model has a single LITERAL column (the key).
            // If that column is a SYMBOL with posting index, enumerate keys via index instead of full scan.
            // Also works when the WHERE clause contains only interval (timestamp) filters — the interval
            // is pushed into IntervalPartitionFrameCursorFactory which bounds the row range per partition.
            if (!model.hasGroupingSets() && columns.size() == 1 && columns.getQuick(0).getAst().type == LITERAL
                    && !SqlHints.hasNoIndexHint(model)
                    && !SqlHints.hasNoCoveringHint(model)
                    && executionContext.isCoveringIndexEnabled()) {
                CharSequence colName = columns.getQuick(0).getAst().token;
                // colName (the AST token) keys the base-table lookup below; the output
                // column must carry the projection name (alias when present, e.g. `sym AS k`).
                CharSequence outColName = columns.getQuick(0).getName();
                IQueryModel tableModel = model.getNestedModel();
                if (tableModel != null && tableModel.getTableName() != null
                        && tableModel.getLatestBy().size() == 0) {
                    TableToken tableToken = executionContext.getTableTokenIfExists(tableModel.getTableName());
                    if (tableToken != null) {
                        checkTableOfModel(tableModel, tableToken);
                        try (TableReader reader = executionContext.getReader(tableToken, tableModel.getMetadataVersion())) {
                            TableRecordMetadata tableMeta = reader.getMetadata();
                            int colIdx = SqlUtil.getColumnIndexQuiet(tableMeta, colName);
                            if (colIdx >= 0 && ColumnType.tagOf(tableMeta.getColumnType(colIdx)) == ColumnType.SYMBOL
                                    && IndexType.isPosting(tableMeta.getColumnIndexType(colIdx))) {

                                // Check if the WHERE clause is absent or contains only interval filters.
                                // If there's a remaining filter (non-interval, non-key predicate), we can't
                                // use the posting index for DISTINCT because it doesn't do row-level filtering.
                                IntrinsicModel distinctIntrinsic = null;
                                ExpressionNode whereClause = tableModel.getWhereClause();
                                if (whereClause != null) {
                                    // Deep-clone the WHERE clause before extract() because
                                    // extract() destructively modifies the expression tree
                                    // (collapses extracted interval/key nodes). If we reject
                                    // the optimization, we must restore the original tree.
                                    ExpressionNode savedWhereClause = ExpressionNode.deepClone(
                                            expressionNodePool, whereClause);
                                    distinctIntrinsic = getWhereClauseParser().extract(
                                            tableModel,
                                            whereClause,
                                            tableMeta,
                                            null,
                                            tableMeta.getTimestampIndex(),
                                            functionParser,
                                            tableMeta,
                                            executionContext,
                                            false,
                                            reader,
                                            false,
                                            expressionNodePool
                                    );
                                    if (distinctIntrinsic.intrinsicValue == IntrinsicModel.FALSE || distinctIntrinsic.filter != null ||
                                            distinctIntrinsic.keyColumn != null || distinctIntrinsic.keyExcludedValueFuncs.size() > 0) {
                                        tableModel.setWhereClause(savedWhereClause);
                                        // extract() may have compiled a dynamic timestamp bound into
                                        // the model's runtime interval builder. Dropping the model
                                        // does not release it -- IntrinsicModel.clear() calls the
                                        // builder's clear(), which drops references without closing
                                        // them -- so free it here, as the two LATEST ON bail-outs do.
                                        distinctIntrinsic.clearIntervalFilters();
                                        distinctIntrinsic = null;
                                    }
                                }

                                if (whereClause == null || distinctIntrinsic != null) {
                                    TableColumnMetadata srcCol = tableMeta.getColumnMetadata(colIdx);
                                    GenericRecordMetadata distinctMeta = new GenericRecordMetadata();
                                    final TableColumnMetadata distinctColumn = new TableColumnMetadata(
                                            SqlUtil.toColumnName(outColName),
                                            tableMeta.getColumnType(colIdx),
                                            tableMeta.getColumnIndexType(colIdx),
                                            tableMeta.getIndexValueBlockCapacity(colIdx),
                                            tableMeta.isSymbolTableStatic(colIdx),
                                            null,
                                            tableMeta.getWriterIndex(colIdx),
                                            false,
                                            0,
                                            srcCol.isSymbolCacheFlag(),
                                            srcCol.getSymbolCapacity()
                                    );
                                    // The DISTINCT key passes its column through, so it keeps the column's
                                    // PARQUET(...) setting.
                                    distinctColumn.setParquetEncodingConfig(srcCol.getParquetEncodingConfig());
                                    distinctMeta.add(distinctColumn);
                                    IntList colIndexes = new IntList();
                                    colIndexes.add(colIdx);
                                    ExpressionNode viewExpr = tableModel.getViewNameExpr();
                                    GenericRecordMetadata dfcMeta = GenericRecordMetadata.copyOfNew(tableMeta);

                                    PartitionFrameCursorFactory dfcFactory;
                                    if (distinctIntrinsic != null && distinctIntrinsic.hasIntervalFilters()) {
                                        int tsIdx = tableMeta.getTimestampIndex();
                                        if (tsIdx >= 0 && !colIndexes.contains(tsIdx)) {
                                            colIndexes.add(tsIdx);
                                        }
                                        RuntimeIntrinsicIntervalModel intervalModel = distinctIntrinsic.buildIntervalModel();
                                        dfcFactory = new IntervalPartitionFrameCursorFactory(
                                                tableToken,
                                                tableModel.getMetadataVersion(),
                                                intervalModel,
                                                LegacyRuntimeArguments.tableDescriptor(dfcMeta),
                                                ORDER_ASC,
                                                viewRead(viewExpr),
                                                tableModel.isUpdate()
                                        );
                                    } else {
                                        dfcFactory = new FullPartitionFrameCursorFactory(
                                                tableToken,
                                                tableModel.getMetadataVersion(),
                                                LegacyRuntimeArguments.tableDescriptor(dfcMeta),
                                                ORDER_ASC,
                                                viewRead(viewExpr),
                                                tableModel.isUpdate()
                                        );
                                    }
                                    if (whereClause != null) {
                                        tableModel.setWhereClause(null);
                                    }
                                    return new PostingIndexDistinctRecordCursorFactory(distinctMeta, dfcFactory, colIdx, 0, colIndexes);
                                }
                            }
                        }
                    }
                }
            }

            tempKeyIndexesInBase.clear();
            tempKeyIndex.clear();
            arrayColumnTypes.clear();
            tempKeyKinds.clear();

            boolean pageFramingSupported = false;

            IQueryModel.backupWhereClause(expressionNodePool, model);

            final IQueryModel nested = model.getNestedModel();
            assert nested != null;

            // check for special case time function aggregations
            // check if underlying model has reference to hour(column) function
            // condition - direct aggregation against table, e.g.
            // 1. there is "hour(timestamp)" function somewhere
            // 2. all other columns are functions that can be potentially resolved into known vector aggregate functions
            // we also need to collect the index of the "hour(timestamp)" call so that we do not try to make it
            // vector aggregate function and fail (or fallback to default impl)

            int hourIndex = -1; // assume "hour(timestamp) does not exist
            int timestampType = 0;
            for (int i = 0, n = columns.size(); i < n; i++) {
                QueryColumn qc = columns.getQuick(i);
                if (qc.getAst() == null || qc.getAst().type != FUNCTION) {
                    // tough luck, no special case
                    // reset hourIndex in case we found it before
                    hourIndex = -1;
                    break;

                }
                columnExpr = qc.getAst();

                if (isHourKeyword(columnExpr.token) && columnExpr.paramCount == 1 && columnExpr.rhs.type == LITERAL) {
                    // check the column type via aliasToColumnMap
                    QueryColumn tableColumn = nested.getAliasToColumnMap().get(columnExpr.rhs.token);
                    timestampType = tableColumn.getColumnType();
                    if (isTimestamp(timestampType)) {
                        hourIndex = i;
                    }
                }
            }

            if (hourIndex != -1) {
                factory = generateSubQuery(model, executionContext);
                pageFramingSupported = factory.supportsPageFrameCursor();
                if (pageFramingSupported) {
                    columnExpr = columns.getQuick(hourIndex).getAst();
                    // find position of the hour() argument in the factory meta
                    tempKeyIndexesInBase.add(SqlUtil.getColumnIndex(factory.getMetadata(), columnExpr.rhs.token));
                    tempKeyIndex.add(hourIndex);
                    // storage dimension for Rosti is INT when we use hour(). This function produces INT.
                    tempKeyKinds.add(getTimestampDriver(timestampType).getGKKHourInt());
                    arrayColumnTypes.add(INT);
                } else {
                    factory = Misc.free(factory);
                }
            }

            if (factory == null) {
                // we generated subquery for "hour" intrinsic, but that did not work out
                if (hourIndex != -1) {
                    IQueryModel.restoreWhereClause(expressionNodePool, model);
                }
                factory = generateSubQuery(model, executionContext);
                pageFramingSupported = factory.supportsPageFrameCursor();
            }

            RecordMetadata baseMetadata = factory.getMetadata();

            boolean enableParallelGroupBy = executionContext.isParallelGroupByEnabled();
            // The vectorized (Rosti) group-by runs SIMD over raw page addresses with no
            // type-cast guard and no row-wise fallback, so it cannot read a column decoded
            // in its pre-conversion source type. Let the guarded Async group-by handle those.
            boolean canVectorize = !factory.hasParquetConvertedColumns(executionContext);
            // Inspect model for possibility of vector aggregate intrinsics.
            if (!model.hasGroupingSets() && canVectorize && enableParallelGroupBy && pageFramingSupported && assembleKeysAndFunctionReferences(columns, baseMetadata, hourIndex)) {
                // Create baseMetadata from everything we've gathered.
                GenericRecordMetadata meta = new GenericRecordMetadata();

                // Start with keys.
                for (int i = 0, n = tempKeyIndex.size(); i < n; i++) {
                    final int indexInThis = tempKeyIndex.getQuick(i);
                    final int indexInBase = tempKeyIndexesInBase.getQuick(i);
                    final int type = arrayColumnTypes.getColumnType(i);

                    final TableColumnMetadata keyMetadata;
                    if (isSymbol(type)) {
                        keyMetadata = new TableColumnMetadata(
                                SqlUtil.toColumnName(columns.getQuick(indexInThis).getName()),
                                type,
                                IndexType.NONE,
                                0,
                                baseMetadata.isSymbolTableStatic(indexInBase),
                                null
                        );
                    } else {
                        keyMetadata = new TableColumnMetadata(
                                SqlUtil.toColumnName(columns.getQuick(indexInThis).getName()),
                                type,
                                null
                        );
                    }
                    // A column key passes its column through, so it keeps the column's PARQUET(...) setting. The
                    // hour() key computes an INT from a timestamp, so it keeps the default.
                    if (indexInThis != hourIndex) {
                        keyMetadata.setParquetEncodingConfig(baseMetadata.getColumnMetadata(indexInBase).getParquetEncodingConfig());
                    }
                    meta.add(indexInThis, keyMetadata);
                }

                final boolean isKeyed = tempKeyIndexesInBase.size() == 1;
                try {
                    // Add the aggregate functions.
                    for (int i = 0, n = tempVecConstructors.size(); i < n; i++) {
                        VectorAggregateFunctionConstructor constructor = tempVecConstructors.getQuick(i);
                        int indexInBase = tempVecConstructorArgIndexes.getQuick(i);
                        int indexInThis = tempAggIndex.getQuick(i);
                        VectorAggregateFunction vaf = constructor.create(
                                tempKeyKinds.size() == 0 ? 0 : tempKeyKinds.getQuick(0),
                                indexInBase,
                                baseMetadata.getTimestampIndex(),
                                executionContext.getSharedQueryWorkerCount()
                        );
                        tempVaf.add(vaf);
                        meta.add(
                                indexInThis,
                                new TableColumnMetadata(
                                        SqlUtil.toColumnName(columns.getQuick(indexInThis).getName()),
                                        vaf.getType(),
                                        null
                                )
                        );
                    }

                    if (isKeyed) {
                        for (int i = 0, n = tempVaf.size(); i < n; i++) {
                            tempVaf.getQuick(i).pushValueTypes(arrayColumnTypes);
                        }

                        if (tempVaf.size() == 0) { // similar to DistinctKeyRecordCursorFactory, handles e.g. select id from tab group by id
                            int keyKind = hourIndex != -1 ? getTimestampDriver(timestampType).getGKKHourInt() : SqlCodeGenerator.GKK_VANILLA_INT;
                            CountVectorAggregateFunction countFunction = new CountVectorAggregateFunction(keyKind);
                            tempVaf.add(countFunction);
                            countFunction.pushValueTypes(arrayColumnTypes);

                            tempSymbolSkewIndexes.clear();
                            tempSymbolSkewIndexes.add(0);
                        }

                        GroupByUtils.validateGroupByColumns(sqlNodeStack, model, 1);
                    }
                } catch (Throwable e) {
                    Misc.freeObjList(tempVaf);
                    throw e;
                }

                if (isKeyed) {
                    final int keyIndexInBase = tempKeyIndexesInBase.getQuick(0);
                    final int keyIndex = tempKeyIndex.getQuick(0);
                    final int workerCount = executionContext.getSharedQueryWorkerCount();
                    // Per-worker copy sub-query plans never execute; see workerCopyDepth.
                    final int rostiCapacity = workerCopyDepth > 0 ? GroupByRecordCursorFactory.ROSTI_MINIMIZED_SIZE : configuration.getGroupByMapCapacity();
                    final RecordCursorFactory vectBase = factory;
                    factory = null;
                    return generateFill(
                            model,
                            new GroupByRecordCursorFactory(
                                    executionContext.getCairoEngine(),
                                    configuration,
                                    vectBase,
                                    meta,
                                    arrayColumnTypes,
                                    rostiCapacity,
                                    workerCount,
                                    tempVaf,
                                    keyIndexInBase,
                                    keyIndex,
                                    tempSymbolSkewIndexes
                            ),
                            executionContext
                    );
                }

                // Free the vector aggregate functions since we didn't use them.
                Misc.freeObjList(tempVaf);
            }

            if (hourIndex != -1) {
                // uh-oh, we had special case keys, but could not find implementation for the functions
                // release factory we created unnecessarily
                factory = Misc.free(factory);
                // create factory on top level model
                IQueryModel.restoreWhereClause(expressionNodePool, model);
                factory = generateSubQuery(model, executionContext);
                // and reset baseMetadata
                baseMetadata = factory.getMetadata();
            }

            final int timestampIndex = getTimestampIndex(model, factory);

            keyTypes.clear();
            valueTypes.clear();
            listColumnFilterA.clear();

            // SAMPLE BY FILL with grouping sets fills each grouping set apart, so its fill key
            // needs a hidden column that tells the sets apart; it is dropped after the fill.
            final ObjList<QueryColumn> groupByColumns = model.hasGroupingSets() && hasNonNoneFill(model)
                    ? addGroupingSetFillKey(model)
                    : model.getColumns();
            final boolean hasGroupingSetFillKey = groupByColumns != model.getColumns();
            final int columnCount = groupByColumns.size();
            groupByFunctions = new ObjList<>(columnCount);
            innerProjectionFunctions = new ObjList<>(columnCount);
            outerProjectionFunctions = new ObjList<>(columnCount);
            final GenericRecordMetadata outerProjectionMetadata = new GenericRecordMetadata();
            final IntList projectionFunctionFlags = new IntList(columnCount);

            if (!model.hasGroupingSets() && model instanceof QueryModel qm && qm.getSharedRefCount() > 0) {
                final int dependentsCount = qm.getSharedRefCount();
                sharedOuterProjectionFunctions = new ObjList<>(dependentsCount);
                for (int d = 0; d < dependentsCount; d++) {
                    sharedOuterProjectionFunctions.add(new ObjList<>());
                }
            }

            // After rewriteSampleBy clears sampleBy, SqlOptimiser.rewriteSelectClause0
            // re-exposes the fill list here via setSampleByFill so each aggregate's
            // getSampleByFlags() can be validated against the fill mode.
            final ObjList<ExpressionNode> rewrittenSampleByFill = model.getSampleByFill();

            GroupByUtils.assembleGroupByFunctions(
                    functionParser,
                    sqlNodeStack,
                    model,
                    executionContext,
                    baseMetadata,
                    timestampIndex,
                    isBaseTimestampAscending(factory, timestampIndex),
                    true,
                    groupByFunctions,
                    groupByFunctionPositions,
                    outerProjectionFunctions,
                    innerProjectionFunctions,
                    recordFunctionPositions,
                    projectionFunctionFlags,
                    outerProjectionMetadata,
                    valueTypes,
                    keyTypes,
                    listColumnFilterA,
                    rewrittenSampleByFill,
                    validateSampleByFillType,
                    groupByColumns,
                    sharedOuterProjectionFunctions
            );

            if (!model.hasGroupingSets()) {
                guardAgainstGroupingFunctionWithoutGroupingSets(groupByFunctions);
            }

            // Check if we have a non-keyed query with all early exit aggregate functions (e.g. count_distinct(symbol))
            // and no filter. In such a case, use single-threaded factories instead of the multithreaded ones.
            if (
                    enableParallelGroupBy
                            && keyTypes.getColumnCount() == 0
                            && GroupByUtils.isEarlyExitSupported(groupByFunctions)
                            && factory.getFilter() == null
            ) {
                enableParallelGroupBy = false;
            }

            ObjList<Function> keyFunctions = extractVirtualFunctionsFromProjection(innerProjectionFunctions, projectionFunctionFlags);
            final IntList groupingSetKeyColumnIndices = model.hasGroupingSets()
                    ? GroupByUtils.buildGroupingSetKeyColumnIndices(model, baseMetadata, innerProjectionFunctions, projectionFunctionFlags)
                    : null;
            if (
                    model.hasGroupingSets()
                            && enableParallelGroupBy
                            && keyTypes.getColumnCount() > 0
                            && executionContext.getSharedQueryWorkerCount() > 0
                            && model.getGroupingSets().size() <= ASYNC_GROUPING_SETS_MAP_BUDGET
                            / (executionContext.getSharedQueryWorkerCount() + 1)
                            && (factory.supportsPageFrameCursor() || LegacyRecordCursorFactory.supportsFilterStealing(factory))
                            && SqlUtil.isParallelismSupported(keyFunctions)
                            && GroupByUtils.isParallelismSupported(groupByFunctions)
            ) {
                final WorkerFunctionLists workerFunctions = compilePerWorkerInnerProjectionFunctions(
                        executionContext,
                        groupByColumns,
                        innerProjectionFunctions,
                        executionContext.getSharedQueryWorkerCount(),
                        baseMetadata,
                        projectionFunctionFlags
                );
                if (workerFunctions != null) {
                    perWorkerGroupByFunctions = workerFunctions.getGroupByFunctions();
                    perWorkerKeyFunctions = workerFunctions.getKeyFunctions();
                }

                // Take over the filter of a filtered scan, as the plain parallel GROUP BY does,
                // so that the workers filter and aggregate each page frame in one pass.
                CompiledFilter compiledFilter = null;
                MemoryCARW bindVarMemory = null;
                ObjList<Function> bindVarFunctions = null;
                Function filter = null;
                if (!factory.supportsPageFrameCursor()) {
                    IQueryModel.restoreWhereClause(expressionNodePool, model);
                    final RecordCursorFactory filterFactory = factory;
                    final RecordCursorFactory filterBase = filterFactory.getBaseFactory();
                    assert filterBase.supportsPageFrameCursor();
                    // The catch below frees the worker filter copies, and until halfClose() returns
                    // it frees the filter factory as a whole, with every handle it holds.
                    perWorkerFilters = compileWorkerFiltersConditionally(
                            executionContext,
                            filterFactory.getFilter(),
                            executionContext.getSharedQueryWorkerCount(),
                            LegacyRecordCursorFactory.getStealFilterExpr(filterFactory),
                            filterBase.getMetadata()
                    );
                    compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                    bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                    bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                    filter = filterFactory.getFilter();
                    LegacyRecordCursorFactory.halfClose(filterFactory);
                    factory = filterBase;
                }
                IntList fillKeyColumnPositions = new IntList();
                int tsIdx = outerProjectionMetadata.getTimestampIndex();
                for (int i = 0, n = projectionFunctionFlags.size(); i < n; i++) {
                    if (projectionFunctionFlags.getQuick(i) == GroupByUtils.PROJECTION_FUNCTION_FLAG_COLUMN && i != tsIdx) {
                        fillKeyColumnPositions.add(i);
                    } else if (projectionFunctionFlags.getQuick(i) == GroupByUtils.PROJECTION_FUNCTION_FLAG_GROUP_BY
                            && outerProjectionFunctions.getQuick(i) instanceof GroupingFunction) {
                        fillKeyColumnPositions.add(i);
                    }
                }

                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions0 = perWorkerGroupByFunctions;
                final ObjList<Function> keyFunctions0 = keyFunctions;
                final ObjList<ObjList<Function>> perWorkerKeyFunctions0 = perWorkerKeyFunctions;
                final ObjList<Function> recordFunctions0 = outerProjectionFunctions;
                final ObjList<Function> perWorkerFilters0 = perWorkerFilters;
                final RecordCursorFactory groupByBase = factory;
                innerProjectionFunctions = null;
                outerProjectionFunctions = null;
                perWorkerGroupByFunctions = null;
                perWorkerKeyFunctions = null;
                perWorkerFilters = null;
                factory = null;

                return generateGroupingSetsFill(
                        model,
                        new AsyncGroupingSetsRecordCursorFactory(
                                executionContext.getCairoEngine(),
                                asm,
                                configuration,
                                executionContext.getMessageBus(),
                                groupByBase,
                                outerProjectionMetadata,
                                listColumnFilterA,
                                keyTypes,
                                valueTypes,
                                groupByFunctions0,
                                perWorkerGroupByFunctions0,
                                keyFunctions0,
                                perWorkerKeyFunctions0,
                                recordFunctions0,
                                compiledFilter,
                                bindVarMemory,
                                bindVarFunctions,
                                filter,
                                perWorkerFilters0,
                                model.getGroupingSets(),
                                groupingSetKeyColumnIndices,
                                executionContext.getSharedQueryWorkerCount()
                        ),
                        executionContext,
                        fillKeyColumnPositions,
                        hasGroupingSetFillKey
                );
            }
            int streamKeyIndex = executionContext.isStreamGroupByEnabled()
                    && sharedOuterProjectionFunctions == null
                    && isStreamGroupByFillSupported(model, keyTypes.getColumnCount(), outerProjectionMetadata)
                    ? GroupByUtils.getStreamGroupByKeyIndex(factory, keyTypes, listColumnFilterA, keyFunctions, groupByFunctions)
                    : -1;
            if (streamKeyIndex >= 0) {
                final int bucketIndex = GroupByUtils.getStreamGroupByTimestampIndex(outerProjectionMetadata,
                        outerProjectionFunctions, valueTypes.getColumnCount() + streamKeyIndex);
                if (isLongTopKOrderBy(model, outerProjectionMetadata, bucketIndex, executionContext)) {
                    streamKeyIndex = -1;
                }
            }
            final Function streamKey = streamKeyIndex >= 0
                    ? GroupByUtils.getGroupByKeyFunction(factory, keyTypes, listColumnFilterA, keyFunctions, streamKeyIndex)
                    : null;
            if (
                    enableParallelGroupBy
                            && !model.hasGroupingSets()
                            && SqlUtil.isParallelismSupported(keyFunctions)
                            && GroupByUtils.isParallelismSupported(groupByFunctions)
            ) {
                boolean supportsParallelism = factory.supportsPageFrameCursor();
                CompiledFilter compiledFilter = null;
                MemoryCARW bindVarMemory = null;
                ObjList<Function> bindVarFunctions = null;
                Function filter = null;
                ExpressionNode filterExpr = null;
                IntHashSet filterUsedColumnIndexes = null;
                // Try to steal the filter from the nested factory, if possible.
                // We aim for simple cases such as select key, avg(value) from t where value > 0
                if (!supportsParallelism && LegacyRecordCursorFactory.supportsFilterStealing(factory)) {
                    RecordCursorFactory filterFactory = factory;
                    factory = factory.getBaseFactory();
                    assert factory.supportsPageFrameCursor();
                    compiledFilter = LegacyRecordCursorFactory.getCompiledFilter(filterFactory);
                    bindVarMemory = LegacyRecordCursorFactory.getBindVarMemory(filterFactory);
                    bindVarFunctions = LegacyRecordCursorFactory.getBindVarFunctions(filterFactory);
                    filter = filterFactory.getFilter();
                    supportsParallelism = true;
                    filterExpr = LegacyRecordCursorFactory.getStealFilterExpr(filterFactory);
                    filterUsedColumnIndexes = new IntHashSet();
                    collectColumnIndexes(sqlNodeStack, factory.getMetadata(), filterExpr, filterUsedColumnIndexes);
                    LegacyRecordCursorFactory.halfClose(filterFactory);
                }

                if (supportsParallelism) {
                    IQueryModel.restoreWhereClause(expressionNodePool, model);

                    // back up required lists as generateSubQuery or compileWorkerFilterConditionally may overwrite them
                    ArrayColumnTypes keyTypesCopy = new ArrayColumnTypes().addAll(keyTypes);
                    ArrayColumnTypes valueTypesCopy = new ArrayColumnTypes().addAll(valueTypes);
                    ListColumnFilter listColumnFilterCopy = listColumnFilterA.copy();

                    if (keyTypesCopy.getColumnCount() == 0) {
                        assert keyFunctions.size() == 0;
                        assert outerProjectionFunctions.size() == groupByFunctions.size();

                        // These calls may throw, so ownership transfer must happen after them
                        perWorkerGroupByFunctions = compileWorkerGroupByFunctionsConditionally(
                                executionContext,
                                model.getColumns(),
                                innerProjectionFunctions,
                                executionContext.getSharedQueryWorkerCount(),
                                factory.getMetadata(),
                                projectionFunctionFlags
                        );
                        perWorkerFilters = compileWorkerFiltersConditionally(
                                executionContext,
                                filter,
                                executionContext.getSharedQueryWorkerCount(),
                                filterExpr,
                                factory.getMetadata()
                        );

                        // Transfer ownership to the factory constructor.
                        final AsyncFilterResources filterResources = LegacyRuntimeArguments.filterResources(
                                compiledFilter,
                                bindVarMemory,
                                bindVarFunctions,
                                filter,
                                filterUsedColumnIndexes,
                                perWorkerFilters
                        );
                        final int valueCount = valueTypesCopy.getColumnCount();
                        final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                        final ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions0 = perWorkerGroupByFunctions;
                        final ObjList<ObjList<Function>> sharedOuterProjectionFunctions0 = sharedOuterProjectionFunctions;
                        final RecordCursorFactory groupByBase = factory;
                        innerProjectionFunctions = null;
                        outerProjectionFunctions = null;
                        perWorkerGroupByFunctions = null;
                        perWorkerFilters = null;
                        sharedOuterProjectionFunctions = null;
                        factory = null;

                        return new AsyncGroupByNotKeyedRecordCursorFactory(
                                executionContext.getCairoEngine(),
                                asm,
                                configuration,
                                executionContext.getMessageBus(),
                                groupByBase,
                                outerProjectionMetadata,
                                groupByFunctions0,
                                perWorkerGroupByFunctions0,
                                valueCount,
                                filterResources,
                                executionContext.getSharedQueryWorkerCount(),
                                sharedOuterProjectionFunctions0
                        );
                    }

                    // These calls may throw, so ownership transfer must happen after them.
                    // perWorkerGroupByFunctions and perWorkerKeyFunctions are catch-visible
                    // owners: if a later step (worker-filter cloning) throws, the catch frees
                    // the compiled projection clones through them.
                    final WorkerFunctionLists workerFunctions = compilePerWorkerInnerProjectionFunctions(
                            executionContext,
                            model.getColumns(),
                            innerProjectionFunctions,
                            executionContext.getSharedQueryWorkerCount(),
                            baseMetadata,
                            projectionFunctionFlags
                    );
                    if (workerFunctions != null) {
                        perWorkerGroupByFunctions = workerFunctions.getGroupByFunctions();
                        perWorkerKeyFunctions = workerFunctions.getKeyFunctions();
                    }
                    perWorkerFilters = compileWorkerFiltersConditionally(
                            executionContext,
                            filter,
                            executionContext.getSharedQueryWorkerCount(),
                            filterExpr,
                            factory.getMetadata()
                    );

                    final boolean isStreamDescending = streamKey != null
                            && setStreamGroupByTimestampIndex(model, outerProjectionMetadata, outerProjectionFunctions,
                            valueTypesCopy.getColumnCount() + streamKeyIndex, true);
                    final AsyncFilterResources filterResources = LegacyRuntimeArguments.filterResources(
                            compiledFilter,
                            bindVarMemory,
                            bindVarFunctions,
                            filter,
                            filterUsedColumnIndexes,
                            perWorkerFilters
                    );

                    // Transfer ownership to the factory constructor. The factory adopts the
                    // per-worker projection clones through the disjoint group-by/key views.
                    final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                    final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                    final ObjList<ObjList<GroupByFunction>> perWorkerGroupByFunctions0 = perWorkerGroupByFunctions;
                    final ObjList<ObjList<Function>> perWorkerKeyFunctions0 = perWorkerKeyFunctions;
                    final ObjList<ObjList<Function>> sharedOuterProjectionFunctions0 = sharedOuterProjectionFunctions;
                    final RecordCursorFactory groupByBase = factory;
                    innerProjectionFunctions = null;
                    outerProjectionFunctions = null;
                    perWorkerFilters = null;
                    perWorkerGroupByFunctions = null;
                    perWorkerKeyFunctions = null;
                    sharedOuterProjectionFunctions = null;
                    factory = null;

                    if (streamKey != null) {
                        return generateFill(
                                model,
                                new AsyncStreamGroupByRecordCursorFactory(
                                        executionContext.getCairoEngine(), asm, configuration, executionContext.getMessageBus(),
                                        groupByBase, outerProjectionMetadata, listColumnFilterCopy, keyTypesCopy, valueTypesCopy, streamKeyIndex, streamKey,
                                        groupByFunctions0, perWorkerGroupByFunctions0, keyFunctions, perWorkerKeyFunctions0,
                                        outerProjectionFunctions0,
                                        filterResources,
                                        reduceTaskFactory, executionContext.getSharedQueryWorkerCount(), isStreamDescending
                                ),
                                executionContext
                        );
                    }

                    return generateFill(
                            model,
                            new AsyncGroupByRecordCursorFactory(
                                    executionContext.getCairoEngine(),
                                    asm,
                                    configuration,
                                    executionContext.getMessageBus(),
                                    groupByBase,
                                    outerProjectionMetadata,
                                    listColumnFilterCopy,
                                    keyTypesCopy,
                                    valueTypesCopy,
                                    groupByFunctions0,
                                    perWorkerGroupByFunctions0,
                                    keyFunctions,
                                    perWorkerKeyFunctions0,
                                    outerProjectionFunctions0,
                                    filterResources,
                                    executionContext.getSharedQueryWorkerCount(),
                                    sharedOuterProjectionFunctions0
                            ),
                            executionContext
                    );
                }
            }

            if (keyTypes.getColumnCount() == 0 && !model.hasGroupingSets()) {
                assert outerProjectionFunctions.size() == groupByFunctions.size();

                // Transfer ownership to the factory constructor.
                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<ObjList<Function>> sharedOuterProjectionFunctions0 = sharedOuterProjectionFunctions;
                final RecordCursorFactory groupByBase = factory;
                innerProjectionFunctions = null;
                outerProjectionFunctions = null;
                sharedOuterProjectionFunctions = null;
                factory = null;

                return new GroupByNotKeyedRecordCursorFactory(
                        asm,
                        configuration,
                        groupByBase,
                        outerProjectionMetadata,
                        groupByFunctions0,
                        valueTypes.getColumnCount(),
                        sharedOuterProjectionFunctions0
                );
            }

            if (model.hasGroupingSets()) {
                // Build output column positions that should be preserved in fill
                // rows. This includes GROUP BY key columns (SYMBOL) and
                // GROUPING() columns (which are metadata, not aggregates).
                // SampleByFillRecordCursorFactory stores these values in its key map
                // and emits them unchanged for generated gap rows.
                IntList fillKeyColumnPositions = new IntList();
                int tsIdx = outerProjectionMetadata.getTimestampIndex();
                for (int i = 0, n = projectionFunctionFlags.size(); i < n; i++) {
                    if (projectionFunctionFlags.getQuick(i) == GroupByUtils.PROJECTION_FUNCTION_FLAG_COLUMN
                            && i != tsIdx) {
                        fillKeyColumnPositions.add(i);
                    } else if (projectionFunctionFlags.getQuick(i) == GroupByUtils.PROJECTION_FUNCTION_FLAG_GROUP_BY
                            && outerProjectionFunctions.getQuick(i) instanceof GroupingFunction) {
                        fillKeyColumnPositions.add(i);
                    }
                }

                // Transfer ownership to the grouping-sets factory. It owns the base,
                // aggregate, key, and projection functions even when construction fails.
                final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
                final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
                final RecordCursorFactory groupByBase = factory;
                innerProjectionFunctions = null;
                outerProjectionFunctions = null;
                factory = null;

                return generateGroupingSetsFill(
                        model,
                        new GroupingSetsRecordCursorFactory(
                                asm,
                                configuration,
                                groupByBase,
                                listColumnFilterA,
                                keyTypes,
                                valueTypes,
                                outerProjectionMetadata,
                                groupByFunctions0,
                                keyFunctions,
                                outerProjectionFunctions0,
                                model.getGroupingSets(),
                                groupingSetKeyColumnIndices
                        ),
                        executionContext,
                        fillKeyColumnPositions,
                        hasGroupingSetFillKey
                );
            }

            if (streamKey != null) {
                setStreamGroupByTimestampIndex(model, outerProjectionMetadata, outerProjectionFunctions, valueTypes.getColumnCount() + streamKeyIndex, false);
            }

            // Transfer ownership to the factory constructor.
            final ObjList<GroupByFunction> groupByFunctions0 = groupByFunctions;
            final ObjList<Function> outerProjectionFunctions0 = outerProjectionFunctions;
            final ObjList<ObjList<Function>> sharedOuterProjectionFunctions0 = sharedOuterProjectionFunctions;
            final RecordCursorFactory groupByBase = factory;
            innerProjectionFunctions = null;
            outerProjectionFunctions = null;
            sharedOuterProjectionFunctions = null;
            factory = null;

            if (streamKey != null) {
                return generateFill(
                        model,
                        new StreamGroupByRecordCursorFactory(asm, configuration, groupByBase, outerProjectionMetadata,
                                keyTypes, valueTypes, listColumnFilterA, streamKeyIndex,
                                streamKey, groupByFunctions0, keyFunctions, outerProjectionFunctions0),
                        executionContext
                );
            }

            return generateFill(
                    model,
                    new io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory(
                            asm,
                            configuration,
                            groupByBase,
                            listColumnFilterA,
                            keyTypes,
                            valueTypes,
                            outerProjectionMetadata,
                            groupByFunctions0,
                            keyFunctions,
                            outerProjectionFunctions0,
                            sharedOuterProjectionFunctions0
                    ),
                    executionContext
            );
        } catch (Throwable e) {
            // Free the assembled group-by/projection functions when generation fails after
            // assembly but before a factory adopted them (the transfer blocks null the owner
            // variables on adoption). The helper frees each function exactly once despite the
            // aliasing between the lists; groupByFunctions and the extracted key functions hold
            // aliases of projection entries and must not be freed separately. Cleanup is
            // best-effort: every owner sees a close attempt and close() failures attach to the
            // primary exception as suppressed.
            GroupByUtils.freeAssembledProjectionFunctions(outerProjectionFunctions, innerProjectionFunctions, e);
            if (sharedOuterProjectionFunctions != null) {
                for (int i = 0, n = sharedOuterProjectionFunctions.size(); i < n; i++) {
                    Misc.freeObjList(sharedOuterProjectionFunctions.getQuick(i), e);
                }
            }
            // The per-worker group-by/key views are disjoint owners of the worker clones (each
            // clone reaches exactly one view), so closing both frees every clone exactly once.
            if (perWorkerGroupByFunctions != null) {
                for (int i = 0, n = perWorkerGroupByFunctions.size(); i < n; i++) {
                    PerWorkerFunctionList.close(perWorkerGroupByFunctions.getQuick(i), e);
                }
            }
            if (perWorkerKeyFunctions != null) {
                for (int i = 0, n = perWorkerKeyFunctions.size(); i < n; i++) {
                    PerWorkerFunctionList.close(perWorkerKeyFunctions.getQuick(i), e);
                }
            }
            Misc.freeObjList(perWorkerFilters, e);
            Misc.free(factory, e);
            throw e;
        }
    }

    private RecordCursorFactory generateSelectVirtual(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory factory = generateSubQuery(model, executionContext);
        return generateSelectVirtualWithSubQuery(model, executionContext, factory, false);
    }

    // With isTimestampSpellingResolved set, a literal that resolves to the designated timestamp
    // column of the base keeps that column as the designated timestamp in any spelling, such as
    // another letter case or another table alias. Without it, only the exact column name keeps it.
    // generateHorizonJoinProjection() sets it. Every other caller matches the exact name, which
    // INSERT INTO ... SELECT without a column list and CREATE TABLE AS SELECT depend on.
    @NotNull
    private VirtualRecordCursorFactory generateSelectVirtualWithSubQuery(
            IQueryModel model,
            SqlExecutionContext executionContext,
            RecordCursorFactory factory,
            boolean isTimestampSpellingResolved
    ) throws SqlException {
        final ObjList<QueryColumn> columns = model.getColumns();
        final int columnCount = columns.size();
        // Timestamp offset detection stores an index into bottom-up columns. Top-down pruning
        // can remove or shift that column in the final projection, making the index stale.
        // The alias is stable across pruning: resolve it in the final columns, or restore it
        // as a hidden timestamp column below when it is no longer visible.
        int modelTimestampIndex = model.getTimestampColumnIndex();
        CharSequence timestampOffsetAlias = model.getTimestampOffsetAlias();
        if (timestampOffsetAlias != null) {
            modelTimestampIndex = -1;
            for (int i = 0; i < columnCount; i++) {
                if (Chars.equalsIgnoreCase(timestampOffsetAlias, columns.getQuick(i).getAlias())) {
                    modelTimestampIndex = i;
                    break;
                }
            }
        }
        final RecordMetadata baseMetadata = factory.getMetadata();
        // SqlOptimiser.detectTimestampOffsetsRecursive() matches the dateadd() argument by name against
        // the first model further down the tree that carries a timestamp. A GROUP BY, DISTINCT, UNION,
        // ORDER BY, join or rename in between can reorder the rows or rebind the name, and
        // optimiseOrderBy(), which runs later, can drop an ORDER BY that kept the rows in order. Keep
        // the timestamp only when the argument is the designated timestamp of the base factory, which
        // reflects the actual row order. The optimiser also tags dateadd() for any constant unit, and a
        // month or year shift does not follow the order of its argument, so the unit must add a fixed
        // duration as well.
        if (timestampOffsetAlias != null || modelTimestampIndex > -1) {
            final QueryColumn timestampOffsetColumn = timestampOffsetAlias != null
                    ? model.getAliasToColumnMap().get(timestampOffsetAlias)
                    : columns.getQuiet(modelTimestampIndex);
            if (timestampOffsetColumn == null || !isDateaddOverBaseTimestamp(timestampOffsetColumn.getAst(), baseMetadata)) {
                modelTimestampIndex = -1;
                timestampOffsetAlias = null;
            }
        }
        // +1 accounts for an internal timestamp column, which can be added conditionally later.
        final int virtualColumnReservedSlots = columnCount + 1;
        final ObjList<Function> functions = new ObjList<>(virtualColumnReservedSlots);
        // Lookup metadata will resolve column references, prioritising references to the projection
        // over the references to the base table.
        final PriorityMetadata priorityMetadata = new PriorityMetadata(virtualColumnReservedSlots, baseMetadata);
        final GenericRecordMetadata virtualMetadata = new GenericRecordMetadata();
        try {
            // attempt to preserve timestamp on new data set
            CharSequence timestampColumn;
            final int timestampIndex = baseMetadata.getTimestampIndex();
            if (timestampIndex > -1) {
                timestampColumn = baseMetadata.getColumnName(timestampIndex);
            } else {
                timestampColumn = null;
            }

            for (int i = 0; i < columnCount; i++) {
                final QueryColumn column = columns.getQuick(i);
                final ExpressionNode node = column.getAst();
                if (modelTimestampIndex == i) {
                    // Model explicitly indicates this column should be the timestamp
                    virtualMetadata.setTimestampIndex(i);
                } else if (
                        timestampOffsetAlias == null
                                && modelTimestampIndex < 0
                                && node.type == LITERAL
                                && (Chars.equalsNc(node.token, timestampColumn)
                                || (isTimestampSpellingResolved
                                && virtualMetadata.getTimestampIndex() == -1
                                && isBaseTimestampLiteral(node, priorityMetadata, timestampIndex)))
                ) {
                    // Only use literal match when there is no derived timestamp selected by alias.
                    // When the caller asks for it, a literal that spells the base timestamp column
                    // differently, such as in another letter case or with another table alias, reads
                    // the same column and matches too. The exact spelling still wins when the
                    // projection selects the column more than once.
                    virtualMetadata.setTimestampIndex(i);
                }

                Function function = functionParser.parseFunction(
                        column.getAst(),
                        priorityMetadata,
                        executionContext
                );

                int targetColumnType = -1;
                if (model.isUpdate()) {
                    // Check the type of the column to be updated
                    int columnIndex = model.getUpdateTableColumnNames().indexOf(column.getAlias());
                    targetColumnType = model.getUpdateTableColumnTypes().get(columnIndex);
                }

                // define "undefined" functions as string unless it's update.
                if (model.isUpdate()) {
                    if (isUndefined(function.getType())) {
                        function.assignType(targetColumnType, executionContext.getBindVariableService());
                    }
                } else if (function.isUndefined()) {
                    function.assignType(STRING, executionContext.getBindVariableService());
                }

                int columnType = function.getType();
                if (columnType == CURSOR) {
                    Misc.free(function);
                    throw SqlException.$(node.position, "cursor function cannot be used as a column [column=").put(column.getAlias()).put(']');
                }
                if (modelTimestampIndex == i && !isTimestamp(columnType)) {
                    Misc.free(function);
                    throw SqlException.$(node.position, "TIMESTAMP column is required but not provided");
                }
                if (targetColumnType != -1 && targetColumnType != columnType) {
                    // This is an update and the target column does not match with column the update is trying to perform
                    if (isBuiltInWideningCast(function.getType(), targetColumnType)) {
                        // All functions will be able to getLong() if they support getInt(), no need to generate cast here
                        columnType = targetColumnType;
                    } else {
                        Function castFunction = functionParser.createImplicitCast(column.getAst().position, function, targetColumnType);
                        if (castFunction != null) {
                            function = castFunction;
                            columnType = targetColumnType;
                        }
                        // else - update code will throw incompatibility exception. It will have better chance close resources then
                    }
                }

                functions.add(function);
                TableColumnMetadata m = null;
                if (columnType == SYMBOL) {
                    if (function instanceof SymbolFunction) {
                        m = new TableColumnMetadata(
                                SqlUtil.toColumnName(column.getAlias()),
                                function.getType(),
                                IndexType.NONE,
                                0,
                                ((SymbolFunction) function).isSymbolTableStatic(),
                                function.getMetadata()
                        );
                    } else if (function instanceof NullConstant) {
                        m = new TableColumnMetadata(
                                SqlUtil.toColumnName(column.getAlias()),
                                SYMBOL,
                                IndexType.NONE,
                                0,
                                false,
                                function.getMetadata()
                        );
                        // Replace with symbol null constant
                        functions.setQuick(functions.size() - 1, SymbolConstant.NULL);
                    }
                } else if (columnType == TIMESTAMP && (function.getType() == STRING || function.getType() == VARCHAR)) {
                    m = new TableColumnMetadata(
                            SqlUtil.toColumnName(column.getAlias()),
                            function.getType(),
                            IndexType.NONE,
                            0,
                            false,
                            function.getMetadata()
                    );
                } else {
                    m = new TableColumnMetadata(
                            SqlUtil.toColumnName(column.getAlias()),
                            columnType,
                            function.getMetadata()
                    );
                }
                assert m != null;
                final ColumnFunction cf = ColumnFunction.unwrap(function);
                if (cf != null) {
                    final int baseColIdx = cf.getColumnIndex();
                    if (baseColIdx >= 0) {
                        m.setParquetEncodingConfig(
                                priorityMetadata.getColumnMetadata(baseColIdx).getParquetEncodingConfig()
                        );
                    }
                }
                virtualMetadata.add(m);
                priorityMetadata.add(m);
            }

            // Restore a pruned timestamp-offset projection needed by a downstream operator.
            if (
                    executionContext.isTimestampRequired()
                            && timestampOffsetAlias != null
                            && virtualMetadata.getTimestampIndex() == -1
            ) {
                final ObjList<QueryColumn> bottomUpColumns = model.getBottomUpColumns();
                boolean isTimestampRestored = false;
                for (int i = 0, n = bottomUpColumns.size(); i < n; i++) {
                    final QueryColumn qc = bottomUpColumns.getQuick(i);
                    if (Chars.equalsIgnoreCase(timestampOffsetAlias, qc.getAlias())) {
                        final Function timestampFunction = functionParser.parseFunction(
                                qc.getAst(),
                                priorityMetadata,
                                executionContext
                        );
                        final int timestampType = timestampFunction.getType();
                        if (!isTimestamp(timestampType)) {
                            Misc.free(timestampFunction);
                            throw SqlException.$(qc.getAst().position, "TIMESTAMP column is required but not provided");
                        }
                        functions.add(timestampFunction);
                        virtualMetadata.setTimestampIndex(virtualMetadata.getColumnCount());
                        final TableColumnMetadata m = new TableColumnMetadata(
                                SqlUtil.toColumnName(qc.getAlias()),
                                timestampType,
                                timestampFunction.getMetadata()
                        );
                        virtualMetadata.add(m);
                        priorityMetadata.add(m);
                        isTimestampRestored = true;
                        break;
                    }
                }
                if (!isTimestampRestored) {
                    throw SqlException.$(model.getModelPosition(), "TIMESTAMP column is required but not provided");
                }
            }

            // if timestamp was required and present in the base model but
            // not selected, we will need to add it
            if (
                    executionContext.isTimestampRequired()
                            && timestampOffsetAlias == null
                            && timestampColumn != null
                            && virtualMetadata.getTimestampIndex() == -1
            ) {
                final Function timestampFunction = FunctionParser.createColumn(
                        0,
                        timestampColumn,
                        priorityMetadata
                );
                functions.add(timestampFunction);

                // here the base timestamp column name can name-clash with one of the
                // functions, so we have to use bottomUpColumns to lookup alias we should
                // be using. Bottom up column should have our timestamp because optimiser puts it there.
                // The exact spelling of the column wins. Otherwise, when the caller asks for it, the
                // first literal that resolves to the column, spelled in another letter case or with
                // another table alias, names it.
                QueryColumn timestampSource = null;
                for (int i = 0, n = model.getBottomUpColumns().size(); i < n; i++) {
                    QueryColumn qc = model.getBottomUpColumns().getQuick(i);
                    if (qc.getAst().type == LITERAL && Chars.equals(timestampColumn, qc.getAst().token)) {
                        timestampSource = qc;
                        break;
                    }
                    if (isTimestampSpellingResolved
                            && timestampSource == null
                            && isBaseTimestampLiteral(qc.getAst(), priorityMetadata, timestampIndex)) {
                        timestampSource = qc;
                    }
                }
                if (timestampSource != null) {
                    virtualMetadata.setTimestampIndex(virtualMetadata.getColumnCount());
                    TableColumnMetadata m;
                    m = new TableColumnMetadata(
                            SqlUtil.toColumnName(timestampSource.getAlias()),
                            timestampFunction.getType(),
                            timestampFunction.getMetadata()
                    );
                    virtualMetadata.add(m);
                    priorityMetadata.add(m);
                }
            }

            if (ALLOW_FUNCTION_MEMOIZATION) {
                for (int i = 0, n = columns.size(); i < n; i++) {
                    Function function = functions.getQuick(i);
                    if (function != null && !function.isConstant()
                            && (model.getRefCount(columns.getQuick(i).getAlias()) > 1 || function.shouldMemoize())) {
                        switch (ColumnType.tagOf(function.getType())) {
                            case ColumnType.LONG:
                                functions.set(i, new LongFunctionMemoizer(function));
                                break;
                            case ColumnType.INT:
                                functions.set(i, new IntFunctionMemoizer(function));
                                break;
                            case ColumnType.TIMESTAMP:
                                functions.set(i, new TimestampFunctionMemoizer(function));
                                break;
                            case ColumnType.DOUBLE:
                                functions.set(i, new DoubleFunctionMemoizer(function));
                                break;
                            case ColumnType.SHORT:
                                functions.set(i, new ShortFunctionMemoizer(function));
                                break;
                            case ColumnType.BOOLEAN:
                                functions.set(i, new BooleanFunctionMemoizer(function));
                                break;
                            case ColumnType.BYTE:
                                functions.set(i, new ByteFunctionMemoizer(function));
                                break;
                            case ColumnType.CHAR:
                                functions.set(i, new CharFunctionMemoizer(function));
                                break;
                            case ColumnType.DATE:
                                functions.set(i, new DateFunctionMemoizer(function));
                                break;
                            case ColumnType.FLOAT:
                                functions.set(i, new FloatFunctionMemoizer(function));
                                break;
                            case ColumnType.IPv4:
                                functions.set(i, new IPv4FunctionMemoizer(function));
                                break;
                            case ColumnType.UUID:
                                functions.set(i, new UuidFunctionMemoizer(function));
                                break;
                            case ColumnType.LONG256:
                                functions.set(i, new Long256FunctionMemoizer(function));
                                break;
                            case ColumnType.DECIMAL8:
                            case ColumnType.DECIMAL16:
                            case ColumnType.DECIMAL32:
                            case ColumnType.DECIMAL64:
                            case ColumnType.DECIMAL128:
                            case ColumnType.DECIMAL256:
                                functions.set(i, new DecimalFunctionMemoizer(function));
                                break;
                            case ColumnType.ARRAY:
                                functions.set(i, new ArrayFunctionMemoizer(function));
                                break;
                            case ColumnType.STRING:
                                functions.set(i, new StrFunctionMemoizer(function));
                                break;
                            case ColumnType.VARCHAR:
                            case ColumnType.VARCHAR_SLICE:
                                functions.set(i, new VarcharFunctionMemoizer(function));
                                break;
                            case ColumnType.SYMBOL:
                                functions.set(i, new SymbolFunctionMemoizer(function));
                                break;
                            // other types do not have memoization yet
                        }
                    }
                }
            }

            return new LegacyVirtualRecordCursorFactory(
                    virtualMetadata,
                    priorityMetadata,
                    functions,
                    factory,
                    virtualColumnReservedSlots
            );
        } catch (Throwable e) {
            // Constant-folding a cast (e.g. `(-1234567L)::DECIMAL(4,2)`) can throw
            // ImplicitCastException at compile time. That escapes a narrower catch
            // and leaks the inner factory together with its PageFrameSequence.
            Misc.freeObjList(functions);
            Misc.free(factory);
            throw e;
        }
    }

    private RecordCursorFactory generateSelectWindow(
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        // An argument sub-query re-enters this generator. Keep every layout and function group
        // that survives argument compilation in this invocation, not in the generator's scratch.
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final ArrayColumnTypes chainTypes = new ArrayColumnTypes();
        final ObjObjHashMap<IntList, ObjList<WindowFunction>> groupedWindow = new ObjObjHashMap<>();
        RecordCursorFactory base = generateSubQuery(model, executionContext);
        final RecordMetadata baseMetadata = base.getMetadata();
        final ObjList<QueryColumn> columns = model.getColumns();
        final int columnCount = columns.size();

        GenericRecordMetadata chainMetadata = new GenericRecordMetadata();
        GenericRecordMetadata factoryMetadata = new GenericRecordMetadata();

        ObjList<Function> functions = new ObjList<>();
        final ObjList<String> checkpointFactorySignatures = executionContext.isLiveViewCompile() ? new ObjList<>() : null;
        // One entry per SELECT-list index: the normalized window that index's function was
        // compiled under, or null for a non-window column and for a window shape the Map
        // group compiler does not admit. Null as a whole for a live-view compile - see the
        // capture site.
        final ObjList<WindowMapSpec> windowMapSpecs = executionContext.isLiveViewCompile() ? null : new ObjList<>();
        ObjList<WindowFunction> naturalOrderFunctions = null;
        ObjList<Function> partitionByFunctions = null;
        LiveViewCheckpointKeyProjector checkpointKeyProjector = null;
        LiveViewCheckpointRowsPlan checkpointRowsPlan = null;
        // The bound window Map groups own a map each, so they are built into a local the
        // outer catch can free: the factory takes ownership only once its constructor has
        // returned.
        ObjList<WindowMapState> windowMapStates = null;
        // The same for the cached factories' groups, which are the same runtime arranged by
        // the traversal that drives it.
        CachedWindowMapGroups cachedWindowMapGroups = null;
        try {
            // Generate the input once and validate against its actual completed metadata. Neither
            // validation nor either executable parser pass may mutate the stored bound recipe.
            ObjList<ExpressionNode> subsampleCalls = null;
            for (int i = 0; i < columnCount; i++) {
                if (!(columns.getQuick(i) instanceof WindowExpression window) || window.getPendingSubsample() == null) {
                    continue;
                }
                final ExpressionNode raw = window.getPendingSubsample();
                final ExpressionNode bound = window.getAst();
                if (window.isSubsampleProjectionPending() || !window.isSubsampleKeepFlag() || bound.paramCount != 2) {
                    throw SqlException.$(raw.position, "internal error: unbound SUBSAMPLE projection");
                }
                final int valueIndex = SqlUtil.getColumnIndexQuiet(baseMetadata, bound.rhs.token);
                if (valueIndex < 0) {
                    throw SqlException.$(raw.position, "internal error: missing bound SUBSAMPLE value");
                }
                SubsampleValidator.validateNumericType(baseMetadata.getColumnType(valueIndex), raw.args.getQuick(0).position);
                // V belongs solely to validation, which can reassociate before success or failure.
                final ExpressionNode validationTarget = deepClone(expressionNodePool, raw.args.getQuick(1));
                SubsampleValidator.validatePositionTargetOrThrow(validationTarget, false, functionParser, executionContext);
                // G must pass the raw syntax check before FunctionParser can fold it.
                final ExpressionNode gap = raw.paramCount == 3 ? deepClone(expressionNodePool, raw.args.getQuick(2)) : null;
                if (gap != null) {
                    SubsampleValidator.validateLttbGapOrThrow(gap);
                }
                // E has fresh references and a fresh original target, never V's parsed tree.
                final ExpressionNode call = expressionNodePool.next().of(FUNCTION, bound.token, bound.precedence, bound.position);
                call.windowExpression = window;
                call.paramCount = gap != null ? 4 : 3;
                if (gap != null) {
                    call.args.add(gap);
                }
                call.args.add(deepClone(expressionNodePool, raw.args.getQuick(1)));
                call.args.add(deepClone(expressionNodePool, bound.rhs));
                call.args.add(deepClone(expressionNodePool, bound.lhs));
                if (subsampleCalls == null) {
                    subsampleCalls = new ObjList<>(columnCount);
                    subsampleCalls.setPos(columnCount);
                }
                subsampleCalls.setQuick(i, call);
            }
            // if all window function don't require sorting or more than one pass then use streaming factory
            boolean isFastPath = true;

            for (int i = 0; i < columnCount; i++) {
                final QueryColumn qc = columns.getQuick(i);
                if (qc.isWindowExpression()) {
                    final WindowExpression ac = (WindowExpression) qc;
                    final ExpressionNode ast = subsampleCalls != null && subsampleCalls.getQuick(i) != null
                            ? subsampleCalls.getQuick(i) : qc.getAst();
                    if (executionContext.isLiveViewCompile()) {
                        LiveViewCheckpointFunctionCompiler.validateRange(ac, ast.token, baseMetadata);
                    }

                    partitionByFunctions = null;
                    int psz = ac.getPartitionBy().size();
                    if (psz > 0) {
                        partitionByFunctions = new ObjList<>(psz);
                        for (int j = 0; j < psz; j++) {
                            final Function function = functionParser.parseFunction(ac.getPartitionBy().getQuick(j), baseMetadata, executionContext);
                            partitionByFunctions.add(function);
                            if (function instanceof GroupByFunction) {
                                throw SqlException.$(ast.position, "aggregate functions in partition by are not supported");
                            }
                        }
                    }

                    final VirtualRecord partitionByRecord;
                    final RecordSink partitionBySink;

                    if (partitionByFunctions != null) {
                        partitionByRecord = new VirtualRecord(partitionByFunctions);
                        keyTypes.clear();
                        final int partitionByCount = partitionByFunctions.size();
                        // SYMBOL partition columns under a live-view refresh must
                        // route through the resolved STRING because the source
                        // record yields WAL-segment-local symbol indices that
                        // differ across cycles for the same string value.
                        final boolean lvCompile = executionContext.isLiveViewCompile();
                        BitSet lvWriteSymbolAsString = null;
                        for (int j = 0; j < partitionByCount; j++) {
                            int type = partitionByFunctions.getQuick(j).getType();
                            if (lvCompile && ColumnType.isSymbol(type)) {
                                if (lvWriteSymbolAsString == null) {
                                    lvWriteSymbolAsString = new BitSet();
                                }
                                lvWriteSymbolAsString.set(j);
                                keyTypes.add(ColumnType.STRING);
                            } else {
                                keyTypes.add(type);
                            }
                        }
                        entityColumnFilter.of(partitionByCount);
                        partitionBySink = RecordSinkFactory.getInstance(configuration, asm, keyTypes, entityColumnFilter, lvWriteSymbolAsString);
                    } else {
                        partitionByRecord = null;
                        partitionBySink = null;
                    }

                    final int osz = ac.getOrderBy().size();

                    // analyze order by clause on the current model and optimise out
                    // order by on window function if it matches the one on the model
                    final LowerCaseCharSequenceIntHashMap orderHash = model.getOrderHash();
                    int timestampIdx = base.getMetadata().getTimestampIndex();
                    int orderByPos = osz > 0 ? ac.getOrderBy().getQuick(0).position : -1;

                    boolean dismissOrder = base.followedOrderByAdvice() && canDismissWindowOrder(orderHash, ac);
                    if (!dismissOrder && osz == 1 && timestampIdx != -1 && orderHash.size() < 2) {
                        ExpressionNode orderByNode = ac.getOrderBy().getQuick(0);
                        int orderByDirection = ac.getOrderByDirection().getQuick(0);

                        if (SqlUtil.getColumnIndexQuiet(baseMetadata, orderByNode.token) == timestampIdx &&
                                ((orderByDirection == ORDER_ASC && base.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_FORWARD) ||
                                        (orderByDirection == ORDER_DESC && base.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_BACKWARD))) {
                            dismissOrder = true;
                        }
                    }

                    executionContext.configureWindowContext(
                            partitionByRecord,
                            partitionBySink,
                            keyTypes,
                            osz > 0,
                            dismissOrder ? base.getScanDirection() : RecordCursorFactory.SCAN_DIRECTION_OTHER,
                            orderByPos,
                            ac.getFramingMode(),
                            ac.getRowsLo(),
                            ac.getRowsLoExprTimeUnit(),
                            ac.getRowsLoExprPos(),
                            ac.getRowsLoKindPos(),
                            ac.getRowsHi(),
                            ac.getRowsHiExprTimeUnit(),
                            ac.getRowsHiExprPos(),
                            ac.getRowsHiKindPos(),
                            ac.getExclusionKind(),
                            ac.getExclusionKindPos(),
                            baseMetadata.getTimestampIndex(),
                            baseMetadata.getTimestampType(),
                            ac.isIgnoreNulls(),
                            ac.getNullsDescPos()
                    );
                    final Function f;
                    try {
                        f = functionParser.parseFunction(ast, baseMetadata, executionContext);
                        if (!(f instanceof WindowFunction af)) {
                            Misc.free(f);
                            throw SqlException.$(ast.position, "non-window function called in window context");
                        }
                        partitionByFunctions = null;
                        try {
                            functions.extendAndSet(i, f);
                        } catch (Throwable th) {
                            Misc.free(af, th);
                            throw th;
                        }
                        if (checkpointFactorySignatures != null) {
                            checkpointFactorySignatures.extendAndSet(i, functionParser.getLastFunctionFactorySignature());
                        }

                        // sorting and/or multiple passes are required, so fall back to old implementation
                        if ((osz > 0 && !dismissOrder) || af.getPassCount() != WindowFunction.ZERO_PASS) {
                            isFastPath = false;
                            break;
                        }

                        // Snapshot the normalized window this function was compiled under,
                        // while the context still holds it: it is a per-function scratch the
                        // finally below clears, and the key types it exposes are the
                        // invocation's reused list. Functions whose snapshots are equal
                        // may share one partition map, which is what the shadow plan built
                        // after this loop works out.
                        //
                        // Not for a live-view compile: LiveViewWindow already owns a
                        // compatible live-view function's accumulator, through the plan built
                        // below this loop, and one accumulator may have only one owner.
                        if (windowMapSpecs != null) {
                            windowMapSpecs.extendAndSet(i, windowMapSpecOf(
                                    executionContext.getWindowContext(),
                                    ac.getPartitionBy(),
                                    ac.getOrderBy(),
                                    ac.getOrderByDirection(),
                                    dismissOrder,
                                    af,
                                    baseMetadata,
                                    // The streaming functions read the base record itself, so
                                    // its metadata is both the names and the layout.
                                    baseMetadata
                            ));
                        }
                    } finally {
                        executionContext.clearWindowContext();
                    }

                    WindowFunction windowFunction = (WindowFunction) f;
                    windowFunction.setColumnIndex(i);

                    factoryMetadata.add(new TableColumnMetadata(
                            SqlUtil.toColumnName(qc.getAlias()),
                            windowFunction.getType(),
                            IndexType.NONE,
                            0,
                            windowFunction instanceof SymbolFunction sf && sf.isSymbolTableStatic(),
                            null
                    ));
                } else { // column
                    final int columnIndex = SqlUtil.getColumnIndexQuiet(baseMetadata, qc.getAst().token);
                    final TableColumnMetadata m = baseMetadata.getColumnMetadata(columnIndex);

                    Function function = functionParser.parseFunction(
                            qc.getAst(),
                            baseMetadata,
                            executionContext
                    );
                    functions.extendAndSet(i, function);

                    if (baseMetadata.getTimestampIndex() != -1 && baseMetadata.getTimestampIndex() == columnIndex) {
                        factoryMetadata.setTimestampIndex(i);
                    }

                    if (Chars.equalsIgnoreCase(qc.getAst().token, qc.getAlias())) {
                        factoryMetadata.add(i, m);
                    } else { // keep alias
                        factoryMetadata.add(i, new TableColumnMetadata(
                                        SqlUtil.toColumnName(qc.getAlias()),
                                        m.getColumnType(),
                                        m.getIndexType(),
                                        m.getIndexValueBlockCapacity(),
                                        m.isSymbolTableStatic(),
                                        baseMetadata
                                )
                        );
                    }
                }
            }

            if (isFastPath) {
                // For live-view compiles, collect the subset of window functions the ANCHOR
                // runtime dispatches resetPartition to. The membership rule is stated in
                // full at the collection site below.
                final boolean lvCompile = executionContext.isLiveViewCompile();
                ObjList<WindowFunction> anchorableWindowFunctions = null;
                for (int i = 0, size = functions.size(); i < size; i++) {
                    Function func = functions.getQuick(i);
                    if (func instanceof WindowFunction) {
                        WindowExpression qc = (WindowExpression) columns.getQuick(i);
                        if (qc.getOrderBy().size() > 0) {
                            chainTypes.clear();
                            initRecordComparator((WindowFunction) func, baseMetadata, chainTypes, null,
                                    qc.getOrderBy(), qc.getOrderByDirection());
                        }
                        final WindowFunction windowFunction = (WindowFunction) func;
                        // A stateless function needs the descriptor too. It writes no state,
                        // but the repair still has to read that its influence is bounded,
                        // which is what the descriptor rather than the absence of state says.
                        if (lvCompile
                                && (windowFunction.supportsCheckpointState() || windowFunction.isCheckpointStateless())) {
                            final String factorySignature = checkpointFactorySignatures.getQuick(i);
                            if (factorySignature == null) {
                                throw SqlException.$(qc.getAst().position, "live view checkpoint function factory identity is unavailable");
                            }
                            LiveViewCheckpointFunctionCompiler.configure(
                                    windowFunction,
                                    qc,
                                    factorySignature,
                                    i,
                                    baseMetadata
                            );
                        }
                        // Membership is the frame shape AND the anchor's ownership of it.
                        // The frame has to be UNBOUNDED PRECEDING ... CURRENT ROW, which is
                        // what the ANCHOR's per-segment reset describes.
                        //
                        // The frame shape alone does not decide membership. A window that
                        // declares no ANCHOR of its own keeps sliding across the anchored
                        // window's bucket crossings, so resetting it there zeroes a frame
                        // the user asked to run over the whole partition. Two spellings
                        // reach this loop already reading as UNBOUNDED PRECEDING ...
                        // CURRENT ROW without being anchored: an explicit
                        // ROWS/RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW (a
                        // non-default frame, so SqlParser's bare-unbounded reject does not
                        // fire), and the same frame carrying EXCLUDE CURRENT ROW, whose
                        // fold to a frame end of -1 happens later in
                        // WindowContextImpl.getRowsHi(). Both keep per-partition state.
                        // So a function joins the anchor's reset set only when the anchor
                        // owns it - through its own ANCHOR clause, or through a named
                        // WINDOW reference that resolved to an anchored definition
                        // (copySpecFrom deliberately does not copy anchorKind onto the
                        // reference, so resolvedWindowAnchored is what carries it) - or
                        // when it keeps no per-partition state at all, which makes
                        // resetPartition a no-op.
                        if (lvCompile
                                && qc.getRowsLoKind() == WindowExpression.PRECEDING && qc.getRowsLoExpr() == null
                                && qc.getRowsHiKind() == WindowExpression.CURRENT && qc.getRowsHiExpr() == null
                                && (qc.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE
                                || qc.isResolvedWindowAnchored()
                                || windowFunction.isCheckpointStateless())) {
                            if (anchorableWindowFunctions == null) {
                                anchorableWindowFunctions = new ObjList<>();
                            }
                            anchorableWindowFunctions.add(windowFunction);
                        }
                    }
                }
                // An expression-keyed ROWS plan owns compiled key functions, so it is built
                // into a local the outer catch can free: the factory only takes ownership
                // once its constructor has returned.
                if (lvCompile) {
                    // The key identity every checkpoint-capable function shares, compiled
                    // once and handed to every plan that names a key.
                    checkpointKeyProjector = LiveViewCheckpointFunctionCompiler.sharedKeyProjector(
                            functions,
                            columns,
                            baseMetadata,
                            configuration,
                            asm,
                            functionParser,
                            executionContext
                    );
                    checkpointRowsPlan = LiveViewCheckpointFunctionCompiler.rowsPlan(
                            functions,
                            columns,
                            baseMetadata,
                            checkpointKeyProjector,
                            configuration,
                            asm,
                            functionParser,
                            executionContext
                    );
                }
                // The groups this query's functions form. Non-owning references into
                // `functions`, so the plans themselves need no cleanup; what does is the
                // runtime built from them below.
                final ObjList<WindowAccumulatorPlan> windowAccumulatorPlans = windowMapSpecs != null
                        ? WindowAccumulatorPlanBuilder.compileGroups(functions, windowMapSpecs, baseMetadata)
                        : null;
                // Binds the plans this build gives a runtime, leaving the rest compiled. A
                // bound function's private map stays closed from here on, so this must not
                // run twice over one function - and it cannot: it runs once per compile.
                windowMapStates = WindowMapState.createGroups(configuration, asm, windowAccumulatorPlans, baseMetadata);
                final LiveViewCheckpointRangePlan rangePlan = lvCompile
                        ? LiveViewCheckpointFunctionCompiler.rangePlan(functions, columns)
                        : null;
                final LiveViewWindowStatePlan windowStatePlan = lvCompile
                        ? LiveViewCheckpointFunctionCompiler.windowStatePlan(
                                functions,
                                anchorableWindowFunctions,
                                baseMetadata
                        )
                        : null;
                final RecordCursorFactory windowBase = base;
                final ObjList<Function> windowFunctions = functions;
                final LiveViewCheckpointKeyProjector keyProjector = checkpointKeyProjector;
                final LiveViewCheckpointRowsPlan rowsPlan = checkpointRowsPlan;
                final ObjList<WindowMapState> mapStates = windowMapStates;
                base = null;
                functions = null;
                checkpointKeyProjector = null;
                checkpointRowsPlan = null;
                windowMapStates = null;
                partitionByFunctions = null;
                return new WindowRecordCursorFactory(
                        windowBase,
                        factoryMetadata,
                        windowFunctions,
                        anchorableWindowFunctions,
                        keyProjector,
                        rangePlan,
                        rowsPlan,
                        windowStatePlan,
                        null,
                        windowAccumulatorPlans,
                        mapStates
                );
            } else {
                factoryMetadata.clear();
                Misc.freeObjListAndClear(functions);
            }

            final ListColumnFilter listColumnFilterA = new ListColumnFilter();
            final ListColumnFilter listColumnFilterB = new ListColumnFilter();

            // we need two passes over columns because partitionBy and orderBy clauses of
            // the window function must reference the metadata of "this" factory.

            // pass #1 assembles metadata of non-window columns

            // set of column indexes in the base metadata that has already been added to the main
            // metadata instance
            intHashSet.clear();
            final IntList columnIndexes = new IntList();
            // Cached window functions read from the record chain, which reorders columns
            // (the SELECT list first, in SELECT order, then the base columns it leaves out),
            // so track where the designated timestamp lands in the chain for RANGE-framed
            // functions to read.
            int chainTimestampIndex = -1;
            for (int i = 0; i < columnCount; i++) {
                final QueryColumn qc = columns.getQuick(i);
                if (!qc.isWindowExpression()) {
                    final int columnIndex = SqlUtil.getColumnIndexQuiet(baseMetadata, qc.getAst().token);
                    final TableColumnMetadata m = baseMetadata.getColumnMetadata(columnIndex);
                    if (chainMetadata.getColumnIndexQuiet(m.getColumnName()) < 0) {
                        chainMetadata.add(i, m);
                    }
                    if (Chars.equalsIgnoreCase(qc.getAst().token, qc.getAlias())) {
                        factoryMetadata.add(i, m);
                    } else { // keep alias
                        factoryMetadata.add(i, new TableColumnMetadata(
                                        SqlUtil.toColumnName(qc.getAlias()),
                                        m.getColumnType(),
                                        m.getIndexType(),
                                        m.getIndexValueBlockCapacity(),
                                        m.isSymbolTableStatic(),
                                        baseMetadata
                                )
                        );
                    }
                    chainTypes.add(i, m.getColumnType());
                    listColumnFilterA.extendAndSet(i, i + 1);
                    listColumnFilterB.extendAndSet(i, columnIndex);
                    intHashSet.add(columnIndex);
                    columnIndexes.extendAndSet(i, columnIndex);

                    if (baseMetadata.getTimestampIndex() != -1 && baseMetadata.getTimestampIndex() == columnIndex) {
                        factoryMetadata.setTimestampIndex(i);
                        chainTimestampIndex = i;
                    }
                }
            }

            // pass #2 - add remaining base metadata column that are not in intHashSet already
            // we need to pay attention to stepping over window column slots
            // Chain metadata is assembled in such way that all columns the factory
            // needs to provide are at the beginning of the metadata so the record the factory cursor
            // returns can be chain record, because the chain record is always longer than record needed out of the
            // cursor and relevant columns are 0..n limited by factory metadata

            int addAt = columnCount;
            for (int i = 0, n = baseMetadata.getColumnCount(); i < n; i++) {
                if (intHashSet.excludes(i)) {
                    final TableColumnMetadata m = baseMetadata.getColumnMetadata(i);
                    chainMetadata.add(addAt, m);
                    chainTypes.add(addAt, m.getColumnType());
                    listColumnFilterA.extendAndSet(addAt, addAt + 1);
                    listColumnFilterB.extendAndSet(addAt, i);
                    columnIndexes.extendAndSet(addAt, i);
                    if (baseMetadata.getTimestampIndex() == i) {
                        chainTimestampIndex = addAt;
                    }
                    addAt++;
                }
            }

            // pass #3 assembles window column metadata into a list
            // not main metadata to avoid partitionBy functions accidentally looking up
            // window columns recursively

            final ObjList<WindowFunction> deferredWindowFunctions = new ObjList<>();
            final ObjList<TableColumnMetadata> deferredWindowMetadata = new ObjList<>();
            // One entry per window column, in SELECT order: the compiled function and the
            // normalized window it was compiled under, or null for a shape the Map group
            // compiler does not admit. The pair is what CachedWindowMapGroups reads to find
            // the spec of a function a sort group collected.
            //
            // Not for a live-view compile, for the same reason the streaming path skips it. The
            // guard is defensive: validateLiveViewFactory rejects at CREATE every shape that
            // compiles to a cached factory.
            final boolean isGroupingCachedWindows = !executionContext.isLiveViewCompile();
            final ObjList<WindowFunction> cachedWindowSpecFunctions = isGroupingCachedWindows ? new ObjList<>() : null;
            final ObjList<WindowMapSpec> cachedWindowMapSpecs = isGroupingCachedWindows ? new ObjList<>() : null;
            for (int i = 0; i < columnCount; i++) {
                final QueryColumn qc = columns.getQuick(i);
                if (qc.isWindowExpression()) {
                    final WindowExpression ac = (WindowExpression) qc;
                    final ExpressionNode ast = subsampleCalls != null && subsampleCalls.getQuick(i) != null
                            ? subsampleCalls.getQuick(i) : qc.getAst();

                    partitionByFunctions = null;
                    int psz = ac.getPartitionBy().size();
                    if (psz > 0) {
                        partitionByFunctions = new ObjList<>(psz);
                        for (int j = 0; j < psz; j++) {
                            final Function function = functionParser.parseFunction(ac.getPartitionBy().getQuick(j), chainMetadata, executionContext);
                            partitionByFunctions.add(function);
                            if (function instanceof GroupByFunction) {
                                throw SqlException.$(ast.position, "aggregate functions in partition by are not supported");
                            }
                        }
                    }

                    final VirtualRecord partitionByRecord;
                    final RecordSink partitionBySink;

                    if (partitionByFunctions != null) {
                        partitionByRecord = new VirtualRecord(partitionByFunctions);
                        keyTypes.clear();
                        final int partitionByCount = partitionByFunctions.size();
                        // SYMBOL partition columns under a live-view refresh must
                        // route through the resolved STRING because the source
                        // record yields WAL-segment-local symbol indices that
                        // differ across cycles for the same string value.
                        final boolean lvCompile = executionContext.isLiveViewCompile();
                        BitSet lvWriteSymbolAsString = null;
                        for (int j = 0; j < partitionByCount; j++) {
                            int type = partitionByFunctions.getQuick(j).getType();
                            if (lvCompile && ColumnType.isSymbol(type)) {
                                if (lvWriteSymbolAsString == null) {
                                    lvWriteSymbolAsString = new BitSet();
                                }
                                lvWriteSymbolAsString.set(j);
                                keyTypes.add(ColumnType.STRING);
                            } else {
                                keyTypes.add(type);
                            }
                        }
                        entityColumnFilter.of(partitionByCount);
                        // create sink
                        partitionBySink = RecordSinkFactory.getInstance(configuration, asm, keyTypes, entityColumnFilter, lvWriteSymbolAsString);
                    } else {
                        partitionByRecord = null;
                        partitionBySink = null;
                    }

                    final int osz = ac.getOrderBy().size();

                    // analyze order by clause on the current model and optimise out
                    // order by on window function if it matches the one on the model
                    final LowerCaseCharSequenceIntHashMap orderHash = model.getOrderHash();
                    int timestampIdx = base.getMetadata().getTimestampIndex();
                    int orderByPos = osz > 0 ? ac.getOrderBy().getQuick(0).position : -1;

                    boolean dismissOrder = base.followedOrderByAdvice() && canDismissWindowOrder(orderHash, ac);
                    if (osz == 1 && timestampIdx != -1 && orderHash.size() < 2) {
                        ExpressionNode orderByNode = ac.getOrderBy().getQuick(0);
                        int orderByDirection = ac.getOrderByDirection().getQuick(0);

                        if (SqlUtil.getColumnIndexQuiet(baseMetadata, orderByNode.token) == timestampIdx
                                && ((orderByDirection == ORDER_ASC && base.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_FORWARD)
                                || (orderByDirection == ORDER_DESC && base.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_BACKWARD))) {
                            dismissOrder = true;
                        }
                    }

                    executionContext.configureWindowContext(
                            partitionByRecord,
                            partitionBySink,
                            keyTypes,
                            osz > 0,
                            dismissOrder ? base.getScanDirection() : RecordCursorFactory.SCAN_DIRECTION_OTHER,
                            orderByPos,
                            ac.getFramingMode(),
                            ac.getRowsLo(),
                            ac.getRowsLoExprTimeUnit(),
                            ac.getRowsLoExprPos(),
                            ac.getRowsLoKindPos(),
                            ac.getRowsHi(),
                            ac.getRowsHiExprTimeUnit(),
                            ac.getRowsHiExprPos(),
                            ac.getRowsHiKindPos(),
                            ac.getExclusionKind(),
                            ac.getExclusionKindPos(),
                            chainTimestampIndex,
                            baseMetadata.getTimestampType(),
                            ac.isIgnoreNulls(),
                            ac.getNullsDescPos()
                    );
                    final Function f;
                    try {
                        // function needs to resolve args against chain metadata
                        f = functionParser.parseFunction(ast, chainMetadata, executionContext);
                        if (!(f instanceof WindowFunction af)) {
                            Misc.free(f);
                            throw SqlException.$(ast.position, "non-window function called in window context");
                        }
                        partitionByFunctions = null;
                        // Snapshot the normalized window while the context still holds it: it
                        // is a per-function scratch the finally below clears, and the key
                        // types it exposes are this invocation's reused list. Taken before
                        // the ORDER BY directions are flipped for a backward pass-1 function
                        // a few lines down, so every column reports the order as written.
                        if (cachedWindowMapSpecs != null) {
                            try {
                                cachedWindowSpecFunctions.add(af);
                                cachedWindowMapSpecs.add(windowMapSpecOf(
                                        executionContext.getWindowContext(),
                                        ac.getPartitionBy(),
                                        ac.getOrderBy(),
                                        ac.getOrderByDirection(),
                                        dismissOrder,
                                        af,
                                        // These functions resolve their names through the chain
                                        // metadata and read the chain record, and the two are the
                                        // same columns counted differently: the metadata leaves a
                                        // hole where every window output sits, so only chainTypes
                                        // can say how many indexes the record spans.
                                        chainMetadata,
                                        chainTypes
                                ));
                            } catch (Throwable th) {
                                Misc.free(af, th);
                                throw th;
                            }
                        }
                    } finally {
                        executionContext.clearWindowContext();
                    }

                    WindowFunction windowFunction = (WindowFunction) f;
                    // Carry the desugared SUBSAMPLE keep-flag marker from the WindowExpression onto the
                    // function so the keep-flag filter fusion (getSingleRowSelectingFunction) can fuse
                    // ONLY the internal __keep_subsample column, never a hand-written projected keep boolean.
                    if (ac.isSubsampleKeepFlag()) {
                        windowFunction.markSubsampleKeepFlag();
                    }
                    // Until windowFunction is added to groupedWindow or naturalOrderFunctions,
                    // the outer catch cannot find it. toOrderIndices and initRecordComparator
                    // both throw, and some functions (e.g. cume_dist over partition by) own
                    // native memory allocated before initRecordComparator runs.
                    boolean windowFunctionOwned = true;
                    try {
                        if (osz > 0 && !dismissOrder) {
                            IntList directions = ac.getOrderByDirection();
                            if (windowFunction.getPass1ScanDirection() == WindowFunction.Pass1ScanDirection.BACKWARD) {
                                // Keep the logical order intact when an enclosing window recompiles
                                // this sub-query after its streaming probe falls back to a cached layout.
                                directions = new IntList(directions);
                                for (int j = 0, size = directions.size(); j < size; j++) {
                                    directions.set(j, 1 - directions.getQuick(j));
                                }
                            }

                            IntList order = toOrderIndices(chainMetadata, ac.getOrderBy(), directions);
                            ObjList<WindowFunction> funcs = groupedWindow.get(order);
                            if (funcs == null) {
                                groupedWindow.put(order, funcs = new ObjList<>());
                            }
                            funcs.add(windowFunction);
                            windowFunctionOwned = false;
                            // Pass the pass1 traversal directions (flipped above for BACKWARD-pass1
                            // functions), so order-direction-sensitive functions (the SUBSAMPLE
                            // downsampling family) can validate how their pass1 will traverse.
                            initRecordComparator(windowFunction, chainMetadata, chainTypes, order, ac.getOrderBy(), directions);
                        } else {
                            if (naturalOrderFunctions == null) {
                                naturalOrderFunctions = new ObjList<>();
                            }
                            naturalOrderFunctions.add(windowFunction);
                            windowFunctionOwned = false;
                            if (osz > 0) {
                                initRecordComparator(windowFunction, chainMetadata, chainTypes, null, ac.getOrderBy(), ac.getOrderByDirection());
                            }
                        }

                        windowFunction.setColumnIndex(i);

                        deferredWindowMetadata.extendAndSet(i, new TableColumnMetadata(
                                SqlUtil.toColumnName(qc.getAlias()),
                                windowFunction.getType(),
                                IndexType.NONE,
                                0,
                                windowFunction instanceof SymbolFunction sf && sf.isSymbolTableStatic(),
                                null
                        ));
                        deferredWindowFunctions.extendAndSet(i, windowFunction);

                        // The sink steps past the window column's chain space, fixed-size
                        // bytes or a var-size slot, so the base columns after it land in
                        // their own place; the cursor writes the column itself later.
                        listColumnFilterA.extendAndSet(i, -i - 1);
                    } catch (Throwable th) {
                        if (windowFunctionOwned) {
                            Misc.free(windowFunction);
                        }
                        throw th;
                    }
                }
            }

            // after all columns are processed we can re-insert deferred metadata
            boolean isAllWindowOutputFixedWidth = true;
            ObjList<SymbolFunction> windowSymbolFunctions = null;
            for (int i = 0, n = deferredWindowMetadata.size(); i < n; i++) {
                TableColumnMetadata m = deferredWindowMetadata.getQuick(i);
                if (m != null) {
                    chainTypes.add(i, m.getColumnType());
                    factoryMetadata.add(i, m);
                    isAllWindowOutputFixedWidth &= !isVarSize(m.getColumnType());
                    if (ColumnType.isSymbol(m.getColumnType())) {
                        if (windowSymbolFunctions == null) {
                            windowSymbolFunctions = new ObjList<>();
                        }
                        windowSymbolFunctions.extendAndSet(i, (SymbolFunction) deferredWindowFunctions.getQuick(i));
                    }
                }
            }

            final ObjList<RecordComparator> windowComparators = new ObjList<>(groupedWindow.size());
            final ObjList<ObjList<WindowFunction>> functionGroups = new ObjList<>(groupedWindow.size());
            final ObjList<IntList> keys = new ObjList<>();
            final boolean isSortEnabled = configuration.isSqlOrderBySortEnabled();
            boolean isAllGroupsEncodedEligible = isSortEnabled;
            for (ObjObjHashMap.Entry<IntList, ObjList<WindowFunction>> e : groupedWindow) {
                final boolean isEncodedEligible = isSortEnabled && SortKeyEncoder.isSupported(chainMetadata, e.key);
                final RecordComparator comparator = isEncodedEligible
                        ? null
                        : recordComparatorCompiler.newInstance(chainMetadata, e.key);
                windowComparators.add(comparator);
                functionGroups.add(e.value);
                keys.add(e.key);
                isAllGroupsEncodedEligible &= isEncodedEligible;
            }

            // The Map subgroups the sort groups' functions form, compiled one bucket at a
            // time so a group is by construction driven by one traversal. Built into a local
            // the outer catch can free: each group owns a map, and whichever factory is built
            // below takes ownership only once its constructor has returned.
            if (cachedWindowMapSpecs != null) {
                // Give the groups' key projection its own snapshot of the assembled chain layout.
                final ArrayColumnTypes chainRecordTypes = new ArrayColumnTypes();
                for (int c = 0, n = chainTypes.getColumnCount(); c < n; c++) {
                    chainRecordTypes.add(chainTypes.getColumnType(c));
                }
                cachedWindowMapGroups = CachedWindowMapGroups.of(
                        configuration,
                        asm,
                        functionGroups,
                        naturalOrderFunctions,
                        cachedWindowSpecFunctions,
                        cachedWindowMapSpecs,
                        chainRecordTypes
                );
            }

            // LIGHT path is restricted to queries where every ordered group can use the encoded
            // sort buffer. Tree-fallback in LIGHT would do O(N log N) random base reads per
            // compare, which can regress 10-100x on cold/partitioned bases.
            // It also requires every window-output column to be fixed-width: the narrow chain
            // never initializes var-size aux pointers, so a var-size output column would read
            // uninitialized offsets and crash. The array forms of percentile_disc/percentile_cont
            // and their quantile aliases return DOUBLE[], so this guard sends them to the cached
            // factory below.
            if (configuration.isSqlWindowCachedLightEnabled()
                    && base.recordCursorSupportsRandomAccess()
                    && isAllGroupsEncodedEligible
                    && isAllWindowOutputFixedWidth) {
                final IntList sourceMap = new IntList();
                final ArrayColumnTypes narrowChainTypes = new ArrayColumnTypes();
                int narrowIdx = 0;
                for (int c = 0, chainColCount = chainTypes.getColumnCount(); c < chainColCount; c++) {
                    final TableColumnMetadata m = deferredWindowMetadata.getQuiet(c);
                    if (m != null) {
                        sourceMap.add(-narrowIdx - 1);
                        narrowChainTypes.add(m.getColumnType());
                        narrowIdx++;
                    } else {
                        sourceMap.add(columnIndexes.getQuick(c));
                    }
                }
                // The cached factories adopt the base, map groups and window functions before
                // anything can throw and free them on their own failure, so the catch below must not.
                final RecordCursorFactory windowBase = base;
                final CachedWindowMapGroups windowMapGroups = cachedWindowMapGroups;
                final ObjList<WindowFunction> unorderedFunctions = naturalOrderFunctions;
                base = null;
                cachedWindowMapGroups = null;
                groupedWindow.clear();
                naturalOrderFunctions = null;
                partitionByFunctions = null;
                return new CachedWindowLightRecordCursorFactory(
                        configuration,
                        windowBase,
                        factoryMetadata,
                        narrowChainTypes,
                        functionGroups,
                        unorderedFunctions,
                        columnIndexes,
                        keys,
                        chainMetadata,
                        sourceMap,
                        windowMapGroups,
                        windowSymbolFunctions
                );
            }

            final RecordSink recordSink = RecordSinkFactory.getInstance(
                    configuration,
                    asm,
                    chainTypes,
                    listColumnFilterA,
                    null,
                    listColumnFilterB,
                    null,
                    null
            );

            final RecordCursorFactory windowBase = base;
            final CachedWindowMapGroups windowMapGroups = cachedWindowMapGroups;
            final ObjList<WindowFunction> unorderedFunctions = naturalOrderFunctions;
            base = null;
            cachedWindowMapGroups = null;
            groupedWindow.clear();
            naturalOrderFunctions = null;
            partitionByFunctions = null;
            return new CachedWindowRecordCursorFactory(
                    configuration,
                    windowBase,
                    recordSink,
                    factoryMetadata,
                    chainTypes,
                    windowComparators,
                    functionGroups,
                    unorderedFunctions,
                    columnIndexes,
                    keys,
                    chainMetadata,
                    windowMapGroups,
                    windowSymbolFunctions
            );
        } catch (Throwable th) {
            for (ObjObjHashMap.Entry<IntList, ObjList<WindowFunction>> e : groupedWindow) {
                Misc.freeObjList(e.value);
            }
            Misc.free(base);
            Misc.free(checkpointRowsPlan);
            Misc.free(checkpointKeyProjector);
            Misc.freeObjList(windowMapStates);
            Misc.free(cachedWindowMapGroups);
            Misc.freeObjList(functions);
            Misc.freeObjList(naturalOrderFunctions);
            Misc.freeObjList(partitionByFunctions);
            throw th;
        }
    }

    private RecordCursorFactory generateSelectWindowJoin(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        IQueryModel child = model.getNestedModel();
        if (!isWindowJoin(child)) {
            throw SqlException.$(0, "expected window join model");
        }
        return generate(child, executionContext);
    }

    /**
     * Generates chain of parent factories each of which takes only two argument factories.
     * Parent factory will perform one of SET operations on its arguments, such as UNION, UNION ALL,
     * INTERSECT or EXCEPT
     *
     * @param model              incoming model is expected to have a chain of models via its QueryModel.getUnionModel() function
     * @param factoryA           is compiled first argument
     * @param executionContext   execution context for authorization and parallel execution purposes
     * @param symbolUnionColumns tracks columns that are SYMBOL on every branch seen so far in a UNION [ALL]
     *                           segment; null at the head of a segment (the compatibility pass seeds it
     *                           from the first branch). A pending segment is re-symbolised before an EXCEPT /
     *                           INTERSECT so the next operation observes the same metadata as a parenthesised union.
     * @return factory that performs a SET operation
     * @throws SqlException when query contains syntax errors
     */
    private RecordCursorFactory generateSetFactory(
            IQueryModel model,
            RecordCursorFactory factoryA,
            SqlExecutionContext executionContext,
            @Nullable IntList symbolUnionColumns
    ) throws SqlException {
        RecordCursorFactory factoryB = null;
        ObjList<Function> castFunctionsA = null;
        ObjList<Function> castFunctionsB = null;
        try {
            final int setOperationType = model.getSetOperationType();
            if (symbolUnionColumns == null && factoryA instanceof MergeUnionAllRecordCursorFactory mergeFactory) {
                symbolUnionColumns = mergeFactory.getSymbolUnionColumns();
            }
            final boolean hasEntered = generationState.enterUnionBranch(model.getUnionModel(), expressionNodePool);
            try {
                factoryB = generateQuery0(model.getUnionModel(), executionContext, true);
            } finally {
                generationState.exitRegion(hasEntered);
            }
            if (isLatestByInput && isRandomAccessLostToStream(factoryA)) {
                final RecordCursorFactory streamFactory = factoryA;
                factoryA = null;
                factoryA = materialize(streamFactory, true);
            }
            if (isLatestByInput && isRandomAccessLostToStream(factoryB)) {
                final RecordCursorFactory streamFactory = factoryB;
                factoryB = null;
                factoryB = materialize(streamFactory, true);
            }

            if (setOperationType != IQueryModel.SET_OPERATION_UNION_ALL) {
                prepareMergeUnionAllFactory(factoryA);
                prepareMergeUnionAllFactory(factoryB);
            }
            if (symbolUnionColumns != null
                    && setOperationType != IQueryModel.SET_OPERATION_UNION
                    && setOperationType != IQueryModel.SET_OPERATION_UNION_ALL) {
                // The running UNION is internally STRING-typed. Finalise it before a different set
                // operation so flat and explicitly parenthesised forms expose identical metadata.
                final RecordCursorFactory pendingUnionFactory = factoryA;
                factoryA = null;
                factoryA = maybeResymboliseUnion(pendingUnionFactory, symbolUnionColumns);
            }

            final RecordMetadata metadataA = factoryA.getMetadata();
            final RecordMetadata metadataB = factoryB.getMetadata();
            final int positionA = model.getModelPosition();
            final int positionB = model.getUnionModel().getModelPosition();
            // A right-nested operand can be a merge segment this generator still holds pending, in
            // which case its metadata reads the segment's internal STRING widening rather than the
            // SYMBOL a finalised segment exposes. Carry its SYMBOL candidates into the compatibility
            // pass so the enclosing segment keeps them and re-symbolises them at the end. factoryA
            // needs no equivalent: a pending factoryA either arrives with symbolUnionColumns from the
            // chain, or has them recovered above.
            final IntList pendingSymbolColumnsB = factoryB instanceof MergeUnionAllRecordCursorFactory pendingMergeB
                    ? pendingMergeB.getSymbolUnionColumns()
                    : null;

            switch (setOperationType) {
                case IQueryModel.SET_OPERATION_UNION: {
                    final boolean isSeedRequired = symbolUnionColumns == null;
                    final IntList nextSymbolUnionColumns = isSeedRequired ? new IntList(0) : symbolUnionColumns;
                    final boolean castIsRequired = checkIfSetCastIsRequired(
                            metadataA,
                            metadataB,
                            true,
                            nextSymbolUnionColumns,
                            isSeedRequired,
                            pendingSymbolColumnsB
                    );
                    final RecordMetadata unionMetadata = castIsRequired ? widenSetMetadata(metadataA, metadataB) : removeTimestamp(metadataA);
                    if (castIsRequired) {
                        castFunctionsA = generateCastFunctions(executionContext, unionMetadata, metadataA, positionA);
                        castFunctionsB = generateCastFunctions(executionContext, unionMetadata, metadataB, positionB);
                    }

                    return generateUnionFactory(
                            model,
                            executionContext,
                            factoryA,
                            factoryB,
                            castFunctionsA,
                            castFunctionsB,
                            unionMetadata,
                            SET_UNION_CONSTRUCTOR,
                            nextSymbolUnionColumns
                    );
                }
                case IQueryModel.SET_OPERATION_UNION_ALL: {
                    final boolean isSeedRequired = symbolUnionColumns == null;
                    final IntList nextSymbolUnionColumns = isSeedRequired ? new IntList(0) : symbolUnionColumns;
                    final boolean castIsRequired = checkIfSetCastIsRequired(
                            metadataA,
                            metadataB,
                            true,
                            nextSymbolUnionColumns,
                            isSeedRequired,
                            pendingSymbolColumnsB
                    );
                    if (canMergeUnionAll(model, factoryA, factoryB, metadataA, metadataB)) {
                        final RecordMetadata mergeMetadata;
                        if (castIsRequired) {
                            final GenericRecordMetadata widened = (GenericRecordMetadata) widenSetMetadata(metadataA, metadataB);
                            widened.setTimestampIndex(metadataA.getTimestampIndex());
                            mergeMetadata = widened;
                            castFunctionsA = generateCastFunctions(executionContext, mergeMetadata, metadataA, positionA);
                            castFunctionsB = generateCastFunctions(executionContext, mergeMetadata, metadataB, positionB);
                        } else {
                            mergeMetadata = GenericRecordMetadata.copyOfNew(metadataA);
                        }
                        return generateMergeUnionAllFactory(
                                model,
                                executionContext,
                                factoryA,
                                factoryB,
                                castFunctionsA,
                                castFunctionsB,
                                mergeMetadata,
                                nextSymbolUnionColumns
                        );
                    }

                    prepareMergeUnionAllFactory(factoryA);
                    prepareMergeUnionAllFactory(factoryB);
                    final RecordMetadata unionMetadata = castIsRequired ? widenSetMetadata(metadataA, metadataB) : removeTimestamp(metadataA);
                    if (castIsRequired) {
                        castFunctionsA = generateCastFunctions(executionContext, unionMetadata, metadataA, positionA);
                        castFunctionsB = generateCastFunctions(executionContext, unionMetadata, metadataB, positionB);
                    }

                    return generateUnionAllFactory(
                            model,
                            executionContext,
                            factoryA,
                            factoryB,
                            castFunctionsA,
                            castFunctionsB,
                            unionMetadata,
                            nextSymbolUnionColumns
                    );
                }
                case IQueryModel.SET_OPERATION_EXCEPT: {
                    final boolean castIsRequired = checkIfSetCastIsRequired(metadataA, metadataB, false);
                    final RecordMetadata unionMetadata = castIsRequired ? widenSetMetadata(metadataA, metadataB) : metadataA;
                    if (castIsRequired) {
                        castFunctionsA = generateCastFunctions(executionContext, unionMetadata, metadataA, positionA);
                        castFunctionsB = generateCastFunctions(executionContext, unionMetadata, metadataB, positionB);
                    }

                    return generateUnionFactory(
                            model,
                            executionContext,
                            factoryA,
                            factoryB,
                            castFunctionsA,
                            castFunctionsB,
                            unionMetadata,
                            SET_EXCEPT_CONSTRUCTOR,
                            null // EXCEPT keeps side-A symbols as-is; never re-symbolise
                    );
                }
                case IQueryModel.SET_OPERATION_EXCEPT_ALL: {
                    final boolean castIsRequired = checkIfSetCastIsRequired(metadataA, metadataB, false);
                    final RecordMetadata unionMetadata = castIsRequired ? widenSetMetadata(metadataA, metadataB) : metadataA;
                    if (castIsRequired) {
                        castFunctionsA = generateCastFunctions(executionContext, unionMetadata, metadataA, positionA);
                        castFunctionsB = generateCastFunctions(executionContext, unionMetadata, metadataB, positionB);
                    }

                    return generateIntersectOrExceptAllFactory(
                            model,
                            executionContext,
                            factoryA,
                            factoryB,
                            castFunctionsA,
                            castFunctionsB,
                            unionMetadata,
                            SET_EXCEPT_ALL_CONSTRUCTOR
                    );
                }
                case IQueryModel.SET_OPERATION_INTERSECT: {
                    final boolean castIsRequired = checkIfSetCastIsRequired(metadataA, metadataB, false);
                    final RecordMetadata unionMetadata = castIsRequired ? widenSetMetadata(metadataA, metadataB) : metadataA;
                    if (castIsRequired) {
                        castFunctionsA = generateCastFunctions(executionContext, unionMetadata, metadataA, positionA);
                        castFunctionsB = generateCastFunctions(executionContext, unionMetadata, metadataB, positionB);
                    }

                    return generateUnionFactory(
                            model,
                            executionContext,
                            factoryA,
                            factoryB,
                            castFunctionsA,
                            castFunctionsB,
                            unionMetadata,
                            SET_INTERSECT_CONSTRUCTOR,
                            null // INTERSECT keeps side-A symbols as-is; never re-symbolise
                    );
                }
                case IQueryModel.SET_OPERATION_INTERSECT_ALL: {
                    final boolean castIsRequired = checkIfSetCastIsRequired(metadataA, metadataB, false);
                    final RecordMetadata unionMetadata = castIsRequired ? widenSetMetadata(metadataA, metadataB) : metadataA;
                    if (castIsRequired) {
                        castFunctionsA = generateCastFunctions(executionContext, unionMetadata, metadataA, positionA);
                        castFunctionsB = generateCastFunctions(executionContext, unionMetadata, metadataB, positionB);
                    }

                    return generateIntersectOrExceptAllFactory(
                            model,
                            executionContext,
                            factoryA,
                            factoryB,
                            castFunctionsA,
                            castFunctionsB,
                            unionMetadata,
                            SET_INTERSECT_ALL_CONSTRUCTOR
                    );
                }
                default:
                    assert false;
                    return null;
            }
        } catch (Throwable e) {
            Misc.free(factoryA);
            Misc.free(factoryB);
            Misc.freeObjList(castFunctionsA);
            Misc.freeObjList(castFunctionsB);
            throw e;
        }
    }

    /**
     * Takes over the cursor the optimiser built for a SHOW statement, as
     * {@link #generateFunctionQuery} takes over a table function's. It clears the model's
     * reference, so that neither {@link #freeTableNameFunctions} nor
     * {@code SqlOptimiser#freeUnclaimedTableFactories}, which close the factories still attached to
     * their model, closes the cursor the plan returns.
     * <p>
     * A plan can read a SHOW statement more than once. A filter, GROUP BY key or projection that is
     * not thread-safe compiles again for each worker of the shared query pool, along with the
     * sub-queries in it, and a LATERAL join reads its outer source as its left side and as the outer
     * references of its right side. Each read needs a cursor of its own, because concurrent or
     * interleaved reads of one cursor would corrupt each other. So once the optimiser's cursor is
     * taken, this creates another for each further read, as the optimiser created the first, see
     * {@code SqlOptimiser#createShowFactory}. That needs the compiler's {@link SqlParserCallback},
     * which creates the SHOW kinds the compiler defines.
     */
    private RecordCursorFactory generateShowQuery(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory factory = model.takeTableNameFunction();
        if (factory != null) {
            return factory;
        }
        return SqlOptimiser.createShowFactory(functionParser, model, executionContext, sqlParserCallback, path);
    }

    private RecordCursorFactory generateSubQuery(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        assert model.getNestedModel() != null;
        return generateQuery(model.getNestedModel(), executionContext, true);
    }

    private RecordCursorFactory generateTableQuery(
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ObjList<ExpressionNode> latestBy = model.getLatestBy();

        final boolean supportsRandomAccess;
        CharSequence tableName = model.getTableName();
        if (Chars.startsWith(tableName, IQueryModel.NO_ROWID_MARKER)) {
            final BufferWindowCharSequence tab = (BufferWindowCharSequence) tableName;
            tab.shiftLo(IQueryModel.NO_ROWID_MARKER.length());
            supportsRandomAccess = false;
        } else {
            supportsRandomAccess = true;
        }

        // Live views are WAL-backed tables: the base factory is a standard
        // PageFrameRecordCursorFactory over the LV's _meta + _txn + applied WAL.
        // The live-view layer wraps it in a LiveViewRecordCursorFactory that
        // pins the in-memory tier at cursor-open and routes by seam_ts.
        final TableToken tableToken = executionContext.getTableToken(tableName);
        checkTableOfModel(model, tableToken);
        RecordCursorFactory result;
        if (model.isUpdate() && !executionContext.isWalApplication() && executionContext.getCairoEngine().isWalTable(tableToken)) {
            // two phase update execution, this is client-side branch. It has to execute against the sequencer metadata
            // to allow the client to succeed even if WAL apply does not run.
            try (TableRecordMetadata metadata = executionContext.getMetadataForWrite(tableToken, model.getMetadataVersion())) {
                // it is not enough to rely on execution context to be different for WAL APPLY;
                // in WAL APPLY we also must supply reader, outside of WAL APPLY reader is null
                result = generateTableQuery0(model, executionContext, latestBy, supportsRandomAccess, null, metadata);
            }
        } else {
            // this is server side execution of the update. It executes against the reader metadata, which by now
            // has to be fully up-to-date due to WAL apply execution order.
            try (TableReader reader = executionContext.getReader(tableToken, model.getMetadataVersion())) {
                result = generateTableQuery0(model, executionContext, latestBy, supportsRandomAccess, reader, reader.getMetadata());
            }
        }
        if (tableToken.isLiveView() && !model.isUpdate()) {
            // Wrap for read queries only; UPDATE goes through a different
            // execution path that doesn't open the LV cursor. LiveViewRecordCursorFactory
            // frees the base factory on its own constructor failure.
            return new LiveViewRecordCursorFactory(
                    executionContext.getCairoEngine(),
                    tableToken,
                    result
            );
        }
        return result;
    }

    private RecordCursorFactory generateTableQuery0(
            @Transient IQueryModel model,
            @Transient SqlExecutionContext executionContext,
            ObjList<ExpressionNode> latestBy,
            boolean supportsRandomAccess,
            @Transient @Nullable TableReader reader,
            @Transient TableRecordMetadata metadata
    ) throws SqlException {
        // create metadata based on top-down columns that are required
        final IntList columnIndexes = new IntList();
        final IntList columnSizeShifts = new IntList();
        int readerTimestampIndex = getTimestampIndex(model, metadata);
        // Latest by on a table requires the provided timestamp column to be the designated timestamp.
        if (latestBy.size() > 0 && readerTimestampIndex != metadata.getTimestampIndex()) {
            throw SqlException.$(model.getTimestamp().position, "latest by over a table requires designated TIMESTAMP");
        }

        boolean requiresTimestamp = joinsRequiringTimestamp[model.getJoinType()];
        final GenericRecordMetadata queryMeta = buildQueryMetadata(
                model,
                executionContext,
                metadata,
                readerTimestampIndex,
                requiresTimestamp,
                columnIndexes,
                columnSizeShifts
        );

        if (reader == null) {
            // This is WAL serialisation compilation. We don't need to read data from table
            // and don't need optimisation for query validation. We do still need the validation
            // that lives inside that optimisation, though, or the WAL apply job's own compile of
            // this same SQL text raises it instead - and by then the statement is sequenced, the
            // caller has been told it succeeded, and the failure suspends the table.
            validateWalSerialisationWhereClause(model, executionContext, metadata, queryMeta);
            return new EmptyTableRecordCursorFactory(queryMeta, metadata.getTableToken(), null);
        }

        // Note: DISTINCT optimization is handled in generateSelectGroupBy, not here.
        // The optimizer rewrites DISTINCT to GROUP BY + count(*) before reaching this point.

        GenericRecordMetadata dfcFactoryMeta = GenericRecordMetadata.copyOfNew(metadata);
        final int latestByColumnCount = prepareLatestByColumnIndexes(latestBy, queryMeta);
        final TableToken tableToken = metadata.getTableToken();
        ExpressionNode withinExtracted;

        if (latestByColumnCount == 1 && !SqlUtil.containsWithin(model.getWhereClause(), sqlNodeStack)) {
            final int keyIndex = listColumnFilterA.getColumnIndexFactored(0);
            if (isSymbol(queryMeta.getColumnType(keyIndex))) {
                normaliseLatestByKeyOr(model.getWhereClause(), queryMeta, keyIndex);
            }
        }

        if (latestByColumnCount > 0 && configuration.useWithinLatestByOptimisation()) {
            withinExtracted = getWhereClauseParser().extractWithin(
                    model,
                    model.getWhereClause(),
                    queryMeta,
                    functionParser,
                    executionContext,
                    prefixes
            );

            boolean allSymbolsAreIndexed = true;
            if (prefixes.size() > 0) {
                for (int i = 0; i < latestByColumnCount; i++) {
                    int idx = listColumnFilterA.getColumnIndexFactored(i);
                    if (!isSymbol(queryMeta.getColumnType(idx)) || !queryMeta.isColumnIndexed(idx)) {
                        allSymbolsAreIndexed = false;
                    }
                }
            }

            if (allSymbolsAreIndexed) {
                model.setWhereClause(withinExtracted);
            }
        }

        int hasInterval = -1;
        RuntimeIntrinsicIntervalModel pushedIntervalModel = null;
        boolean inJoin = model.getJoinModels().size() > 0 || model.getJoinType() != IQueryModel.JOIN_NONE;
        if (inJoin) {
            pushedIntervalModel = executionContext.peekIntervalModel();
            hasInterval = executionContext.hasInterval();
        }

        ExpressionNode viewExpr = model.getViewNameExpr();
        ExpressionNode whereClause = model.getWhereClause();
        if (whereClause != null || executionContext.isOverriddenIntrinsics(reader.getTableToken()) || pushedIntervalModel != null) {
            final IntrinsicModel intrinsicModel;
            if (whereClause != null) {
                CharSequence preferredKeyColumn = null;
                if (latestByColumnCount == 1) {
                    final int latestByIndex = listColumnFilterA.getColumnIndexFactored(0);
                    if (isSymbol(queryMeta.getColumnType(latestByIndex))) {
                        preferredKeyColumn = latestBy.getQuick(0).token;
                    }
                }

                // A LATEST ON query consumes an index key column only when that key is
                // the single, symbol-typed latest-by column itself (preferredKeyColumn).
                // With no such column - a non-symbol or multi-column latest by - no
                // latest-by factory reads the key intrinsic, so suppress key extraction.
                // Otherwise the parser pulls an unrelated indexed-symbol predicate (e.g.
                // 'sym IS NOT NULL') out of the residual filter into the key intrinsic and
                // the LatestByAllFiltered/LatestByAllSymbolsFiltered path, which ignores
                // the key column, silently drops the predicate.
                final boolean isKeyColumnSuppressed = (latestByColumnCount > 0 && preferredKeyColumn == null)
                        || model == horizonJoinSlaveModel;

                intrinsicModel = getWhereClauseParser().extract(
                        model,
                        whereClause,
                        metadata,
                        preferredKeyColumn,
                        metadata.getTimestampIndex(),
                        functionParser,
                        queryMeta,
                        executionContext,
                        isKeyColumnSuppressed,
                        reader,
                        SqlHints.hasNoIndexHint(model),
                        expressionNodePool
                );
            } else {
                intrinsicModel = getWhereClauseParser().getEmpty(
                        reader.getMetadata().getTimestampType(),
                        reader.getPartitionedBy(),
                        executionContext.getCairoEngine().getConfiguration()
                );
            }

            // When we run materialized view refresh we want to restrict queries to the base table
            // to the timestamp range that is updated by the previous transactions.
            overrideWhereIntrinsics(executionContext, reader.getTableToken(), intrinsicModel, reader.getMetadata().getTimestampType());

            // TODO: In theory, we can apply similar optimizations for ASOF, SPLICE and LT joins
            if (model.getJoinType() == IQueryModel.JOIN_WINDOW && pushedIntervalModel != null) {
                WindowJoinContext windowJoinContext = model.getWindowJoinContext();
                // Two preconditions. Dynamic per-row bounds have no compile-time maximum, so they
                // cannot safely narrow the slave scan derived from the master's static intervals.
                // And RuntimeIntervalModelBuilder.merge() drops the whole merge when the master
                // model's timestamp type differs from this builder's, so converting under a
                // mismatch would compute bounds nobody consumes - and, because the per-type
                // ceilings differ, could only reject a frame the join site accepts. Apply
                // merge()'s own type precondition here and skip the block outright.
                final int slaveTimestampType = reader.getMetadata().getTimestampType();
                if (!windowJoinContext.isDynamicLo() && !windowJoinContext.isDynamicHi()
                        && ((RuntimeIntervalModel) pushedIntervalModel).getTimestampDriver().getTimestampType()
                        == slaveTimestampType) {
                    // These bounds narrow the slave scan interval, so an unchecked conversion drops
                    // rows before evaluation rather than merely widening a frame. Guard them the
                    // same way, against the timestamp the interval is expressed in.
                    long hi = windowJoinContext.getHi();
                    if (windowJoinContext.getHiExprTimeUnit() != 0) {
                        hi = WindowContextImpl.toTimestampUnits(
                                slaveTimestampType, hi, windowJoinContext.getHiExprTimeUnit(), windowJoinContext.getHiExprPos(), "end");
                    }
                    long lo;
                    if (windowJoinContext.isIncludePrevailing()) {
                        lo = Numbers.LONG_NULL;
                    } else {
                        lo = windowJoinContext.getLo();
                        if (windowJoinContext.getLoExprTimeUnit() != 0) {
                            lo = WindowContextImpl.toTimestampUnits(
                                    slaveTimestampType, lo, windowJoinContext.getLoExprTimeUnit(), windowJoinContext.getLoExprPos(), "start");
                        }
                    }
                    intrinsicModel.mergeIntervalModel((RuntimeIntervalModel) pushedIntervalModel, lo, hi);
                }
            }

            // intrinsic parser can collapse where clause when removing parts it can replace
            // need to make sure that filter is updated on the model in case it is processed up the call stack
            //
            // At this juncture filter can use used up by one of the implementations below.
            // We will clear it preemptively. If nothing picks filter up we will set model "where"
            // to the downsized filter
            model.setWhereClause(null);

            if (model == horizonJoinSlaveModel && intrinsicModel.intrinsicValue == IntrinsicModel.FALSE) {
                intrinsicModel.clearIntervalFilters();
                intrinsicModel.intrinsicValue = IntrinsicModel.UNDEFINED;
                intrinsicModel.filter = expressionNodePool.next().of(CONSTANT, "false", 0, whereClause.position);
            }

            if (intrinsicModel.intrinsicValue == IntrinsicModel.FALSE) {
                // the WHERE clause is unsatisfiable, so the result is empty; clear the latest-by nodes
                // so the later generateLatestBy() becomes a no-op
                model.getLatestBy().clear();
                // this early return skips buildIntervalModel(), which is what would otherwise transfer
                // ownership of any interval-bound functions (e.g. a runtime timestamp bound) out of the
                // builder; free them here so they are not orphaned
                intrinsicModel.clearIntervalFilters();
                return new EmptyTableRecordCursorFactory(queryMeta);
            }

            if (latestByColumnCount > 0) {
                Function filter = compileFilter(intrinsicModel, queryMeta, executionContext);
                if (filter != null && filter.isConstant() && !filter.getBool(null)) {
                    // the residual filter is a constant false, so the result is empty; clear the latest-by
                    // nodes so the later generateLatestBy() becomes a no-op
                    model.getLatestBy().clear();
                    Misc.free(filter);
                    // like the unsatisfiable-WHERE early return above, this bails out before
                    // buildIntervalModel() transfers ownership of the interval-bound functions, so free
                    // them here instead of orphaning them
                    intrinsicModel.clearIntervalFilters();
                    return new EmptyTableRecordCursorFactory(queryMeta);
                }

                // a sub-query present in the filter may have used the latest by
                // column index lists, so we need to regenerate them
                prepareLatestByColumnIndexes(latestBy, queryMeta);

                return generateLatestByTableQuery(
                        model,
                        reader,
                        queryMeta,
                        tableToken,
                        intrinsicModel,
                        filter,
                        executionContext,
                        metadata.getTimestampIndex(),
                        columnIndexes,
                        columnSizeShifts,
                        prefixes,
                        hasInterval
                );
            }

            // below code block generates index-based filter
            final boolean intervalHitsOnlyOnePartition;
            final int order = model.isForceBackwardScan() ? ORDER_DESC : ORDER_ASC;
            // Non-final: covering paths null this after handing it to the
            // covering factory, so the outer catch will not double-free it.
            PartitionFrameCursorFactory dfcFactory;

            if (intrinsicModel.hasIntervalFilters()) {
                RuntimeIntrinsicIntervalModel intervalModel = intrinsicModel.buildIntervalModel();
                if (hasInterval == 0) {
                    executionContext.popIntervalModel();
                    executionContext.pushIntervalModel(intervalModel);
                }
                dfcFactory = new IntervalPartitionFrameCursorFactory(
                        tableToken,
                        model.getMetadataVersion(),
                        intervalModel,
                        LegacyRuntimeArguments.tableDescriptor(dfcFactoryMeta),
                        order,
                        viewRead(viewExpr),
                        model.isUpdate()
                );
                intervalHitsOnlyOnePartition = intervalModel.allIntervalsHitOnePartition();
            } else {
                dfcFactory = new FullPartitionFrameCursorFactory(
                        tableToken,
                        model.getMetadataVersion(),
                        LegacyRuntimeArguments.tableDescriptor(dfcFactoryMeta),
                        order,
                        viewRead(viewExpr),
                        model.isUpdate()
                );
                intervalHitsOnlyOnePartition = reader.getPartitionedBy() == PartitionBy.NONE;
            }

            try {
                configureParquetRowGroupPruning(dfcFactory, intrinsicModel.filter, reader, executionContext);

                if (intrinsicModel.keyColumn != null) {
                    // existence of column would have been already validated
                    final int keyColumnIndex = SqlUtil.getColumnIndexQuiet(queryMeta, intrinsicModel.keyColumn);
                    final int nKeyValues = intrinsicModel.keyValueFuncs.size();
                    final int nKeyExcludedValues = intrinsicModel.keyExcludedValueFuncs.size();

                    if (intrinsicModel.keySubQuery != null) {
                        RecordCursorFactory rcf = null;
                        final Record.CharSequenceFunction func;
                        Function filter = null;
                        try {
                            rcf = generateKeySubQuery(intrinsicModel, executionContext);
                            func = validateSubQueryColumnAndGetGetter(intrinsicModel, rcf.getMetadata());
                            filter = compileFilter(intrinsicModel, queryMeta, executionContext);
                            if (filter != null && filter.isConstant() && !filter.getBool(null)) {
                                Misc.free(filter);
                                filter = null;
                                Misc.free(rcf);
                                rcf = null;
                                Misc.free(dfcFactory);
                                dfcFactory = null;
                                return new EmptyTableRecordCursorFactory(queryMeta);
                            }
                        } catch (Throwable th) {
                            Misc.free(filter, th);
                            Misc.free(rcf, th);
                            throw th;
                        }

                        final PartitionFrameCursorFactory adoptedDfc = dfcFactory;
                        dfcFactory = null;
                        return new FilterOnSubQueryRecordCursorFactory(
                                configuration,
                                queryMeta,
                                adoptedDfc,
                                rcf,
                                keyColumnIndex,
                                filter,
                                func,
                                columnIndexes,
                                columnSizeShifts
                        );
                    }
                    assert nKeyValues > 0 || nKeyExcludedValues > 0;

                    boolean orderByKeyColumn = false;
                    int indexDirection = IndexReader.DIR_FORWARD;
                    // Skip the order-by-key-column shortcut when an outer time-series join
                    // needs the master in timestamp order. Honoring the order-by advice would
                    // strip the timestamp index and let a sym-ordered cursor feed a SPLICE/ASOF
                    // /LT/WINDOW merge that assumes ts order.
                    if (intervalHitsOnlyOnePartition && !executionContext.isTimestampRequired()) {
                        final ObjList<ExpressionNode> orderByAdvice = model.getOrderByAdvice();
                        final int orderByAdviceSize = orderByAdvice.size();
                        if (orderByAdviceSize > 0 && orderByAdviceSize < 3) {
                            guardAgainstDotsInOrderByAdvice(model);
                            // todo: when order by coincides with keyColumn and there is index we can incorporate
                            //    ordering in the code that returns rows from index rather than having an
                            //    "overhead" order by implementation, which would be trying to oder already ordered symbols
                            if (Chars.equals(orderByAdvice.getQuick(0).token, intrinsicModel.keyColumn)) {
                                queryMeta.setTimestampIndex(-1);
                                // A second ORDER BY term is honoured only when it asks for the direction the page
                                // frames already arrive in. On this branch the first advice term is the key column,
                                // so SqlOptimiser leaves isForceBackwardScan() false and the frames ascend; an index
                                // cursor, however, is re-opened per frame, so a backward walk produces one descending
                                // run PER FRAME inside an ascending frame sequence.
                                orderByKeyColumn = orderByAdviceSize == 1
                                        || (Chars.equals(orderByAdvice.getQuick(1).token, model.getTimestamp().token)
                                        && getOrderByDirectionOrDefault(model, 1) == IQueryModel.ORDER_DIRECTION_ASCENDING);
                            }
                        }
                    }
                    boolean orderByTimestamp = false;
                    // we can use skip sorting by timestamp if we:
                    // - query index with a single value or
                    // - query index with multiple values but use table order with forward scan (heap row cursor factory doesn't support backward scan)
                    // it doesn't matter if we hit one or more partitions
                    if (!orderByKeyColumn && isOrderByDesignatedTimestampOnly(model)) {
                        int orderByDirection = getOrderByDirectionOrDefault(model, 0);
                        if (nKeyValues == 1 || (nKeyValues > 1 && orderByDirection == IQueryModel.ORDER_DIRECTION_ASCENDING)) {
                            orderByTimestamp = true;

                            if (orderByDirection == IQueryModel.ORDER_DIRECTION_DESCENDING) {
                                indexDirection = IndexReader.DIR_BACKWARD;
                            }
                        } else if (nKeyExcludedValues > 0 && orderByDirection == IQueryModel.ORDER_DIRECTION_ASCENDING) {
                            orderByTimestamp = true;
                        }
                    }

                    if (nKeyExcludedValues == 0) {
                        Function filter = compileFilter(intrinsicModel, queryMeta, executionContext);
                        if (filter != null && filter.isConstant()) {
                            try {
                                if (!filter.getBool(null)) {
                                    Misc.free(dfcFactory);
                                    return new EmptyTableRecordCursorFactory(queryMeta);
                                }
                            } finally {
                                filter = Misc.free(filter);
                            }
                        }

                        if (nKeyValues == 1) {
                            final RowCursorFactory rcf;
                            Function symbolFunc = intrinsicModel.keyValueFuncs.get(0);
                            try {
                                if (!SqlHints.hasNoCoveringHint(model) && !model.isUpdate() && executionContext.isCoveringIndexEnabled()) {
                                    int keyReaderColIdx = columnIndexes.getQuick(keyColumnIndex);
                                    int[] coveringMapping = buildCoveringIndexMapping(
                                            reader, keyReaderColIdx, columnIndexes, queryMeta
                                    );
                                    if (coveringMapping != null) {
                                        // A NULL key over a partition that carries a column top has no
                                        // posting, so no sidecar entry to decode. Whether any partition
                                        // carries one is runtime state (_cv changes without a
                                        // metadata-version bump, so a cached plan cannot rely on what we
                                        // see here), but whether the key CAN be null is a property of the
                                        // SQL: a literal null resolves to VALUE_IS_NULL right here, and a
                                        // runtime constant is unknown until it is bound. Build the plain
                                        // plan for those two and let the factory choose per open.
                                        final PartitionFrameCursorFactory sharedDfc = dfcFactory;
                                        final Function sharedKeyFunc = symbolFunc;
                                        // The backup, and the covering factory after it, own them from the
                                        // call on, freeing them on their own failure; clear the references the
                                        // outer catch and the finally would otherwise free a second time.
                                        dfcFactory = null;
                                        symbolFunc = null;
                                        RecordCursorFactory backup = null;
                                        if (isBackupNeeded(sharedKeyFunc, model)) {
                                            backup = buildSingleSymbolIndexScan(
                                                    configuration, queryMeta, sharedDfc, keyColumnIndex,
                                                    sharedKeyFunc, indexDirection,
                                                    orderByKeyColumn || orderByTimestamp, columnIndexes,
                                                    columnSizeShifts, supportsRandomAccess);
                                        }
                                        final CoveringIndexRecordCursorFactory coveringFactory = new CoveringIndexRecordCursorFactory(
                                                queryMeta,
                                                sharedDfc,
                                                keyReaderColIdx,
                                                sharedKeyFunc,
                                                columnIndexes,
                                                coveringMapping,
                                                null,
                                                false,
                                                null,
                                                null,
                                                backup,
                                                backup == null && canKeyBeNull(sharedKeyFunc)
                                        );
                                        if (filter != null) {
                                            return wrapCoveringWithFilter(coveringFactory, filter, intrinsicModel.filter, queryMeta, model, executionContext);
                                        }
                                        return coveringFactory;
                                    }
                                }

                                if (filter == null) {
                                    rcf = new DeferredSymbolIndexRowCursorFactory(
                                            keyColumnIndex,
                                            symbolFunc,
                                            indexDirection
                                    );
                                } else {
                                    rcf = new DeferredSymbolIndexFilteredRowCursorFactory(
                                            keyColumnIndex,
                                            symbolFunc,
                                            filter,
                                            indexDirection
                                    );
                                }

                                // The factory owns the frames and the row cursor factory, which owns the key, from
                                // the call on, freeing them on its own failure; clear the references the outer catch
                                // and the finally would otherwise free a second time.
                                final PartitionFrameCursorFactory adoptedFrameFactory = dfcFactory;
                                final Function adoptedSymbolFunc = symbolFunc;
                                dfcFactory = null;
                                symbolFunc = null;
                                if (filter == null) {
                                    // This special case factory can later be disassembled to framing and index
                                    // cursors in SAMPLE BY processing
                                    return new DeferredSingleSymbolFilterPageFrameRecordCursorFactory(
                                            configuration,
                                            keyColumnIndex,
                                            adoptedSymbolFunc,
                                            rcf,
                                            queryMeta,
                                            adoptedFrameFactory,
                                            orderByKeyColumn || orderByTimestamp,
                                            columnIndexes,
                                            columnSizeShifts,
                                            supportsRandomAccess
                                    );
                                }
                                return new PageFrameRecordCursorFactory(
                                        configuration,
                                        queryMeta,
                                        adoptedFrameFactory,
                                        rcf,
                                        orderByKeyColumn || orderByTimestamp,
                                        filter,
                                        false,
                                        columnIndexes,
                                        columnSizeShifts,
                                        supportsRandomAccess,
                                        false,
                                        false
                                );
                            } finally {
                                Misc.free(symbolFunc);
                            }
                        }

                        // Check if covering index can serve IN-list queries
                        if (!orderByKeyColumn && !SqlHints.hasNoCoveringHint(model) && !model.isUpdate() && executionContext.isCoveringIndexEnabled()) {
                            int keyReaderColIdx = columnIndexes.getQuick(keyColumnIndex);
                            int[] coveringMapping = buildCoveringIndexMapping(
                                    reader, keyReaderColIdx, columnIndexes, queryMeta
                            );
                            if (coveringMapping != null) {
                                // See the single-key site above. Any element of the list that is a
                                // literal null, or whose value is not known until it is bound, can
                                // make this scan ask for the NULL key.
                                final PartitionFrameCursorFactory sharedDfc = dfcFactory;
                                RecordCursorFactory backup = null;
                                if (isBackupNeededForList(intrinsicModel.keyValueFuncs, model)) {
                                    backup = new FilterOnValuesRecordCursorFactory(
                                            configuration,
                                            queryMeta,
                                            sharedDfc,
                                            intrinsicModel.keyValueFuncs,
                                            keyColumnIndex,
                                            null, // the filter stays with the wrapper above us
                                            model.getOrderByAdviceMnemonic(),
                                            orderByKeyColumn,
                                            orderByTimestamp,
                                            getOrderByDirectionOrDefault(model, 0),
                                            indexDirection,
                                            columnIndexes,
                                            columnSizeShifts
                                    );
                                }
                                // The covering factory owns the frames, or the backup that owns them, from
                                // the call on, freeing them on its own failure; clear the reference the outer
                                // catch would otherwise free a second time.
                                final boolean isAnyKeyNullable = backup == null && canAnyKeyBeNull(intrinsicModel.keyValueFuncs);
                                dfcFactory = null;
                                final CoveringIndexRecordCursorFactory coveringFactory = new CoveringIndexRecordCursorFactory(
                                        queryMeta,
                                        sharedDfc,
                                        keyReaderColIdx,
                                        null,
                                        columnIndexes,
                                        coveringMapping,
                                        intrinsicModel.keyValueFuncs,
                                        false,
                                        null,
                                        null,
                                        backup,
                                        isAnyKeyNullable
                                );
                                if (filter != null) {
                                    return wrapCoveringWithFilter(coveringFactory, filter, intrinsicModel.filter, queryMeta, model, executionContext);
                                }
                                return coveringFactory;
                            }
                        }

                        if (orderByKeyColumn) {
                            queryMeta.setTimestampIndex(-1);
                        }

                        return new FilterOnValuesRecordCursorFactory(
                                configuration,
                                queryMeta,
                                dfcFactory,
                                intrinsicModel.keyValueFuncs,
                                keyColumnIndex,
                                filter,
                                model.getOrderByAdviceMnemonic(),
                                orderByKeyColumn,
                                orderByTimestamp,
                                getOrderByDirectionOrDefault(model, 0),
                                indexDirection,
                                columnIndexes,
                                columnSizeShifts
                        );
                    } else if (nKeyExcludedValues > 0) {
                        if (reader.getSymbolMapReader(columnIndexes.getQuick(keyColumnIndex)).getSymbolCount() < configuration.getMaxSymbolNotEqualsCount()) {
                            Function filter = compileFilter(intrinsicModel, queryMeta, executionContext);
                            if (filter != null && filter.isConstant()) {
                                try {
                                    if (!filter.getBool(null)) {
                                        Misc.free(dfcFactory);
                                        return new EmptyTableRecordCursorFactory(queryMeta);
                                    }
                                } finally {
                                    filter = Misc.free(filter);
                                }
                            }

                            return new FilterOnExcludedValuesRecordCursorFactory(
                                    configuration,
                                    queryMeta,
                                    dfcFactory,
                                    intrinsicModel.keyExcludedValueFuncs,
                                    keyColumnIndex,
                                    filter,
                                    model.getOrderByAdviceMnemonic(),
                                    orderByKeyColumn,
                                    orderByTimestamp,
                                    getOrderByDirectionOrDefault(model, 0),
                                    indexDirection,
                                    columnIndexes,
                                    columnSizeShifts,
                                    configuration.getMaxSymbolNotEqualsCount()
                            );
                        } else if (intrinsicModel.keyExcludedNodes.size() > 0) {
                            // restore filter
                            ExpressionNode root = intrinsicModel.keyExcludedNodes.getQuick(0);

                            for (int i = 1, n = intrinsicModel.keyExcludedNodes.size(); i < n; i++) {
                                ExpressionNode expression = intrinsicModel.keyExcludedNodes.getQuick(i);

                                OperatorExpression andOp = OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition("and");
                                ExpressionNode newRoot = expressionNodePool.next().of(OPERATION, andOp.operator.token, andOp.precedence, 0);
                                newRoot.paramCount = 2;
                                newRoot.lhs = expression;
                                newRoot.rhs = root;

                                root = newRoot;
                            }

                            if (intrinsicModel.filter == null) {
                                intrinsicModel.filter = root;
                            } else {
                                OperatorExpression andOp = OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition("and");
                                ExpressionNode filter = expressionNodePool.next().of(OPERATION, andOp.operator.token, andOp.precedence, 0);
                                filter.paramCount = 2;
                                filter.lhs = intrinsicModel.filter;
                                filter.rhs = root;
                                intrinsicModel.filter = filter;
                            }
                        }
                    }
                }

                // Index fast path for a positive LIKE/ILIKE/regex on an indexed static-symbol column.
                // Fires only when no discrete key column ('='/'IN') was lifted (so this does not compete
                // with the keyColumn branch above), the feature is enabled, not opted out, and not an UPDATE.
                // no_index(t) is the documented escape hatch that forces a full scan, so it suppresses this
                // route as well; every other index decision in this file consults it too.
                //
                // A live view base SELECT is excluded for the same reason WhereClauseParser suppresses
                // indexed-symbol key extraction for one: the incremental refresh drives the compiled plan
                // itself, and it only knows the plain filter-over-full-scan shape. The adaptive factory
                // breaks that plan twice over - LiveViewCompiledPlan reaches its scan delegate's leaf,
                // whose partition frames come from a NonOwningPartitionFrameCursorFactory rather than a
                // full scan, so the O3 replay's getCursorInTimestampRange() rejects it; and the residual
                // filter the WAL-segment path applies is the factory's PreparedSymbolPatternFilter, whose
                // matched-key set only the factory's own prepare() builds. Both faults land after CREATE,
                // at refresh, where they exhaust the flush retry budget and invalidate the view.
                if (intrinsicModel.keyColumn == null
                        && intrinsicModel.filter != null
                        && intrinsicModel.keySubQuery == null
                        && model != horizonJoinSlaveModel
                        && configuration.isSymbolPatternIndexEnabled()
                        && !SqlHints.hasNoSymbolPatternIndexHint(model)
                        && !SqlHints.hasNoIndexHint(model)
                        && !model.isUpdate()
                        && !executionContext.isLiveViewCompile()) {
                    final RecordCursorFactory f;
                    try {
                        f = tryGenerateSymbolPatternIndex(
                                model, executionContext, intrinsicModel, reader, queryMeta, dfcFactory,
                                columnIndexes, columnSizeShifts
                        );
                    } catch (Throwable th) {
                        // tryGenerateSymbolPatternIndex frees dfcFactory EXACTLY ONCE on any throw; null the
                        // caller's reference so the outer catch (Misc.free(dfcFactory)) cannot re-free it.
                        dfcFactory = null;
                        throw th;
                    }
                    if (f != null) {
                        dfcFactory = null; // ownership transferred to f
                        return f;
                    }
                }

                // Removed: the SortedSymbolIndex fast path for "ORDER BY sym" and
                // "ORDER BY sym, ts" over an interval that floored to one calendar partition. It
                // compiled to SortedSymbolIndexRecordCursorFactory, which claimed
                // followedOrderByAdvice() unconditionally, so generateOrderBy() planned no
                // corrective Sort above it.
                //
                // What it got wrong: the row cursor walked the sorted symbol key list INSIDE one
                // page frame and restarted at key 0 for the next frame, while
                // PageFrameRecordCursorImpl drives page frames in the outer loop. The output was a
                // concatenation of per-frame symbol-ordered runs - k1,k2,k1,k2 - not a globally
                // ordered result, and with a LIMIT on top it returned the wrong ROWS rather than
                // merely the wrong order.
                //
                // Any of these cuts one partition into several page frames, and none of them is
                // visible to the compiler: the page-frame row limit
                // (min(cairo.sql.page.frame.max.rows, max(min.rows, rows / workers)), stock max
                // 1,000,000), a column top left by ALTER TABLE ADD COLUMN, one frame per parquet
                // row group (cairo.partition.encoder.parquet.row.group.size, stock 100,000), an O3
                // partition split, and the pieces of a composite partition.
                //
                // No compile-time predicate is sound. The gate was intervalHitsOnlyOnePartition, a
                // calendar-floor test (RuntimeIntervalModel.allIntervalsHitOnePartition): one
                // calendar day can hold several physical partitions, and the frame count is a
                // RUNTIME property of the data while the claim is consumed at COMPILE time and the
                // plan is cached - a table at 999,000 rows compiles to "one frame" and is wrong
                // after the next commit.
                //
                // The same reasoning withdrew two neighbouring claims. FilterOnValues and
                // FilterOnExcludedValues no longer claim the advice for the key-column case: their
                // SequentialRowCursorFactory restarts its per-key drain on every frame the same
                // way. The single-key scan no longer claims "ORDER BY key, ts DESC", which asked
                // for a backward index walk inside frames that still arrive in ascending order;
                // "ORDER BY key" alone stays sound because the key column is constant across the
                // result, and "ORDER BY key, ts ASC" stays sound because a forward index walk
                // inside ascending frames is globally ascending. The orderByTimestamp claim also
                // survives: it forces HeapRowCursorFactory, which emits the smallest row id first
                // within a frame, frames arrive in timestamp order, and the descending form is
                // admitted only for a single key value.
                //
                // The branch also carried the only guardAgainstDotsInOrderByAdvice() call on the
                // intrinsicModel.keyColumn == null path, so a table-prefixed order-by advice now
                // compiles to scan plus sort here instead of raising "cannot use table-prefixed
                // names in order by"; the surviving call guards the keyColumn != null path.
                //
                // Two designs can bring the optimisation back:
                // (a) key-major traversal in a dedicated cursor: for each sorted symbol key walk
                //     every page frame, instead of for each frame walk every key. Frames are
                //     enumerated once into PageFrameAddressCache and revisited through
                //     PageFrameMemoryPool.navigateTo(); the index cursor bounds come from
                //     PageFrame.getIndexRowLo() / getIndexRowHi(), which already carry the
                //     composite piece shift. Such a cursor must pin ParquetDecodeHint.SCATTERED,
                //     as LatestByLightRecordCursorFactory does, or the parquet decode cache
                //     thrashes at four buffers.
                // (b) decide per open rather than at compile time: build the fast factory and a
                //     sorted backup, and choose when the cursor opens and the frame geometry is
                //     knowable. CoveringIndexRecordCursorFactory already works this way - it asks
                //     ScannedColumnTopProbe.hasAnyColumnTop() inside getCursor() and delegates to
                //     its backup factory - precisely because the answer changes after compilation.

                final RowCursorFactory rowFactory = new PageFrameRowCursorFactory(model.isForceBackwardScan() ? ORDER_DESC : ORDER_ASC);

                model.setWhereClause(intrinsicModel.filter);
                final boolean isTimeFrameSupported = PageFrameRecordCursorFactory.isTimeFrameScan(queryMeta, dfcFactory, rowFactory, true, columnIndexes, supportsRandomAccess, null);
                // the factory owns the frames from the call on, freeing them on its own failure
                final PartitionFrameCursorFactory adoptedFrameFactory = dfcFactory;
                dfcFactory = null;
                return new PageFrameRecordCursorFactory(
                        configuration,
                        queryMeta,
                        adoptedFrameFactory,
                        rowFactory,
                        false,
                        null,
                        true,
                        columnIndexes,
                        columnSizeShifts,
                        supportsRandomAccess,
                        isTimeFrameSupported,
                        false
                );
            } catch (Throwable e) {
                Misc.free(dfcFactory);
                throw e;
            }
        }

        // no where clause
        if (latestByColumnCount == 0) {
            // construct new metadata, which is a copy of what we constructed just above, but
            // in the interest of isolating problems we will only affect this factory

            final int order = model.isForceBackwardScan() ? ORDER_DESC : ORDER_ASC;

            PartitionFrameCursorFactory cursorFactory = new FullPartitionFrameCursorFactory(
                    tableToken,
                    model.getMetadataVersion(),
                    LegacyRuntimeArguments.tableDescriptor(dfcFactoryMeta),
                    order,
                    viewRead(viewExpr),
                    model.isUpdate()
            );
            RowCursorFactory rowCursorFactory = new PageFrameRowCursorFactory(order);

            return new PageFrameRecordCursorFactory(
                    configuration,
                    queryMeta,
                    cursorFactory,
                    rowCursorFactory,
                    model.isOrderDescendingByDesignatedTimestampOnly(),
                    null,
                    true,
                    columnIndexes,
                    columnSizeShifts,
                    supportsRandomAccess,
                    PageFrameRecordCursorFactory.isTimeFrameScan(queryMeta, cursorFactory, rowCursorFactory, true, columnIndexes, supportsRandomAccess, null),
                    false
            );
        }

        // 'latest by' clause takes over the latest by nodes, so that the later generateLatestBy() is no-op
        model.getLatestBy().clear();

        // listColumnFilterA = latest by column indexes
        if (latestByColumnCount == 1) {
            int latestByColumnIndex = listColumnFilterA.getColumnIndexFactored(0);
            if (queryMeta.getColumnIndexType(latestByColumnIndex) == IndexType.BITMAP
                    && !SqlHints.hasNoIndexHint(model)) {
                return new LatestByAllIndexedRecordCursorFactory(
                        executionContext.getCairoEngine(),
                        configuration,
                        queryMeta,
                        new FullPartitionFrameCursorFactory(
                                tableToken,
                                model.getMetadataVersion(),
                                LegacyRuntimeArguments.tableDescriptor(dfcFactoryMeta),
                                ORDER_DESC,
                                viewRead(viewExpr),
                                model.isUpdate()
                        ),
                        listColumnFilterA.getColumnIndexFactored(0),
                        columnIndexes,
                        columnSizeShifts,
                        prefixes
                );
            }

            if (isSymbol(queryMeta.getColumnType(latestByColumnIndex))
                    && queryMeta.isSymbolTableStatic(latestByColumnIndex)) {
                // we have "latest by" symbol column values, but no index
                return new LatestByDeferredListValuesFilteredRecordCursorFactory(
                        configuration,
                        queryMeta,
                        new FullPartitionFrameCursorFactory(tableToken,
                                model.getMetadataVersion(),
                                LegacyRuntimeArguments.tableDescriptor(dfcFactoryMeta),
                                ORDER_DESC,
                                viewRead(viewExpr),
                                model.isUpdate()
                        ),
                        latestByColumnIndex,
                        null,
                        columnIndexes,
                        columnSizeShifts
                );
            }
        }

        boolean symbolKeysOnly = true;
        for (int i = 0, n = keyTypes.getColumnCount(); i < n; i++) {
            symbolKeysOnly &= isSymbol(keyTypes.getColumnType(i));
        }
        if (symbolKeysOnly) {
            IntList partitionByColumnIndexes = new IntList(listColumnFilterA.size());
            for (int i = 0, n = listColumnFilterA.size(); i < n; i++) {
                partitionByColumnIndexes.add(listColumnFilterA.getColumnIndexFactored(i));
            }
            return new LatestByAllSymbolsFilteredRecordCursorFactory(
                    configuration,
                    queryMeta,
                    new FullPartitionFrameCursorFactory(
                            tableToken,
                            model.getMetadataVersion(),
                            LegacyRuntimeArguments.tableDescriptor(dfcFactoryMeta),
                            ORDER_DESC,
                            viewRead(viewExpr),
                            model.isUpdate()
                    ),
                    partitionByColumnIndexes,
                    null,
                    null,
                    columnIndexes,
                    columnSizeShifts
            );
        }

        return new LatestByAllFilteredRecordCursorFactory(
                configuration,
                queryMeta,
                new FullPartitionFrameCursorFactory(
                        tableToken,
                        model.getMetadataVersion(),
                        LegacyRuntimeArguments.tableDescriptor(dfcFactoryMeta),
                        ORDER_DESC,
                        viewRead(viewExpr),
                        model.isUpdate()
                ),
                RecordSinkFactory.getInstance(configuration, asm, queryMeta, listColumnFilterA),
                keyTypes,
                null,
                columnIndexes,
                columnSizeShifts
        );
    }

    private RecordCursorFactory generateUnionAllFactory(
            IQueryModel model,
            SqlExecutionContext executionContext,
            RecordCursorFactory factoryA,
            RecordCursorFactory factoryB,
            ObjList<Function> castFunctionsA,
            ObjList<Function> castFunctionsB,
            RecordMetadata unionMetadata,
            @Nullable IntList symbolUnionColumns
    ) throws SqlException {
        final RecordCursorFactory unionFactory = new UnionAllRecordCursorFactory(
                unionMetadata,
                factoryA,
                factoryB,
                castFunctionsA,
                castFunctionsB
        );

        if (model.getUnionModel().getUnionModel() != null) {
            return generateSetFactory(model.getUnionModel(), unionFactory, executionContext, symbolUnionColumns);
        }
        return maybeResymboliseUnion(unionFactory, symbolUnionColumns);
    }

    private RecordCursorFactory generateUnionFactory(
            IQueryModel model,
            SqlExecutionContext executionContext,
            RecordCursorFactory factoryA,
            RecordCursorFactory factoryB,
            ObjList<Function> castFunctionsA,
            ObjList<Function> castFunctionsB,
            RecordMetadata unionMetadata,
            SetRecordCursorFactoryConstructor constructor,
            @Nullable IntList symbolUnionColumns
    ) throws SqlException {
        writeSymbolAsString.clear();
        valueTypes.clear();
        // Remap symbol columns to string type since that's how recordSink copies them.
        keyTypes.clear();
        for (int i = 0, n = unionMetadata.getColumnCount(); i < n; i++) {
            final int columnType = unionMetadata.getColumnType(i);
            if (isSymbol(columnType)) {
                keyTypes.add(STRING);
                writeSymbolAsString.set(i);
            } else {
                keyTypes.add(columnType);
            }
        }

        entityColumnFilter.of(factoryA.getMetadata().getColumnCount());
        final RecordSink recordSink = RecordSinkFactory.getInstance(
                configuration,
                asm,
                unionMetadata,
                entityColumnFilter,
                writeSymbolAsString
        );

        RecordCursorFactory unionFactory = constructor.create(
                configuration,
                unionMetadata,
                factoryA,
                factoryB,
                castFunctionsA,
                castFunctionsB,
                recordSink,
                keyTypes,
                valueTypes
        );

        if (model.getUnionModel().getUnionModel() != null) {
            return generateSetFactory(model.getUnionModel(), unionFactory, executionContext, symbolUnionColumns);
        }
        return maybeResymboliseUnion(unionFactory, symbolUnionColumns);
    }

    // Casts back to SYMBOL every union result column that was SYMBOL on all branches (tracked in
    // symbolUnionColumns) and that the chain downcast to STRING (see getUnionCastType). The cast
    // sits outside the union, so it builds one dictionary over the merged stream instead of trying
    // to reconcile the per-branch dictionaries the wire cannot merge. It reuses only the column
    // resolution of generateSelectVirtualWithSubQuery - functions resolve references through
    // priorityMetadata, base column i mapping to i + reservedSlots - and deliberately skips that
    // method's model-driven work (timestamp propagation, memoization, constant folding, update
    // typing), because a union result carries no model, no designated timestamp and no update target.
    // Columns that are not re-symbolised pass through unchanged; maybeResymboliseUnion returns the
    // union factory as-is when there is nothing to re-symbolise.
    private RecordCursorFactory maybeResymboliseUnion(
            RecordCursorFactory unionFactory,
            @Nullable IntList symbolUnionColumns
    ) throws SqlException {
        if (symbolUnionColumns == null || symbolUnionColumns.size() == 0) {
            return unionFactory;
        }
        final RecordMetadata baseMetadata = unionFactory.getMetadata();
        final int columnCount = baseMetadata.getColumnCount();
        // Own unionFactory from here on: the guard assert and the metadata/list allocations below can
        // all throw (an OutOfMemoryError, say), and for a distinct UNION unionFactory already holds a
        // native OrderedMap, so the catch must free it on every failure path, not just a build-loop throw.
        ObjList<Function> functions = null;
        try {
            if (unionSymbolProjectionTestHook != null) {
                unionSymbolProjectionTestHook.onProjectionConstruction();
            }
            // The re-symbolising CastStrToSymbol function builds its dictionary lazily and is not
            // thread-safe (Func.isThreadSafe() == false). That is safe only because a union base is
            // serial: it supports neither page frames, filter stealing nor time frames, so no parallel
            // operator (async filter, parallel GROUP BY) ever clones or snapshots this projection.
            // Enforce the invariant unconditionally rather than with an assert: not every launcher
            // or embedding enables assertions, and a future page-frame-capable union must fail
            // loudly instead of shipping a stale, empty dictionary snapshot to a worker.
            if (unionFactory.supportsPageFrameCursor()
                    || LegacyRecordCursorFactory.supportsFilterStealing(unionFactory)
                    || unionFactory.supportsTimeFrameCursor()) {
                throw CairoException.critical(0).put("union symbol projection requires a serial base cursor");
            }
            final GenericRecordMetadata virtualMetadata = new GenericRecordMetadata();
            final IntList columnToFunctionIndex = new IntList(columnCount);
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
                    // Register baseColumn before wrapping it: the hook and wrapper construction can
                    // throw, and the catch can only free objects already owned by this list. Once the
                    // symbol function is built it owns baseColumn, so replace the slot to avoid a
                    // double close. Only symbol columns enter this list; all other getters delegate
                    // directly to the union record in UnionSymbolCastRecordCursorFactory.
                    final int functionIndex = functions.size();
                    Function baseColumn = new StrColumn(i);
                    functions.add(baseColumn);
                    if (unionSymbolProjectionTestHook != null) {
                        baseColumn = unionSymbolProjectionTestHook.wrapFunction(
                                baseColumn,
                                UnionSymbolProjectionTestHook.BASE_COLUMN
                        );
                        functions.setQuick(functionIndex, baseColumn);
                        unionSymbolProjectionTestHook.onFunctionRegistered(UnionSymbolProjectionTestHook.BASE_COLUMN);
                    }
                    Function function = new CastStrToSymbolFunctionFactory.Func(baseColumn);
                    functions.setQuick(functionIndex, function);
                    if (unionSymbolProjectionTestHook != null) {
                        function = unionSymbolProjectionTestHook.wrapFunction(
                                function,
                                UnionSymbolProjectionTestHook.SYMBOL_FUNCTION
                        );
                        functions.setQuick(functionIndex, function);
                    }
                    if (unionSymbolProjectionTestHook != null) {
                        unionSymbolProjectionTestHook.onFunctionRegistered(UnionSymbolProjectionTestHook.SYMBOL_FUNCTION);
                    }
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
            final RecordCursorFactory unionBase = unionFactory;
            final ObjList<Function> castFunctions = functions;
            unionFactory = null;
            functions = null;
            return new UnionSymbolCastRecordCursorFactory(
                    virtualMetadata,
                    unionBase,
                    columnToFunctionIndex,
                    castFunctions
            );
        } catch (Throwable e) {
            Misc.freeObjList(functions, e);
            Misc.free(unionFactory, e);
            throw e;
        }
    }

    @TestOnly
    public interface UnionSymbolProjectionTestHook {
        int BASE_COLUMN = 0;
        int SYMBOL_FUNCTION = 1;
        int PROJECTION = 2;

        void onFunctionRegistered(int functionKind) throws SqlException;

        void onProjectionConstruction() throws SqlException;

        Function wrapFunction(Function function, int functionKind);
    }

    private RecordCursorFactory generateUnnest(
            RecordCursorFactory masterFactory,
            CharSequence masterAlias,
            IQueryModel unnestModel,
            SqlExecutionContext executionContext
    ) throws SqlException {
        JoinRecordMetadata parserMetadata = null;
        JoinRecordMetadata outputMetadata = null;
        ObjList<Function> functions = null;
        ObjList<UnnestSource> sources = null;
        try {
            final ObjList<ExpressionNode> unnestExprs =
                    unnestModel.getUnnestExpressions();
            final ObjList<CharSequence> columnAliases =
                    unnestModel.getUnnestColumnAliases();
            final boolean hasOrdinality = unnestModel.isUnnestOrdinality();
            final boolean isStandalone = unnestModel.isStandaloneUnnest();
            final int exprCount = unnestExprs.size();
            final RecordMetadata masterMetadata = masterFactory.getMetadata();
            final int masterColumnCount = masterMetadata.getColumnCount();
            final CharSequence unnestAlias = unnestModel.getName();
            final int totalOutputCols = unnestModel.getUnnestOutputColumnCount();
            final int totalUnnestColumns = totalOutputCols + (hasOrdinality ? 1 : 0);

            // For standalone UNNEST, the base is a synthetic
            // long_sequence(1) whose columns we exclude from output.
            final int columnSplit = isStandalone ? 0 : masterColumnCount;

            // Build JoinRecordMetadata with master columns first so
            // the function parser can resolve table-qualified
            // references like t.arr against the master alias.
            parserMetadata = new LegacyJoinRecordMetadata(
                    configuration,
                    masterColumnCount + totalUnnestColumns
            );
            parserMetadata.copyColumnMetadataFrom(masterAlias, masterMetadata);

            functions = new ObjList<>(exprCount);
            sources = new ObjList<>(exprCount);

            // Build output metadata separately from the
            // parser metadata to avoid leaking UNNEST columns
            // into subsequent parseFunction() calls.
            outputMetadata =
                    new LegacyJoinRecordMetadata(
                            configuration,
                            isStandalone
                                    ? totalUnnestColumns
                                    : masterColumnCount
                                      + totalUnnestColumns
                    );
            if (!isStandalone) {
                outputMetadata.copyColumnMetadataFrom(
                        masterAlias, masterMetadata
                );
            }

            ObjList<CharSequence> columnNames = new ObjList<>(totalUnnestColumns);
            int aliasIdx = 0;

            // Compile each UNNEST expression and build
            // source + metadata entries.
            for (int i = 0; i < exprCount; i++) {
                Function f = functionParser.parseFunction(
                        unnestExprs.getQuick(i),
                        parserMetadata,
                        executionContext
                );
                functions.add(f);

                if (unnestModel.isUnnestJsonSource(i)) {
                    // JSON source: VARCHAR input, N output
                    // columns from COLUMNS declaration
                    int fType = f.getType();
                    if (ColumnType.tagOf(fType)
                            != ColumnType.VARCHAR) {
                        throw SqlException
                                .$(unnestExprs.getQuick(i)
                                                .position,
                                        "VARCHAR expected for "
                                                + "JSON UNNEST")
                                .put(", got ")
                                .put(ColumnType.nameOf(fType));
                    }
                    ObjList<CharSequence> jsonColNames =
                            unnestModel
                                    .getUnnestJsonColumnNames()
                                    .getQuick(i);
                    IntList jsonColTypes =
                            unnestModel
                                    .getUnnestJsonColumnTypes()
                                    .getQuick(i);
                    sources.add(new JsonUnnestSource(f, jsonColNames, jsonColTypes, configuration.getJsonUnnestMaxValueSize()));
                    for (int j = 0, jn = jsonColNames.size();
                         j < jn; j++) {
                        CharSequence colName;
                        if (aliasIdx < columnAliases.size()) {
                            colName = columnAliases
                                    .getQuick(aliasIdx);
                        } else {
                            colName = jsonColNames.getQuick(j);
                        }
                        columnNames.add(colName);
                        outputMetadata.add(
                                unnestAlias, colName,
                                jsonColTypes.getQuick(j),
                                IndexType.NONE, 0, false, null
                        );
                        aliasIdx++;
                    }
                } else {
                    // Array source: array input, 1 output
                    int fType = f.getType();
                    if (!ColumnType.isArray(fType)) {
                        throw SqlException
                                .$(unnestExprs.getQuick(i)
                                                .position,
                                        "array type expected "
                                                + "in UNNEST")
                                .put(", got ")
                                .put(ColumnType.nameOf(fType));
                    }
                    sources.add(new ArrayUnnestSource(f));
                    CharSequence colName;
                    if (aliasIdx < columnAliases.size()) {
                        colName = columnAliases
                                .getQuick(aliasIdx);
                    } else if (totalOutputCols == 1) {
                        colName = "value";
                    } else {
                        colName = "value" + (aliasIdx + 1);
                    }
                    columnNames.add(colName);
                    int elemType = ColumnType
                            .decodeArrayElementType(fType);
                    int dims = ColumnType
                            .decodeArrayDimensionality(fType);
                    int outputType;
                    if (dims > 1) {
                        outputType =
                                ColumnType.encodeArrayType(
                                        (short) elemType,
                                        dims - 1
                                );
                    } else {
                        outputType = elemType;
                    }
                    outputMetadata.add(
                            unnestAlias, colName, outputType,
                            IndexType.NONE, 0, false, null
                    );
                    aliasIdx++;
                }
            }

            // Add ordinality column.
            if (hasOrdinality) {
                CharSequence ordColName;
                if (columnAliases.size()
                        == totalUnnestColumns) {
                    ordColName = columnAliases
                            .getQuick(totalOutputCols);
                } else {
                    ordColName = "ordinality";
                }
                columnNames.add(ordColName);
                outputMetadata.add(
                        unnestAlias, ordColName,
                        ColumnType.LONG,
                        IndexType.NONE, 0, false, null
                );
            }

            if (!isStandalone
                    && masterMetadata.getTimestampIndex()
                    != -1
            ) {
                outputMetadata.setTimestampIndex(
                        masterMetadata.getTimestampIndex()
                );
            }

            // parserMetadata was only needed for function compilation; free it before
            // transferring ownership into UnnestRecordCursorFactory, which frees all
            // adopted handles on constructor failure.
            parserMetadata = Misc.free(parserMetadata);
            final JoinRecordMetadata unnestOutputMetadata = outputMetadata;
            final RecordCursorFactory unnestMaster = masterFactory;
            final ObjList<Function> unnestFunctions = functions;
            final ObjList<UnnestSource> unnestSources = sources;
            outputMetadata = null;
            masterFactory = null;
            functions = null;
            sources = null;
            return new UnnestRecordCursorFactory(
                    unnestOutputMetadata,
                    unnestMaster,
                    unnestFunctions,
                    unnestSources,
                    columnSplit,
                    hasOrdinality,
                    columnNames
            );
        } catch (Throwable th) {
            Misc.free(outputMetadata, th);
            Misc.freeObjList(functions, th);
            Misc.freeObjListIfCloseable(sources, th);
            Misc.free(parserMetadata, th);
            Misc.free(masterFactory, th);
            throw th;
        }
    }

    @Nullable
    private Function getHiFunction(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        return toLimitFunction(executionContext, model.getLimitHi(), null);
    }

    @Nullable
    private Function getLimitLoFunctionOnly(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        // A LATEST ON on this model sits above the filter (generateLatestBy consumes the filter's
        // full output, then generateLimit applies the limit), so the filter must scan every row.
        // Pushing the limit advice into it would feed LATEST ON only the first N rows and return
        // the earliest row per key instead of the latest.
        if (model.getLatestBy().size() > 0) {
            return null;
        }
        if (model.getLimitAdviceLo() != null && model.getLimitAdviceHi() == null) {
            return toLimitFunction(executionContext, model.getLimitAdviceLo(), LongConstant.ZERO);
        }
        return null;
    }

    @NotNull
    private Function getLoFunction(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        return toLimitFunction(executionContext, model.getLimitLo(), LongConstant.ZERO);
    }

    private int getSampleBySymbolKeyIndex(IQueryModel model, RecordMetadata metadata) {
        final ObjList<QueryColumn> columns = model.getColumns();

        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            final ExpressionNode node = column.getAst();

            if (node.type == LITERAL) {
                int idx = SqlUtil.getColumnIndex(metadata, node.token);
                int columnType = metadata.getColumnType(idx);

                if (columnType == SYMBOL) {
                    return idx;
                }
            }
        }

        return -1;
    }

    private int getTimestampIndex(IQueryModel model, RecordCursorFactory factory) throws SqlException {
        return getTimestampIndex(model, factory.getMetadata());
    }

    private int getTimestampIndex(IQueryModel model, RecordMetadata metadata) throws SqlException {
        final ExpressionNode timestamp = model.getTimestamp();
        if (timestamp != null) {
            int timestampIndex = SqlUtil.getColumnIndexQuiet(metadata, timestamp.token);
            if (timestampIndex == -1) {
                throw SqlException.invalidColumn(timestamp.position, timestamp.token);
            }
            if (!isTimestamp(metadata.getColumnType(timestampIndex))) {
                throw SqlException.$(timestamp.position, "not a TIMESTAMP");
            }
            // SUBSAMPLE's synthetic references preserve column liveness, not output order.
            // User TIMESTAMP() declarations still designate the named column.
            return timestamp.isTimestampOrderInherited ? metadata.getTimestampIndex() : timestampIndex;
        }
        return metadata.getTimestampIndex();
    }

    private WhereClauseParser getWhereClauseParser() {
        assert whereClauseParserDepth > 0;
        return whereClauseParsers.getQuick(whereClauseParserDepth - 1);
    }

    private void guardAgainstDotsInOrderByAdvice(IQueryModel model) throws SqlException {
        ObjList<ExpressionNode> advice = model.getOrderByAdvice();
        for (int i = 0, n = advice.size(); i < n; i++) {
            if (Chars.indexOf(advice.getQuick(i).token, '.') > -1) {
                throw SqlException.$(advice.getQuick(i).position, "cannot use table-prefixed names in order by");
            }
        }
    }

    private static void guardAgainstGroupingFunctionWithoutGroupingSets(ObjList<GroupByFunction> groupByFunctions) throws SqlException {
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            if (groupByFunctions.getQuick(i) instanceof GroupingFunction groupingFunction) {
                throw SqlException.$(groupingFunction.getPosition(),
                        "GROUPING() / GROUPING_ID() can only be used with GROUPING SETS, ROLLUP, or CUBE");
            }
        }
    }

    // WindowMapSpec.of() over the parsed PARTITION BY and ORDER BY, as master derived the spec.
    private static @Nullable WindowMapSpec windowMapSpecOf(
            WindowContext context,
            ObjList<ExpressionNode> partitionBy,
            ObjList<ExpressionNode> orderBy,
            IntList orderByDirections,
            boolean isOrderDismissed,
            WindowFunction function,
            RecordMetadata baseMetadata,
            ColumnTypes recordTypes
    ) {
        final int orderCount = orderBy.size();
        final IntList orderColumnIndexes = new IntList(orderCount);
        for (int i = 0; i < orderCount; i++) {
            final ExpressionNode node = orderBy.getQuick(i);
            if (node == null || node.token == null) {
                return null;
            }
            final int columnIndex = SqlUtil.getColumnIndexQuiet(baseMetadata, node.token);
            if (columnIndex < 0) {
                return null;
            }
            orderColumnIndexes.add(columnIndex);
        }
        return WindowMapSpec.of(
                context,
                partitionBy.size(),
                (index, term, sink) -> WindowKeyExpressionIdentity.render(partitionBy.getQuick(index), term, baseMetadata, sink),
                orderColumnIndexes,
                orderByDirections,
                isOrderDismissed,
                function,
                recordTypes
        );
    }

    private void guardAgainstFromToWithKeyedSampleBy(boolean isFromTo) throws SqlException {
        if (isFromTo) {
            throw SqlException.$(0, "FROM-TO intervals are not supported for keyed SAMPLE BY queries");
        }
    }

    private boolean hasMixedJoinKeyTypes(RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        for (int i = 0, n = listColumnFilterA.getColumnCount(); i < n; i++) {
            if (slaveMetadata.getColumnType(listColumnFilterA.getColumnIndexFactored(i))
                    != masterMetadata.getColumnType(listColumnFilterB.getColumnIndexFactored(i))) {
                return true;
            }
        }
        return false;
    }

    private boolean isKeyedTemporalJoin(RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        // Check if we can simplify ASOF JOIN ON (ts) to ASOF JOIN.
        if (listColumnFilterA.size() == 1 && listColumnFilterB.size() == 1) {
            int masterIndex = listColumnFilterB.getColumnIndexFactored(0);
            int slaveIndex = listColumnFilterA.getColumnIndexFactored(0);
            return masterIndex != masterMetadata.getTimestampIndex() || slaveIndex != slaveMetadata.getTimestampIndex();
        }
        return listColumnFilterA.size() > 0 && listColumnFilterB.size() > 0;
    }

    private boolean isLongTopKOrderBy(
            IQueryModel model,
            RecordMetadata metadata,
            int bucketIndex,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final IQueryModel orderByModel = lastSeenOrderByModel;
        if (orderByModel == null || orderByModel.getOrderBy().size() != 1 || orderByModel.getLimitLo() == null
                || orderByModel.getLimitHi() != null || model.getUnionModel() != null || model.getWhereClause() != null
                || hasNonNoneFill(model)) {
            return false;
        }
        ExpressionNode column = orderByModel.getOrderBy().getQuick(0);
        for (IQueryModel current = orderByModel; current != model; current = current.getNestedModel()) {
            final IQueryModel nested = current.getNestedModel();
            final int selectModelType = current.getSelectModelType();
            if (nested == null || nested.getLimitLo() != null || nested.getUnionModel() != null
                    || (selectModelType != IQueryModel.SELECT_MODEL_CHOOSE && selectModelType != IQueryModel.SELECT_MODEL_VIRTUAL)
                    || column.type != LITERAL) {
                return false;
            }
            final QueryColumn queryColumn = current.getAliasToColumnMap().get(column.token);
            if (queryColumn == null) {
                return false;
            }
            column = queryColumn.getAst();
        }
        if (column.type != LITERAL) {
            return false;
        }
        final int columnIndex = SqlUtil.getColumnIndexQuiet(metadata, column.token);
        if (columnIndex < 0) {
            return false;
        }
        final int columnType = metadata.getColumnType(columnIndex);
        if (columnType != ColumnType.LONG && !(ColumnType.isTimestamp(columnType) && columnIndex != bucketIndex)) {
            return false;
        }
        final Function loFunc = getLoFunction(orderByModel, executionContext);
        try {
            if (!loFunc.isConstant()) {
                return false;
            }
            final long lo = loFunc.getLong(null);
            return lo > 0 && lo <= Integer.MAX_VALUE;
        } finally {
            Misc.free(loFunc);
        }
    }

    /**
     * Collects the top-level AND-spine conjuncts of {@code node} into {@code out}. A node whose token is
     * {@code AND} is decomposed into its two operands (recursively); any other node is a leaf conjunct.
     */
    private void collectAndConjuncts(ExpressionNode node, ObjList<ExpressionNode> out) {
        if (node == null) {
            return;
        }
        if (node.paramCount == 2 && node.type == OPERATION && isAndKeyword(node.token)) {
            collectAndConjuncts(node.lhs, out);
            collectAndConjuncts(node.rhs, out);
        } else {
            out.add(node);
        }
    }

    /**
     * Returns {@code true} when {@code node} is a positive {@code LIKE}/{@code ILIKE}/{@code ~} predicate
     * ({@code paramCount == 2}) whose left operand is a literal naming an indexed static-symbol column.
     * Negation ({@code not(...)} / {@code !~}) is deliberately not recognized; those stay in the filter.
     */
    private boolean isPatternOnIndexedSymbol(
            ExpressionNode node,
            RecordMetadata queryMeta,
            TableReader reader,
            IntList columnIndexes
    ) {
        if (node.paramCount != 2 || node.token == null) {
            return false;
        }
        if (!(isLikeKeyword(node.token)
                || Chars.equalsIgnoreCase(node.token, "ilike")
                || Chars.equals(node.token, "~"))) {
            return false;
        }
        final ExpressionNode lhs = node.lhs;
        if (lhs == null || lhs.type != LITERAL || lhs.token == null) {
            return false;
        }
        final int keyColumnIndex = queryMeta.getColumnIndexQuiet(lhs.token);
        if (keyColumnIndex < 0 || !isSymbol(queryMeta.getColumnType(keyColumnIndex))) {
            return false;
        }
        // Ground truth for "is indexed" is the reader's metadata at the base (reader) column index.
        final int baseIdx = columnIndexes.getQuick(keyColumnIndex);
        return reader.getMetadata().isColumnIndexed(baseIdx);
    }

    /**
     * Recognizes a NEGATED pattern on an indexed static-symbol column, either
     * <ul>
     *     <li>Case A: a unary {@code not(...)} ({@code paramCount == 1}) wrapping a positive
     *     {@code like}/{@code ilike}/{@code ~}, or</li>
     *     <li>Case B: the binary {@code !~} operator ({@code paramCount == 2}).</li>
     * </ul>
     * Returns the POSITIVE equivalent node to compile as the {@link SymbolKeySetProvider} (whose matched keys
     * become the set to EXCLUDE), or {@code null} when {@code node} is not such a negation. For Case A the
     * positive node already exists ({@code node.rhs}); for Case B a positive {@code ~} node is synthesized
     * from the pool with the {@code ~} operator's token/precedence, sharing the same lhs/rhs.
     */
    private ExpressionNode negatedPatternPositiveNode(
            ExpressionNode node,
            RecordMetadata queryMeta,
            TableReader reader,
            IntList columnIndexes
    ) {
        if (node.token == null) {
            return null;
        }
        // Case A: not( like|ilike|~ ... )
        if (node.paramCount == 1 && isNotKeyword(node.token) && node.rhs != null
                && isPatternOnIndexedSymbol(node.rhs, queryMeta, reader, columnIndexes)) {
            return node.rhs;
        }
        // Case B: sym !~ 'pattern'  ->  synthesize the positive ~ node
        if (node.paramCount == 2 && Chars.equals(node.token, "!~") && node.lhs != null
                && node.lhs.type == LITERAL && node.lhs.token != null) {
            final int idx = queryMeta.getColumnIndexQuiet(node.lhs.token);
            if (idx >= 0 && isSymbol(queryMeta.getColumnType(idx))
                    && reader.getMetadata().isColumnIndexed(columnIndexes.getQuick(idx))) {
                // getOperatorDefinition("~") resolves to the BINARY LikeRegex operator: the registry map is
                // keyed by token and deliberately excludes the unary complement, so there is no ambiguity.
                final OperatorExpression tilde = OperatorExpression.chooseRegistry(
                        configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition("~");
                final ExpressionNode pos = expressionNodePool.next().of(OPERATION, tilde.operator.token, tilde.precedence, node.position);
                pos.paramCount = 2;
                pos.lhs = node.lhs;
                pos.rhs = node.rhs;
                return pos;
            }
        }
        return null;
    }

    /**
     * Attempts to build the index fast path for a LIKE/ILIKE/regex predicate — or its negation
     * (NOT LIKE / NOT ILIKE / !~), served by a complement scan — on an indexed static-symbol column.
     * Returns {@code null} (leaking nothing) when the filter has no qualifying conjunct or the qualifying
     * conjunct does not compile to a {@link SymbolKeySetProvider}; in that case the caller keeps
     * {@code dfcFactory} and continues with the ordinary scan+filter path.
     * <p>
     * On success the adaptive factory exclusively owns {@code dfcFactory} and its close-no-op delegate
     * wrappers. The outer prepared filter owns the provider and residual filter. The caller clears its
     * {@code dfcFactory} reference after both owners have been assembled, so every failure path closes
     * the partition factory exactly once.
     */
    private RecordCursorFactory tryGenerateSymbolPatternIndex(
            IQueryModel model,
            SqlExecutionContext executionContext,
            IntrinsicModel intrinsicModel,
            TableReader reader,
            GenericRecordMetadata queryMeta,
            PartitionFrameCursorFactory dfcFactory,
            IntList columnIndexes,
            IntList columnSizeShifts
    ) throws SqlException {
        // The bitmap and covering delegates cannot stream rows backward across multiple symbol keys.
        // For an unlimited designated-timestamp DESC query, keep the ordinary backward scan instead
        // of adding a full sort above an adaptive factory that may select one of those delegates.
        // Limited queries retain the adaptive route because their top-K/limit operators bound the work.
        if (model.isOrderDescendingByDesignatedTimestampOnly() && model.getLimitAdviceLo() == null) {
            return null;
        }

        // dfcFactory ownership: on ANY throw this method frees dfcFactory exactly once, and the caller
        // nulls its own reference on catch so the outer cleanup never re-frees it. The prologue below
        // (collectAndConjuncts, the conjunct scan, deepClone -- all node-pool allocations that can throw
        // OOM/SOE) must therefore sit INSIDE the same try; otherwise a prologue throw would strand
        // dfcFactory past the caller's null-out. A return-null inside the try leaves dfcFactory alone,
        // which is correct: a normal return hands ownership back to the caller.
        AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter patternFilter = null;
        Function providerFunction = null;
        Function residualFilter = null;
        ExpressionNode residualExpression = null;
        RecordCursorFactory coveringDelegate = null;
        RecordCursorFactory indexDelegate = null;
        RecordCursorFactory scanDelegate = null;
        try {
            // 1) split the filter into top-level AND conjuncts
            final ObjList<ExpressionNode> conjuncts = new ObjList<>();
            collectAndConjuncts(intrinsicModel.filter, conjuncts);

            // 2) find the first qualifying conjunct on an indexed symbol column: a positive pattern, or a
            //    negation (NOT LIKE / NOT ILIKE / !~) whose POSITIVE equivalent we compile as the provider.
            int patternIdx = -1;
            boolean isNegated = false;
            ExpressionNode positiveNode = null; // the node compiled as the provider (matched keys)
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                if (isPatternOnIndexedSymbol(conjuncts.getQuick(i), queryMeta, reader, columnIndexes)) {
                    patternIdx = i;
                    positiveNode = conjuncts.getQuick(i);
                    isNegated = false;
                    break;
                }
                final ExpressionNode p = negatedPatternPositiveNode(conjuncts.getQuick(i), queryMeta, reader, columnIndexes);
                if (p != null) {
                    patternIdx = i;
                    positiveNode = p;
                    isNegated = true;
                    break;
                }
            }
            if (patternIdx < 0) {
                return null; // nothing compiled yet, nothing to free
            }

            // The ORIGINAL conjunct at patternIdx is excluded when building the residual (step 5 below skips i==patternIdx);
            // the POSITIVE node is compiled as the provider. For both polarities positiveNode.lhs is the symbol-column literal.
            final int keyColumnIndex = queryMeta.getColumnIndexQuiet(positiveNode.lhs.token);
            final ExpressionNode providerExpression = deepClone(expressionNodePool, positiveNode);

            // Every adaptive route can open a multi-key symbol delegate, and none of those delegates can
            // scan backward globally. A negative limit must therefore use the ordinary async filter path,
            // which pushes the absolute row count into a backward page-frame scan. Runtime limits have an
            // unknown sign at compile time, so route them conservatively as well.
            final Function limitLoFunction = getLimitLoFunctionOnly(model, executionContext);
            try {
                if (limitLoFunction != null && mayBeNegativeLimit(limitLoFunction, executionContext)) {
                    return null;
                }
            } finally {
                Misc.free(limitLoFunction);
            }

            // Case B synthesizes a positive '~' provider whose signature accepts runtime patterns. Compile
            // the original '!~' first so its stricter constant-pattern contract remains authoritative.
            if (isNegated && Chars.equals(conjuncts.getQuick(patternIdx).token, "!~")) {
                Function ordinaryNegatedFunction = null;
                try {
                    ordinaryNegatedFunction = functionParser.parseFunction(
                            conjuncts.getQuick(patternIdx), queryMeta, executionContext
                    );
                } finally {
                    Misc.free(ordinaryNegatedFunction);
                }
            }

            // 4) compile the POSITIVE pattern predicate; bail out (freeing it) unless it is a key-set provider
            providerFunction = functionParser.parseFunction(positiveNode, queryMeta, executionContext);
            if (!(providerFunction instanceof SymbolKeySetProvider)) {
                providerFunction = Misc.free(providerFunction);
                return null;
            }

            // 5) residual = AND of the other conjuncts (null when the pattern is the only conjunct)
            ExpressionNode residualRoot = null;
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                if (i == patternIdx) {
                    continue;
                }
                final ExpressionNode conjunct = conjuncts.getQuick(i);
                if (residualRoot == null) {
                    residualRoot = conjunct;
                } else {
                    final OperatorExpression andOp = OperatorExpression.chooseRegistry(
                            configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition("and");
                    final ExpressionNode newRoot = expressionNodePool.next().of(OPERATION, andOp.operator.token, andOp.precedence, 0);
                    newRoot.paramCount = 2;
                    newRoot.lhs = conjunct;
                    newRoot.rhs = residualRoot;
                    residualRoot = newRoot;
                }
            }
            if (residualRoot != null) {
                residualExpression = deepClone(expressionNodePool, residualRoot);
                residualFilter = compileBooleanFilter(residualRoot, queryMeta, executionContext);
            }

            // The adaptive owner is the sole owner of dfcFactory. Its delegates receive close-no-op
            // wrappers, so every construction and failure path closes the partition factory exactly once.
            // The prepared filter owns the provider and residual; it initializes the provider once before
            // costing, then both the record and page-frame scan routes reuse the resulting key set.
            final IntList effectiveKeys = new IntList();
            patternFilter = new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(
                    providerFunction,
                    residualFilter,
                    isNegated,
                    keyColumnIndex,
                    providerExpression,
                    residualExpression
            );
            providerFunction = null;
            residualFilter = null;
            // Non-owning alias. patternFilter stays the owning local that the catch below frees, and
            // is nulled at whichever point ownership actually transfers.
            final AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter preparedFilter = patternFilter;
            // ONE close-no-op wrapper for all three delegates, not one each: it is also the hand-off
            // point that lets the delegate an open selects read the very partition-frame cursor - and
            // therefore the very reader transaction - the adaptive owner's selectivity estimate built
            // its key lists from. Separate wrappers would each open their own reader again.
            final AdaptiveSymbolPatternRecordCursorFactory.NonOwningPartitionFrameCursorFactory sharedFrameFactory =
                    new AdaptiveSymbolPatternRecordCursorFactory.NonOwningPartitionFrameCursorFactory(dfcFactory);

            indexDelegate = new SymbolPatternIndexRecordCursorFactory(
                    configuration,
                    queryMeta,
                    sharedFrameFactory,
                    keyColumnIndex,
                    effectiveKeys,
                    model.getOrderByAdviceMnemonic(),
                    isOrderByDesignatedTimestampOnly(model),
                    IndexReader.DIR_FORWARD,
                    columnIndexes,
                    columnSizeShifts
            );

            if (!isNegated && !SqlHints.hasNoCoveringHint(model) && executionContext.isCoveringIndexEnabled()) {
                final int keyReaderColIdx = columnIndexes.getQuick(keyColumnIndex);
                final int[] coveringMapping = buildCoveringIndexMapping(reader, keyReaderColIdx, columnIndexes, queryMeta);
                if (coveringMapping != null) {
                    coveringDelegate = new CoveringIndexRecordCursorFactory(
                            queryMeta,
                            sharedFrameFactory,
                            keyReaderColIdx,
                            null,
                            columnIndexes,
                            coveringMapping,
                            null,
                            false,
                            null,
                            effectiveKeys,
                            null,
                            false
                    );
                }
            }

            // A residual that workers cannot share, such as a comparison, LIKE or regex over a STRING,
            // VARCHAR, SYMBOL or CHAR value, takes the ordinary scan path, which compiles a filter per
            // worker. Without a covering delegate the adaptive factory loses to that path on common
            // shapes: its index route runs these costly residuals on one thread, and under
            // ORDER BY ts DESC LIMIT a parallel top-K steals the filter and reads the whole table, where
            // the ordinary path reads backward and stops. On 20M rows with 4 and 16 workers, the adaptive
            // factory ran 2-3x slower for a regex residual on a pattern matching 2% of the rows, and 2-6x
            // slower for ORDER BY ts DESC LIMIT 10, a gap that grows with the table. The price is the
            // index route for very selective patterns: on 0.01% of the rows it ran 14-78x faster.
            if (coveringDelegate == null && executionContext.isParallelFilterEnabled() && !preparedFilter.isThreadSafe()) {
                Misc.free(indexDelegate);
                Misc.free(patternFilter);
                return null;
            }

            final PageFrameRowCursorFactory scanRowCursorFactory = new PageFrameRowCursorFactory(dfcFactory.getOrder());
            scanDelegate = new PageFrameRecordCursorFactory(
                    configuration,
                    queryMeta,
                    sharedFrameFactory,
                    scanRowCursorFactory,
                    false,
                    null,
                    true,
                    columnIndexes,
                    columnSizeShifts,
                    true,
                    PageFrameRecordCursorFactory.isTimeFrameScan(queryMeta, sharedFrameFactory, scanRowCursorFactory, true, columnIndexes, true, null),
                    false
            );

            // Without a covering delegate the runtime can open the bitmap index route, which has no page
            // frames, so the adaptive factory cannot advertise page-frame support and the single wrapper
            // wrapAdaptiveSymbolPatternWithFilter() would build is a serial filter -- on every open,
            // including the far more common ones that fall back to a full scan. That trades the parallel
            // page-frame filter away on every broad pattern to keep a route only selective patterns take.
            // Instead, filter the scan delegate here and let the adaptive factory filter the index route
            // itself, so the per-open estimate picks between a serial index plan and a parallel scan plan.
            // Both routes evaluate the very same filter instance, so they cannot diverge on a re-bound
            // bind variable, and exactly one owner (the async factory) closes it. The workers share that
            // instance too, which the return above for an unshareable residual makes safe.
            boolean isSelfFiltering = false;
            if (coveringDelegate == null && executionContext.isParallelFilterEnabled()) {
                assert preparedFilter.isThreadSafe();
                final IntHashSet filterUsedColumnIndexes = new IntHashSet();
                collectColumnIndexes(sqlNodeStack, queryMeta, intrinsicModel.filter, filterUsedColumnIndexes);
                // Until this constructor returns, patternFilter and the unwrapped scanDelegate are both
                // still held by this method's catch, so a throw strands neither and double-frees neither.
                scanDelegate = new AsyncFilteredRecordCursorFactory(
                        executionContext.getCairoEngine(),
                        configuration,
                        executionContext.getMessageBus(),
                        scanDelegate,
                        preparedFilter,
                        filterUsedColumnIndexes,
                        reduceTaskFactory,
                        null,
                        deepClone(expressionNodePool, intrinsicModel.filter),
                        null,
                        0,
                        executionContext.getSharedQueryWorkerCount(),
                        SqlHints.hasEnablePreTouchHint(model, model.getName())
                );
                patternFilter = null; // owned by scanDelegate
                isSelfFiltering = true;
            }

            final AdaptiveSymbolPatternRecordCursorFactory adaptiveFactory =
                    new AdaptiveSymbolPatternRecordCursorFactory(
                            queryMeta,
                            dfcFactory,
                            sharedFrameFactory,
                            columnIndexes,
                            effectiveKeys,
                            columnIndexes.getQuick(keyColumnIndex),
                            isNegated,
                            configuration.getSymbolPatternIndexThreshold(),
                            preparedFilter,
                            isSelfFiltering,
                            indexDelegate,
                            coveringDelegate,
                            scanDelegate
                    );
            dfcFactory = null;
            indexDelegate = null;
            coveringDelegate = null;
            scanDelegate = null;
            if (isSelfFiltering) {
                // Both delegates already filter, so the factory is the top-level operator.
                return adaptiveFactory;
            }
            patternFilter = null;
            return wrapAdaptiveSymbolPatternWithFilter(
                    adaptiveFactory,
                    preparedFilter,
                    intrinsicModel.filter,
                    queryMeta,
                    model,
                    executionContext
            );
        } catch (Throwable th) {
            // Free dfcFactory here so it is released EXACTLY ONCE on every throw. It is null on the
            // covering-transfer path (coveringFactory / wrapCoveringWithFilter already freed it) and
            // non-null on the classic path (no factory took ownership yet). The caller nulls its own
            // reference on catch, so the outer Misc.free(dfcFactory) never re-frees -- this closes the
            // double-free when wrapCoveringWithFilter throws after ownership transfer.
            Misc.free(coveringDelegate);
            Misc.free(indexDelegate);
            Misc.free(scanDelegate);
            Misc.free(dfcFactory);
            Misc.free(patternFilter);
            Misc.free(providerFunction);
            Misc.free(residualFilter);
            throw th;
        }
    }

    /**
     * Returns true when another pair of the join key in listColumnFilterA and listColumnFilterB holds
     * the slave or the master column of the given pair.
     */
    private boolean isKeyColumnShared(ListColumnFilter slaveKeyColumns, ListColumnFilter masterKeyColumns, int pairIndex) {
        final int slaveColumn = slaveKeyColumns.getColumnIndexFactored(pairIndex);
        final int masterColumn = masterKeyColumns.getColumnIndexFactored(pairIndex);
        for (int i = 0, n = slaveKeyColumns.getColumnCount(); i < n; i++) {
            if (i != pairIndex
                    && (slaveKeyColumns.getColumnIndexFactored(i) == slaveColumn
                    || masterKeyColumns.getColumnIndexFactored(i) == masterColumn)) {
                return true;
            }
        }
        return false;
    }

    private boolean isOrderByDesignatedTimestampOnly(IQueryModel model) {
        return model.getOrderByAdvice().size() == 1
                && model.getTimestamp() != null
                && Chars.equalsIgnoreCase(model.getOrderByAdvice().getQuick(0).token, model.getTimestamp().token);
    }

    // SPLICE JOIN and the single-threaded HORIZON JOIN read the rows of rowIdOrderByModel by row id. Its sort supplies
    // the random access when the rows arrive without it, unless a reader above takes their page frames instead: a
    // parallel filter supplies random access itself, and the parallel HORIZON JOIN reads page frames. Rows of a stream
    // GROUP BY need no sort either, since the join reads them through a copy.
    private boolean isRowIdSortRequired(RecordCursorFactory factory, IQueryModel model) {
        if (model != rowIdOrderByModel || factory.recordCursorSupportsRandomAccess() || isRandomAccessLostToStream(factory)) {
            return false;
        }
        // A factory that offers a filter to steal also offers random access or page frames: the async filters, the
        // runtime-constant gate over page frames, a HORIZON JOIN slave filter over a time-frame scan and a
        // self-filtering symbol-pattern scan. So page frames alone tell whether a reader can take these rows.
        assert factory.supportsPageFrameCursor() || !LegacyRecordCursorFactory.supportsFilterStealing(factory);
        return !factory.supportsPageFrameCursor() || !isRowIdOrderByFrameReaderAbove;
    }

    private boolean isSameTable(RecordCursorFactory masterFactory, RecordCursorFactory slaveFactory) {
        return masterFactory.getTableToken() != null && masterFactory.getTableToken().equals(slaveFactory.getTableToken());
    }

    private void lookupColumnIndexes(
            ListColumnFilter filter,
            ObjList<ExpressionNode> columnNames,
            RecordMetadata metadata
    ) throws SqlException {
        filter.clear();
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            final CharSequence columnName = columnNames.getQuick(i).token;
            int columnIndex = SqlUtil.getColumnIndexQuiet(metadata, columnName);
            if (columnIndex > -1) {
                filter.add(columnIndex + 1);
            } else {
                int dot = Chars.indexOfLastUnquoted(columnName, '.');
                if (dot > -1) {
                    final int len = columnName.length();
                    columnIndex = metadata.getColumnIndexQuiet(columnName, dot + 1, len);
                    // composed "alias.column" reference whose column part carries protective quotes;
                    // verbatim projection metadata stores the name unquoted. Skip a split-on-dot join
                    // (it re-splits a stripped dotted interior and mis-binds; it already resolved the
                    // composed reference above).
                    if (columnIndex < 0 && !metadata.splitsOnDot() && SqlUtil.isQuoteProtectedAlias(columnName, dot + 1, len)) {
                        columnIndex = metadata.getColumnIndexQuiet(columnName, dot + 2, len - 1);
                    }
                    if (columnIndex > -1) {
                        filter.add(columnIndex + 1);
                        continue;
                    }
                }
                throw SqlException.invalidColumn(columnNames.getQuick(i).position, columnName);
            }
        }
    }

    private void lookupColumnIndexesUsingVanillaNames(
            ListColumnFilter filter,
            ObjList<CharSequence> columnNames,
            RecordMetadata metadata
    ) {
        filter.clear();
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            filter.add(SqlUtil.getColumnIndex(metadata, columnNames.getQuick(i)) + 1);
        }
    }

    /**
     * Consumes the base on entry, including on failure.
     */
    private RecordCursorFactory materialize(RecordCursorFactory base, boolean isStrict) {
        return materialize(base, isStrict, false);
    }

    private RecordCursorFactory materialize(RecordCursorFactory base, boolean isStrict, boolean isCopiedInBatches) {
        final RecordSink recordSink;
        try {
            entityColumnFilter.of(base.getMetadata().getColumnCount());
            recordSink = RecordSinkFactory.getInstance(configuration, asm, base.getMetadata(), entityColumnFilter);
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        return new MaterializedRecordCursorFactory(configuration, base, recordSink, isStrict, !isRandomAccessLostToStream(base), isCopiedInBatches);
    }

    // A copy of stream GROUP BY rows stands in for the map of a hash GROUP BY, which only the query memory limit bounds.
    private long sortValueMaxBytes(RecordCursorFactory base) {
        return isOverStreamGroupBy(base) ? Long.MAX_VALUE : configuration.getSqlSortValueMaxBytes();
    }

    /**
     * Whether the limit lo function might evaluate to a negative value. A
     * non-constant (e.g. bind-variable) limit has an unknown sign at compile
     * time, so we conservatively treat it as possibly negative.
     */
    private boolean mayBeNegativeLimit(Function limitLoFunction, SqlExecutionContext executionContext) throws SqlException {
        if (!limitLoFunction.isConstant()) {
            return true;
        }
        limitLoFunction.init(null, executionContext);
        final long limit = limitLoFunction.getLong(null);
        return limit != Numbers.LONG_NULL && limit < 0;
    }

    /**
     * Moves each join key pair whose slave column an earlier pair already holds to the end of the
     * key, so the first pair of every slave column comes before all repeats. Both groups keep their
     * relative order. listColumnFilterA, listColumnFilterB and keyTypes move together.
     */
    private void moveRepeatedSlaveKeyColumnsLast() {
        int distinctCount = 0;
        for (int k = 0, n = listColumnFilterA.getColumnCount(); k < n; k++) {
            final int slaveColumn = listColumnFilterA.getColumnIndexFactored(k);
            boolean isRepeated = false;
            for (int j = 0; j < distinctCount; j++) {
                if (listColumnFilterA.getColumnIndexFactored(j) == slaveColumn) {
                    isRepeated = true;
                    break;
                }
            }
            if (!isRepeated) {
                // the pairs between distinctCount and k are all repeats, so they shift by one
                final int slaveEntry = listColumnFilterA.getQuick(k);
                final int masterEntry = listColumnFilterB.getQuick(k);
                final int keyType = keyTypes.getColumnType(k);
                for (int j = k; j > distinctCount; j--) {
                    listColumnFilterA.setQuick(j, listColumnFilterA.getQuick(j - 1));
                    listColumnFilterB.setQuick(j, listColumnFilterB.getQuick(j - 1));
                    keyTypes.set(j, keyTypes.getColumnType(j - 1));
                }
                listColumnFilterA.setQuick(distinctCount, slaveEntry);
                listColumnFilterB.setQuick(distinctCount, masterEntry);
                keyTypes.set(distinctCount, keyType);
                distinctCount++;
            }
        }
    }

    private void normaliseLatestByKeyOr(ExpressionNode root, RecordMetadata metadata, int keyIndex) {
        sqlNodeStack2.clear();
        if (root != null) {
            sqlNodeStack2.push(root);
        }
        while (!sqlNodeStack2.isEmpty()) {
            final ExpressionNode node = sqlNodeStack2.pop();
            if (node.type != OPERATION) {
                continue;
            }
            if (isAndKeyword(node.token)) {
                sqlNodeStack2.push(node.lhs);
                sqlNodeStack2.push(node.rhs);
            } else if (isOrKeyword(node.token)) {
                final ExpressionNode column = SqlUtil.getEqualsOrColumn(node, sqlNodeStack);
                if (column != null && SqlUtil.getColumnIndexQuiet(metadata, column.token) == keyIndex) {
                    SqlUtil.rewriteEqualsOrToIn(node, sqlNodeStack);
                }
            }
        }
    }

    private int prepareLatestByColumnIndexes(ObjList<ExpressionNode> latestBy, RecordMetadata myMeta) throws SqlException {
        keyTypes.clear();
        listColumnFilterA.clear();

        final int latestByColumnCount = latestBy.size();
        if (latestByColumnCount > 0) {
            // validate the latest by against the current reader
            // first check if column is valid. LATEST BY names physical reader columns (unquoted), so
            // getColumnIndexQuiet's protected-alias strip-retry is defensive uniformity, not reachable
            // with a protected token and not covered by a test.
            for (int i = 0; i < latestByColumnCount; i++) {
                final ExpressionNode latestByNode = latestBy.getQuick(i);
                final int index = SqlUtil.getColumnIndexQuiet(myMeta, latestByNode.token);
                if (index == -1) {
                    throw SqlException.invalidColumn(latestByNode.position, latestByNode.token);
                }

                // check the type of the column, not all are supported
                int columnType = myMeta.getColumnType(index);
                switch (tagOf(columnType)) {
                    case BOOLEAN:
                    case BYTE:
                    case CHAR:
                    case SHORT:
                    case INT:
                    case IPv4:
                    case LONG:
                    case DATE:
                    case TIMESTAMP:
                    case FLOAT:
                    case DOUBLE:
                    case LONG256:
                    case STRING:
                    case VARCHAR:
                    case VARCHAR_SLICE:
                    case SYMBOL:
                    case UUID:
                    case GEOBYTE:
                    case GEOSHORT:
                    case GEOINT:
                    case GEOLONG:
                    case LONG128:
                        // we are reusing collections which leads to confusing naming for this method
                        // keyTypes are types of columns we collect 'latest by' for
                        keyTypes.add(columnType);
                        // listColumnFilterA are indexes of columns we collect 'latest by' for
                        listColumnFilterA.add(index + 1);
                        break;

                    default:
                        throw SqlException
                                .position(latestByNode.position)
                                .put(latestByNode.token)
                                .put(" (")
                                .put(ColumnType.nameOf(columnType))
                                .put("): invalid type, only [BOOLEAN, BYTE, SHORT, INT, LONG, DATE, TIMESTAMP, FLOAT, DOUBLE, LONG128, LONG256, CHAR, STRING, VARCHAR, SYMBOL, UUID, GEOHASH, IPv4] are supported in LATEST ON");
                }
            }
        }
        return latestByColumnCount;
    }

    private void processJoinContext(
            boolean vanillaMaster,
            boolean isSelfJoin,
            JoinContext jc,
            RecordMetadata masterMetadata,
            RecordMetadata slaveMetadata
    ) throws SqlException {
        lookupColumnIndexesUsingVanillaNames(listColumnFilterA, jc.aNames, slaveMetadata);
        if (vanillaMaster) {
            lookupColumnIndexesUsingVanillaNames(listColumnFilterB, jc.bNames, masterMetadata);
        } else {
            lookupColumnIndexes(listColumnFilterB, jc.bNodes, masterMetadata);
        }

        // compare types and populate keyTypes
        keyTypes.clear();
        writeSymbolAsStringA.clear();
        writeSymbolAsStringB.clear();
        writeStringAsVarcharA.clear();
        writeStringAsVarcharB.clear();
        writeTimestampAsNanosA.clear();
        writeTimestampAsNanosB.clear();
        for (int k = 0, m = listColumnFilterA.getColumnCount(); k < m; k++) {
            // Don't use tagOf(columnType) to compare the types.
            // Key types have too much exactly except SYMBOL and STRING special case
            final int columnIndexA = listColumnFilterA.getColumnIndexFactored(k);
            final int columnIndexB = listColumnFilterB.getColumnIndexFactored(k);
            final int columnTypeA = slaveMetadata.getColumnType(columnIndexA);
            final String columnNameA = slaveMetadata.getColumnName(columnIndexA);
            final int columnTypeB = masterMetadata.getColumnType(columnIndexB);
            final String columnNameB = masterMetadata.getColumnName(columnIndexB);
            if (columnTypeB != columnTypeA
                    && !(isSymbolOrStringOrVarchar(columnTypeB) && isSymbolOrStringOrVarchar(columnTypeA))
                    && !(isTimestamp(columnTypeB) && isTimestamp(columnTypeA))
            ) {
                // index in column filter and join context is the same
                throw SqlException.$(jc.aNodes.getQuick(k).position, "join column type mismatch");
            }
            if (isVarchar(columnTypeA) || isVarchar(columnTypeB)) {
                keyTypes.add(VARCHAR);
                if (isVarchar(columnTypeA)) {
                    writeStringAsVarcharB.set(columnIndexB);
                } else {
                    writeStringAsVarcharA.set(columnIndexA);
                }
                writeSymbolAsStringA.set(columnIndexA);
                writeSymbolAsStringB.set(columnIndexB);
            } else if (columnTypeB == ColumnType.SYMBOL) {
                if (isSelfJoin && Chars.equalsIgnoreCase(columnNameA, columnNameB)) {
                    keyTypes.add(ColumnType.SYMBOL);
                } else {
                    keyTypes.add(STRING);
                    writeSymbolAsStringA.set(columnIndexA);
                    writeSymbolAsStringB.set(columnIndexB);
                }
            } else if (isString(columnTypeA) || isString(columnTypeB)) {
                keyTypes.add(columnTypeB);
                writeSymbolAsStringA.set(columnIndexA);
                writeSymbolAsStringB.set(columnIndexB);
            } else if (columnTypeA != columnTypeB &&
                    isTimestamp(columnTypeA) && isTimestamp(columnTypeB)
            ) {
                keyTypes.add(TIMESTAMP_NANO);
                // Mark columns that need conversion to nanoseconds
                if (!isTimestampNano(columnTypeA)) {
                    writeTimestampAsNanosA.set(columnIndexA);
                }
                if (!isTimestampNano(columnTypeB)) {
                    writeTimestampAsNanosB.set(columnIndexB);
                }
            } else {
                keyTypes.add(columnTypeB);
            }
        }
        unifyRepeatedKeyColumnEncodings(
                keyTypes,
                listColumnFilterA,
                listColumnFilterB,
                masterMetadata,
                slaveMetadata,
                writeSymbolAsStringA,
                writeSymbolAsStringB,
                writeStringAsVarcharA,
                writeStringAsVarcharB,
                writeTimestampAsNanosA,
                writeTimestampAsNanosB
        );
    }

    private void processNodeQueryModels(ExpressionNode node, ModelOperator operator) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.queryModel != null) {
                operator.operate(expressionNodePool, node.queryModel);
            }

            if (node.lhs != null) {
                sqlNodeStack.push(node.lhs);
            }

            if (node.rhs != null) {
                node = node.rhs;
            } else {
                if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            }
        }
    }

    private void restoreScratch(GenerationScratch scratch) {
        // Each field held the saved contents before the nested call, so its capacity fits them and
        // the copies below do not allocate.
        keyTypes.clear();
        keyTypes.addAll(scratch.keyTypes);
        valueTypes.clear();
        valueTypes.addAll(scratch.valueTypes);
        listColumnFilterA.clear();
        listColumnFilterA.addAll(scratch.listColumnFilterA);
        recordFunctionPositions.clear();
        recordFunctionPositions.addAll(scratch.recordFunctionPositions);
        groupByFunctionPositions.clear();
        groupByFunctionPositions.addAll(scratch.groupByFunctionPositions);
        tempExpressionNodeList.clear();
        tempExpressionNodeList.addAll(scratch.tempExpressionNodeList);
        arrayColumnTypes.clear();
        arrayColumnTypes.addAll(scratch.arrayColumnTypes);
        tempKeyIndex.clear();
        tempKeyIndex.addAll(scratch.tempKeyIndex);
        tempKeyIndexesInBase.clear();
        tempKeyIndexesInBase.addAll(scratch.tempKeyIndexesInBase);
        tempKeyKinds.clear();
        tempKeyKinds.addAll(scratch.tempKeyKinds);
        prefixes.clear();
        prefixes.addAll(scratch.prefixes);
        // Drop the references to pooled expression nodes.
        scratch.tempExpressionNodeList.clear();
    }

    private void restoreWhereClause(ExpressionNode node) {
        processNodeQueryModels(node, RESTORE_WHERE_CLAUSE);
    }

    private GenerationScratch saveScratch(int depth) {
        while (scratchSnapshots.size() <= depth) {
            scratchSnapshots.add(new GenerationScratch());
        }
        final GenerationScratch scratch = scratchSnapshots.getQuick(depth);
        scratch.keyTypes.clear();
        scratch.keyTypes.addAll(keyTypes);
        scratch.valueTypes.clear();
        scratch.valueTypes.addAll(valueTypes);
        scratch.listColumnFilterA.clear();
        scratch.listColumnFilterA.addAll(listColumnFilterA);
        scratch.recordFunctionPositions.clear();
        scratch.recordFunctionPositions.addAll(recordFunctionPositions);
        scratch.groupByFunctionPositions.clear();
        scratch.groupByFunctionPositions.addAll(groupByFunctionPositions);
        scratch.tempExpressionNodeList.clear();
        scratch.tempExpressionNodeList.addAll(tempExpressionNodeList);
        scratch.arrayColumnTypes.clear();
        scratch.arrayColumnTypes.addAll(arrayColumnTypes);
        scratch.tempKeyIndex.clear();
        scratch.tempKeyIndex.addAll(tempKeyIndex);
        scratch.tempKeyIndexesInBase.clear();
        scratch.tempKeyIndexesInBase.addAll(tempKeyIndexesInBase);
        scratch.tempKeyKinds.clear();
        scratch.tempKeyKinds.addAll(tempKeyKinds);
        scratch.prefixes.clear();
        scratch.prefixes.addAll(prefixes);
        return scratch;
    }

    private void snapshotHashJoinFilters(IQueryModel model, ObjList<IQueryModel> models,
                                         ObjList<ExpressionNode> whereClauses, ObjList<ExpressionNode> backups) {
        while (model != null) {
            models.add(model);
            whereClauses.add(deepClone(expressionNodePool, model.getWhereClause()));
            backups.add(deepClone(expressionNodePool, model.getBackupWhereClause()));
            for (int i = 1; i < model.getJoinModels().size(); i++) {
                snapshotHashJoinFilters(model.getJoinModels().getQuick(i), models, whereClauses, backups);
            }
            model = model.getNestedModel();
        }
    }

    private Function toLimitFunction(
            SqlExecutionContext executionContext,
            ExpressionNode limit,
            ConstantFunction defaultValue
    ) throws SqlException {
        if (limit == null) {
            return defaultValue;
        }

        final Function limitFunc = functionParser.parseFunction(limit, EmptyRecordMetadata.INSTANCE, executionContext);
        // Ownership passes to the caller only on the success path below, so every rejection has to
        // free the parsed function here: a LIMIT expression can own native memory (an ARRAY
        // constant holds a DirectArray) and the callers have nothing to free yet.
        try {
            // coerce to a convertible type
            coerceRuntimeConstantType(limitFunc, LONG, executionContext, "LIMIT expressions must be convertible to INT", limit.position);

            // also rule out string, varchar etc.
            int limitFuncType = limitFunc.getType();
            if (limitTypes.excludes(limitFuncType)) {
                throw SqlException.$(limit.position, "invalid type: ").put(ColumnType.nameOf(limitFuncType));
            }
        } catch (Throwable th) {
            Misc.free(limitFunc, th);
            throw th;
        }

        limit.implemented = true;

        return limitFunc;
    }

    /**
     * Gives one key encoding to the join key pairs that share a column, e.g. both pairs of
     * q.sym = t.sym AND q.sym = t.v. The key type of each pair follows from its own two columns, but a
     * record sink writes a column in the same encoding at every key position, so pairs that share a
     * column and pick different key types never match. Each such pair takes the widest key type of the
     * pairs that it shares a column with, directly or through other pairs, and both of its columns
     * write that type. Keys without a shared column stay as they are.
     */
    private void unifyRepeatedKeyColumnEncodings(
            ArrayColumnTypes keyTypes,
            ListColumnFilter slaveKeyColumns,
            ListColumnFilter masterKeyColumns,
            RecordMetadata masterMetadata,
            RecordMetadata slaveMetadata,
            BitSet symbolAsStringA,
            BitSet symbolAsStringB,
            BitSet stringAsVarcharA,
            BitSet stringAsVarcharB,
            BitSet timestampAsNanosA,
            BitSet timestampAsNanosB
    ) {
        final int keyCount = slaveKeyColumns.getColumnCount();
        boolean isChanged;
        do {
            isChanged = false;
            for (int k = 0; k < keyCount; k++) {
                for (int j = k + 1; j < keyCount; j++) {
                    if (slaveKeyColumns.getColumnIndexFactored(j) == slaveKeyColumns.getColumnIndexFactored(k)
                            || masterKeyColumns.getColumnIndexFactored(j) == masterKeyColumns.getColumnIndexFactored(k)) {
                        final int keyTypeK = keyTypes.getColumnType(k);
                        final int keyTypeJ = keyTypes.getColumnType(j);
                        final int keyType = getSharedKeyType(keyTypeK, keyTypeJ);
                        if (keyType != keyTypeK || keyType != keyTypeJ) {
                            keyTypes.set(k, keyType);
                            keyTypes.set(j, keyType);
                            isChanged = true;
                        }
                    }
                }
            }
        } while (isChanged);

        for (int k = 0; k < keyCount; k++) {
            if (!isKeyColumnShared(slaveKeyColumns, masterKeyColumns, k)) {
                continue;
            }
            final int columnIndexA = slaveKeyColumns.getColumnIndexFactored(k);
            final int columnIndexB = masterKeyColumns.getColumnIndexFactored(k);
            final int keyType = keyTypes.getColumnType(k);
            if (keyType == VARCHAR || keyType == STRING) {
                symbolAsStringA.set(columnIndexA);
                symbolAsStringB.set(columnIndexB);
                if (keyType == VARCHAR) {
                    if (!isVarchar(slaveMetadata.getColumnType(columnIndexA))) {
                        stringAsVarcharA.set(columnIndexA);
                    }
                    if (!isVarchar(masterMetadata.getColumnType(columnIndexB))) {
                        stringAsVarcharB.set(columnIndexB);
                    }
                }
            } else if (keyType == TIMESTAMP_NANO) {
                if (!isTimestampNano(slaveMetadata.getColumnType(columnIndexA))) {
                    timestampAsNanosA.set(columnIndexA);
                }
                if (!isTimestampNano(masterMetadata.getColumnType(columnIndexB))) {
                    timestampAsNanosB.set(columnIndexB);
                }
            }
        }
    }

    private void validateBothTimestampOrders(RecordCursorFactory masterFactory, RecordCursorFactory slaveFactory, int position) throws SqlException {
        if (masterFactory.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_FORWARD) {
            throw SqlException.$(position, "left side of time series join doesn't have ASC timestamp order");
        }
        if (slaveFactory.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_FORWARD) {
            throw SqlException.$(position, "right side of time series join doesn't have ASC timestamp order");
        }
    }

    private void validateBothTimestamps(IQueryModel slaveModel, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) throws SqlException {
        if (masterMetadata.getTimestampIndex() == -1) {
            throw SqlException.$(slaveModel.getJoinKeywordPosition(), "left side of time series join has no timestamp");
        }
        if (slaveMetadata.getTimestampIndex() == -1) {
            throw SqlException.$(slaveModel.getJoinKeywordPosition(), "right side of time series join has no timestamp");
        }
    }

    private Record.CharSequenceFunction validateSubQueryColumnAndGetGetter(IntrinsicModel intrinsicModel, RecordMetadata metadata) throws SqlException {
        int columnType = metadata.getColumnType(0);
        switch (columnType) {
            case STRING:
                return Record.GET_STR;
            case SYMBOL:
                return Record.GET_SYM;
            case VARCHAR:
                return Record.GET_VARCHAR;
            default:
                assert intrinsicModel.keySubQuery.getColumns() != null;
                assert intrinsicModel.keySubQuery.getColumns().size() > 0;
                throw SqlException
                        .position(intrinsicModel.keySubQuery.getColumns().getQuick(0).getAst().position)
                        .put("unsupported column type: ")
                        .put(metadata.getColumnName(0))
                        .put(": ")
                        .put(ColumnType.nameOf(columnType));
        }
    }

    private void validateTimestampNotInJoinKeys(IQueryModel slaveModel, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) throws SqlException {
        // When timestamp is the ONLY join key, isKeyedTemporalJoin() will return false and simplify
        // "ASOF JOIN ON (ts)" to a non-keyed join, which is harmless. But when timestamp is combined
        // with other keys like "ON (sym, ts)", it causes problems in the join implementation.
        int keyCount = listColumnFilterA.getColumnCount();
        if (keyCount <= 1) {
            return; // Single key (or no key) is fine - handled by isKeyedTemporalJoin()
        }
        // listColumnFilterA contains slave column indices, listColumnFilterB contains master column indices
        int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
        int masterTimestampIndex = masterMetadata.getTimestampIndex();
        for (int i = 0; i < keyCount; i++) {
            if (listColumnFilterA.getColumnIndexFactored(i) == slaveTimestampIndex ||
                    listColumnFilterB.getColumnIndexFactored(i) == masterTimestampIndex) {
                throw SqlException.$(slaveModel.getJoinKeywordPosition(),
                        "ASOF/LT JOIN cannot use designated timestamp as a join key");
            }
        }
    }

    /**
     * Runs intrinsic extraction over a WAL UPDATE's WHERE clause at sequencing time, purely to raise
     * whatever it would raise, and drops the result.
     * <p>
     * A WAL UPDATE compiles twice: once on the client, which sequences the SQL text, and once in the
     * apply job, which re-compiles that text and executes it. Only the second compile has a reader,
     * and {@link WhereClauseParser#extract} runs only when there is one - so every error inside it
     * used to be unreachable at sequencing time and reachable at apply time. An apply-time failure
     * cannot be reported to the caller, who was told the statement succeeded, and
     * {@code ApplyWal2TableJob} will not skip a failed UPDATE (that would lose acknowledged DML), so
     * it suspends the table and stops the table's ingestion until an operator intervenes. Raising the
     * same error here instead costs one extraction and leaves the caller a synchronous error.
     * <p>
     * The extraction runs against a deep clone, because it rewrites the tree it walks and this
     * model's own WHERE clause still has to compile into the residual filter afterwards. It is a
     * validation of the statement, not an optimisation of it: the reader-less extraction cannot
     * compare symbol counts and the caller discards the intervals and keys either way. Everything it
     * raises, the apply-time extraction would raise too - the SQL text is the same and both compiles
     * see the same metadata version - and the parts it cannot decide without a reader make it raise
     * less, never more.
     */
    private void validateWalSerialisationWhereClause(
            IQueryModel model,
            SqlExecutionContext executionContext,
            TableRecordMetadata metadata,
            GenericRecordMetadata queryMeta
    ) throws SqlException {
        final ExpressionNode whereClause = model.getWhereClause();
        if (whereClause == null) {
            return;
        }
        final IntrinsicModel intrinsicModel = getWhereClauseParser().extract(
                model,
                ExpressionNode.deepClone(expressionNodePool, whereClause),
                metadata,
                null,
                metadata.getTimestampIndex(),
                functionParser,
                queryMeta,
                executionContext,
                false,
                null,
                SqlHints.hasNoIndexHint(model),
                expressionNodePool
        );
        // Nothing downstream claims the interval bounds the extraction compiled, and
        // IntrinsicModel#clear() only drops the references without closing them, so release them
        // here - as the DISTINCT posting-index bail-out and the two LATEST ON ones do. The key
        // value functions need no such release: createKeyValueBindVariable() only ever produces a
        // string constant or a bind variable link, neither of which owns native memory, and closing
        // a link would close the bind variable the statement is still going to be sequenced with.
        intrinsicModel.clearIntervalFilters();
    }

    private RecordCursorFactory wrapAdaptiveSymbolPatternWithFilter(
            AdaptiveSymbolPatternRecordCursorFactory adaptiveFactory,
            AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter filter,
            ExpressionNode filterExpr,
            RecordMetadata queryMeta,
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        try {
            if (executionContext.isParallelFilterEnabled() && adaptiveFactory.supportsPageFrameCursor()) {
                final IntHashSet filterUsedColumnIndexes = new IntHashSet();
                collectColumnIndexes(sqlNodeStack, queryMeta, filterExpr, filterUsedColumnIndexes);
                final ExpressionNode filterExprCopy = deepClone(expressionNodePool, filterExpr);
                // Compile worker filters into the same selected-provider/residual shape as the prepared
                // owner. Their corresponding function children can then transfer state directly.
                final ObjList<Function> perWorkerFilters = compileWorkerFiltersConditionally(
                        executionContext,
                        filter,
                        executionContext.getSharedQueryWorkerCount(),
                        filterExpr,
                        queryMeta
                );
                return new AsyncFilteredRecordCursorFactory(
                        executionContext.getCairoEngine(),
                        configuration,
                        executionContext.getMessageBus(),
                        adaptiveFactory,
                        filter,
                        filterUsedColumnIndexes,
                        reduceTaskFactory,
                        perWorkerFilters,
                        filterExprCopy,
                        null,
                        0,
                        executionContext.getSharedQueryWorkerCount(),
                        SqlHints.hasEnablePreTouchHint(model, model.getName())
                );
            }
            return new FilteredRecordCursorFactory(adaptiveFactory, filter);
        } catch (Throwable th) {
            Misc.free(filter);
            Misc.free(adaptiveFactory);
            throw th;
        }
    }

    private RecordCursorFactory wrapCoveringWithFilter(
            CoveringIndexRecordCursorFactory coveringFactory,
            Function filter,
            ExpressionNode filterExpr,
            RecordMetadata queryMeta,
            IQueryModel model,
            SqlExecutionContext executionContext
    ) throws SqlException {
        // The caller transferred dfcFactory ownership into coveringFactory and
        // cleared its own reference, so any throw below leaves this method to free
        // coveringFactory (which closes dfcFactory, the index cursors, and the key
        // functions), the filter, and the limit function we may create here.
        Function limitLoFunction = null;
        try {
            if (executionContext.isParallelFilterEnabled() && coveringFactory.supportsPageFrameCursor()) {
                limitLoFunction = getLimitLoFunctionOnly(model, executionContext);
                // A pushed-down LIMIT lets the async filter stop early (positive limit)
                // or scan the tail backward (negative limit). Both are correct only
                // when the covering forward scan order is the query's final order; if
                // an ORDER BY forces a downstream sort, a truncated scan would feed the
                // sort the wrong rows, so we leave the limit to the outer
                // LimitRecordCursorFactory that runs after the sort.
                boolean pushLimit = limitLoFunction != null && coveringScanOrderMatchesQuery(model);
                // A possibly-negative limit makes the async filter drive its backward
                // page-frame path, which requires the base to honor ORDER_DESC. The
                // covering factory only serves a correct backward scan for single-key
                // queries; for multi-key it cannot, so fall back to the serial path
                // where LimitRecordCursorFactory computes last-N via size + skip.
                boolean serialFallback = false;
                if (pushLimit
                        && !coveringFactory.supportsNegativeLimitPageFrame()
                        && mayBeNegativeLimit(limitLoFunction, executionContext)) {
                    pushLimit = false;
                    serialFallback = true;
                }
                if (!serialFallback) {
                    final Function asyncLimitLoFunction;
                    final int limitLoPos;
                    if (pushLimit) {
                        // Deliberately NOT nulled here. collectColumnIndexes(),
                        // compileWorkerFiltersConditionally() and deepClone() all run before the
                        // constructor and all can throw, and the constructor does not free its
                        // inputs on its own failure, so this method has to stay the owner right
                        // up until the constructor returns. The catch below is what frees it on
                        // each of those paths.
                        asyncLimitLoFunction = limitLoFunction;
                        limitLoPos = model.getLimitAdviceLo() != null ? model.getLimitAdviceLo().position : 0;
                    } else {
                        // Not pushed: either there is no limit, or a downstream sort
                        // reorders our output. Drop the function we created so it does
                        // not leak (generateLimit applies its own limit on top).
                        limitLoFunction = Misc.free(limitLoFunction);
                        asyncLimitLoFunction = null;
                        limitLoPos = 0;
                    }
                    IntHashSet filterUsedColumnIndexes = new IntHashSet();
                    collectColumnIndexes(sqlNodeStack, queryMeta, filterExpr, filterUsedColumnIndexes);
                    // deepClone() runs after compileWorkerFiltersConditionally() (which restores the
                    // filter models) and can throw a node-pool OOM before the constructor adopts the
                    // per-worker filters. Keep the list catch-visible until construction succeeds;
                    // constructor cleanup nulls every released slot, so the catch safely closes only
                    // the remaining entries on failure.
                    ObjList<Function> coveringPerWorkerFilters = null;
                    try {
                        coveringPerWorkerFilters = compileWorkerFiltersConditionally(
                                executionContext,
                                filter,
                                executionContext.getSharedQueryWorkerCount(),
                                filterExpr,
                                queryMeta
                        );
                        final ExpressionNode coveringFilterClone = deepClone(expressionNodePool, filterExpr);
                        final ObjList<Function> coveringPerWorkerFilters0 = coveringPerWorkerFilters;
                        final AsyncFilteredRecordCursorFactory asyncFilterFactory = new AsyncFilteredRecordCursorFactory(
                                executionContext.getCairoEngine(),
                                configuration,
                                executionContext.getMessageBus(),
                                coveringFactory,
                                filter,
                                filterUsedColumnIndexes,
                                reduceTaskFactory,
                                coveringPerWorkerFilters0,
                                coveringFilterClone,
                                asyncLimitLoFunction,
                                limitLoPos,
                                executionContext.getSharedQueryWorkerCount(),
                                SqlHints.hasEnablePreTouchHint(model, model.getName())
                        );
                        coveringPerWorkerFilters = null;
                        return asyncFilterFactory;
                    } catch (Throwable th) {
                        Misc.freeObjList(coveringPerWorkerFilters, th);
                        throw th;
                    }
                }
                // Serial fallback owns no limit function; drop the one we created so
                // it does not leak (generateLimit wraps the result in its own
                // LimitRecordCursorFactory).
                limitLoFunction = Misc.free(limitLoFunction);
            }
            return new FilteredRecordCursorFactory(coveringFactory, filter);
        } catch (Throwable th) {
            // The factory constructors do not free their inputs on failure, and the
            // outer catch no longer owns dfcFactory, so release everything this
            // method is responsible for. limitLoFunction is null once the not-pushed branch or
            // the serial fallback freed it, and otherwise still owned here: the factory takes it
            // over only by returning, and every throw between the push decision and that return
            // lands right here. So this free is reached exactly when nothing else owns it.
            Misc.free(limitLoFunction, th);
            Misc.free(filter, th);
            Misc.free(coveringFactory, th);
            throw th;
        }
    }

    // used in tests
    void setEnableJitNullChecks(boolean value) {
        enableJitNullChecks = value;
    }

    void setFullFatJoins(boolean fullFatJoins) {
        this.fullFatJoins = fullFatJoins;
    }

    @FunctionalInterface
    public interface FullFatJoinGenerator {
        RecordCursorFactory create(
                CairoConfiguration configuration,
                RecordMetadata metadata,
                RecordCursorFactory masterFactory,
                RecordCursorFactory slaveFactory,
                @Transient ColumnTypes mapKeyTypes,
                @Transient ColumnTypes mapValueTypes,
                @Transient ColumnTypes slaveColumnTypes,
                RecordSink masterKeySink,
                RecordSink slaveKeySink,
                int columnSplit,
                RecordValueSink slaveValueSink,
                IntList columnIndex,
                JoinContext joinContext,
                ColumnFilter masterTableKeyColumns,
                long toleranceInterval,
                int slaveValueTimestampIndex
        );
    }

    /**
     * Carrier for the disjoint per-worker GROUP_BY and VIRTUAL ownership views produced by
     * {@link #compilePerWorkerInnerProjectionFunctions}. Either view is null when its flag
     * does not occur in the projection.
     */
    public static final class WorkerFunctionLists {
        private final ObjList<ObjList<GroupByFunction>> groupByFunctions;
        private final ObjList<ObjList<Function>> keyFunctions;

        private WorkerFunctionLists(
                ObjList<ObjList<GroupByFunction>> groupByFunctions,
                ObjList<ObjList<Function>> keyFunctions
        ) {
            this.groupByFunctions = groupByFunctions;
            this.keyFunctions = keyFunctions;
        }

        public ObjList<ObjList<GroupByFunction>> getGroupByFunctions() {
            return groupByFunctions;
        }

        public ObjList<ObjList<Function>> getKeyFunctions() {
            return keyFunctions;
        }
    }

    @FunctionalInterface
    interface ModelOperator {
        void operate(ObjectPool<ExpressionNode> pool, IQueryModel model);
    }

    /**
     * The scratch fields a generation step may still read after a nested generate() call in the
     * middle of it: the map key and value types, key column filter and function positions that
     * GroupByUtils.assembleGroupByFunctions() fills for GROUP BY, SAMPLE BY, HORIZON JOIN and WINDOW
     * JOIN around parsing their functions, the fill values that legacy SAMPLE BY reorders before
     * that, the vectorized GROUP BY key lists that generateSelectGroupBy() clears before it
     * generates its base query, and the WITHIN prefixes that generateTableQuery0() extracts before
     * WhereClauseParser compiles the scalar sub-query bounds of a LATEST ON query.
     */
    private static class GenerationScratch {
        final ArrayColumnTypes arrayColumnTypes = new ArrayColumnTypes();
        final IntList groupByFunctionPositions = new IntList();
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final IntList listColumnFilterA = new IntList();
        final LongList prefixes = new LongList();
        final IntList recordFunctionPositions = new IntList();
        final ObjList<ExpressionNode> tempExpressionNodeList = new ObjList<>();
        final IntList tempKeyIndex = new IntList();
        final IntList tempKeyIndexesInBase = new IntList();
        final IntList tempKeyKinds = new IntList();
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
    }

    /**
     * Container class to hold the detected parameters of a markout horizon pattern.
     */
    private static class MarkoutHorizonContext implements Mutable {
        int masterTimestampColumnIndex = -1;
        int slaveSequenceColumnIndex = -1;

        @Override
        public void clear() {
            this.masterTimestampColumnIndex = -1;
            this.slaveSequenceColumnIndex = -1;
        }

        MarkoutHorizonContext of(int timestampColumnIndex, int slaveColumnIndex) {
            this.masterTimestampColumnIndex = timestampColumnIndex;
            this.slaveSequenceColumnIndex = slaveColumnIndex;
            return this;
        }
    }

    private static class RecordCursorFactoryStub implements RecordCursorFactory {
        final int modelType;
        final String tableName;
        final String typeName;
        RecordCursorFactory factory;

        protected RecordCursorFactoryStub(@Transient ExecutionModel model, RecordCursorFactory factory) {
            this.modelType = model.getModelType();
            this.tableName = Chars.toString(model.getTableName());
            this.typeName = model.getTypeName();
            this.factory = factory;
        }

        @Override
        public void close() {
            factory = Misc.free(factory);
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            if (factory != null) {
                return factory.getCursor(executionContext);
            } else {
                return null;
            }
        }

        @Override
        public RecordMetadata getMetadata() {
            return null;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type(typeName);

            if (tableName != null) {
                sink.meta(modelType == CREATE_MAT_VIEW ? "view" : "table").val(tableName);
            }
            if (factory != null) {
                sink.child(factory);
            }
        }
    }

    private static class WindowJoinAggColumnVectorizedCheck implements PostOrderTreeTraversalAlgo.Visitor {
        int columnSplit;
        RecordMetadata metadata;
        boolean vectorized;

        @Override
        public void visit(ExpressionNode node) {
            if (!vectorized) {
                return;
            }
            if (node.type == LITERAL) {
                int columnIndex = SqlUtil.getColumnIndexQuiet(metadata, node.token);
                if (columnIndex < columnSplit) {
                    vectorized = false;
                }
            }
        }

        void of(RecordMetadata metadata, int columnSplit) {
            this.metadata = metadata;
            this.columnSplit = columnSplit;
            this.vectorized = true;
        }
    }

    private static class WindowJoinColCheckVisitor implements PostOrderTreeTraversalAlgo.Visitor {
        boolean hasIncludeCol;
        RecordMetadata metadata;
        boolean shouldInclude;

        @Override
        public void visit(ExpressionNode node) {
            if (node.type == LITERAL) {
                int columnIndex = SqlUtil.getColumnIndexQuiet(metadata, node.token);
                if (columnIndex == -1) {
                    shouldInclude = false;
                } else {
                    hasIncludeCol = true;
                }
            }
        }

        void of(RecordMetadata metadata) {
            this.metadata = metadata;
            this.shouldInclude = true;
            this.hasIncludeCol = false;
        }
    }

    static {
        joinsRequiringTimestamp[IQueryModel.JOIN_ASOF] = true;
        joinsRequiringTimestamp[IQueryModel.JOIN_SPLICE] = true;
        joinsRequiringTimestamp[IQueryModel.JOIN_LT] = true;
        joinsRequiringTimestamp[IQueryModel.JOIN_WINDOW] = true;
        joinsRequiringTimestamp[IQueryModel.JOIN_HORIZON] = true;
    }

    static {
        limitTypes.add(LONG);
        limitTypes.add(BYTE);
        limitTypes.add(SHORT);
        limitTypes.add(INT);
        limitTypes.add(UNDEFINED);
    }

    static {
        countConstructors.put(DOUBLE, CountDoubleVectorAggregateFunction::new);
        countConstructors.put(INT, CountIntVectorAggregateFunction::new);
        countConstructors.put(LONG, CountLongVectorAggregateFunction::new);
        countConstructors.put(DATE, CountLongVectorAggregateFunction::new);
        countConstructors.put(TIMESTAMP_MICRO, CountLongVectorAggregateFunction::new);
        countConstructors.put(TIMESTAMP_NANO, CountLongVectorAggregateFunction::new);

        sumConstructors.put(DOUBLE, SumDoubleVectorAggregateFunction::new);
        sumConstructors.put(INT, SumIntVectorAggregateFunction::new);
        sumConstructors.put(LONG, SumLongVectorAggregateFunction::new);
        sumConstructors.put(LONG256, SumLong256VectorAggregateFunction::new);
        sumConstructors.put(SHORT, SumShortVectorAggregateFunction::new);

        ksumConstructors.put(DOUBLE, KSumDoubleVectorAggregateFunction::new);
        nsumConstructors.put(DOUBLE, NSumDoubleVectorAggregateFunction::new);

        avgConstructors.put(DOUBLE, AvgDoubleVectorAggregateFunction::new);
        avgConstructors.put(LONG, AvgLongVectorAggregateFunction::new);
        avgConstructors.put(INT, AvgIntVectorAggregateFunction::new);
        avgConstructors.put(SHORT, AvgShortVectorAggregateFunction::new);

        minConstructors.put(DOUBLE, MinDoubleVectorAggregateFunction::new);
        minConstructors.put(LONG, MinLongVectorAggregateFunction::new);
        minConstructors.put(DATE, MinDateVectorAggregateFunction::new);
        minConstructors.put(TIMESTAMP_MICRO, (int keyKind, int columnIndex, int timestampIndex, int _) -> new MinTimestampVectorAggregateFunction(keyKind, columnIndex, TIMESTAMP_MICRO, timestampIndex));
        minConstructors.put(TIMESTAMP_NANO, (int keyKind, int columnIndex, int timestampIndex, int _) -> new MinTimestampVectorAggregateFunction(keyKind, columnIndex, TIMESTAMP_NANO, timestampIndex));
        minConstructors.put(INT, MinIntVectorAggregateFunction::new);
        minConstructors.put(SHORT, MinShortVectorAggregateFunction::new);

        maxConstructors.put(DOUBLE, MaxDoubleVectorAggregateFunction::new);
        maxConstructors.put(LONG, MaxLongVectorAggregateFunction::new);
        maxConstructors.put(DATE, MaxDateVectorAggregateFunction::new);
        maxConstructors.put(TIMESTAMP_MICRO, (int keyKind, int columnIndex, int timestampIndex, int _) -> new MaxTimestampVectorAggregateFunction(keyKind, columnIndex, TIMESTAMP_MICRO, timestampIndex));
        maxConstructors.put(TIMESTAMP_NANO, (int keyKind, int columnIndex, int timestampIndex, int _) -> new MaxTimestampVectorAggregateFunction(keyKind, columnIndex, TIMESTAMP_NANO, timestampIndex));
        maxConstructors.put(INT, MaxIntVectorAggregateFunction::new);
        maxConstructors.put(SHORT, MaxShortVectorAggregateFunction::new);
    }
}
