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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncLatestByRecordCursorFactory;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByAllFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByAllIndexedRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByAllSymbolsFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByDeferredListValuesFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByLightRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByValueDeferredFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByValueDeferredIndexedFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByValueDeferredIndexedRowCursorFactory;
import io.questdb.griffin.engine.table.LatestByValuesIndexedFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.griffin.engine.table.PageFrameRowCursorFactory;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Builds LATEST BY factories: the keyed latest-row scans over a table and the latest-row
 * selection over a derived input.
 */
final class LatestByFactoryGenerator {
    private final BytecodeAssembler asm;
    private final SqlCodeGenerator codeGenerator;
    private final CairoConfiguration configuration;
    private final FilterFactoryGenerator filterGenerator;
    private final LongList tmpLongs;

    LatestByFactoryGenerator(
            CairoConfiguration configuration,
            SqlCodeGenerator codeGenerator,
            FilterFactoryGenerator filterGenerator,
            BytecodeAssembler asm,
            LongList tmpLongs
    ) {
        this.configuration = configuration;
        this.codeGenerator = codeGenerator;
        this.filterGenerator = filterGenerator;
        this.asm = asm;
        this.tmpLongs = tmpLongs;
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
            return new PageFrameRecordCursorFactory(
                    configuration,
                    metadata,
                    dfcFactory,
                    new LatestByValueDeferredIndexedRowCursorFactory(latestByIndex, symbolFunc),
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

    /**
     * Builds LATEST BY over all keys over the frames and the filter, which the frame owns from {@code mark} on until
     * this hands them to the factory it builds; the frame's keyTypes and listColumnFilterA describe the ordered key
     * tuple.
     */
    private RecordCursorFactory generateLatestByAll(
            GenerationFrame frame,
            int mark,
            RecordMetadata metadata,
            PartitionFrameCursorFactory frames,
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable Function filter,
            IntList keyValueCounts,
            boolean hasOnlySymbolKeys
    ) {
        final ListColumnFilter listColumnFilterA = frame.listColumnFilterA;
        if (hasOnlySymbolKeys) {
            final IntList partitionByColumnIndexes = new IntList(listColumnFilterA.size());
            for (int i = 0, n = listColumnFilterA.size(); i < n; i++) {
                partitionByColumnIndexes.add(listColumnFilterA.getColumnIndexFactored(i));
            }
            final IntList copiedKeyValueCounts = keyValueCounts.size() == 0 ? null : new IntList(keyValueCounts);
            frame.commitResources(mark);
            return new LatestByAllSymbolsFilteredRecordCursorFactory(configuration, metadata, frames, partitionByColumnIndexes,
                    copiedKeyValueCounts, filter, columnIndexes, columnSizeShifts);
        }
        final RecordSink sink = RecordSinkFactory.getInstance(configuration, asm, metadata, listColumnFilterA);
        frame.commitResources(mark);
        return new LatestByAllFilteredRecordCursorFactory(configuration, metadata, frames,
                sink, frame.keyTypes, filter, columnIndexes, columnSizeShifts);
    }

    /**
     * Builds the parallel LATEST BY over forward page frames and an optional filter, which the frame owns from
     * {@code mark} on until this hands them to {@link AsyncLatestByRecordCursorFactory}.
     */
    private RecordCursorFactory generateLatestByAllParallel(
            GenerationFrame frame,
            int mark,
            ScanPlan scan,
            RecordMetadata metadata,
            PartitionFrameCursorFactory frames,
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable Function filter,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int poolWorkerCount = ParallelWorkers.count(executionContext);
        final int workerCount = Math.min(poolWorkerCount, AsyncLatestByRecordCursorFactory.MAX_WORKERS);
        final int maxInFlight = workerCount < poolWorkerCount ? workerCount : Integer.MAX_VALUE;
        assert workerCount > 0;
        assert frames.getOrder() == PartitionFrameCursorFactory.ORDER_ASC;
        final ListColumnFilter keyColumnFilter = frame.listColumnFilterA.copy();
        final ArrayColumnTypes keyColumnTypes = new ArrayColumnTypes().addAll(frame.keyTypes);
        final RecordCursorFactory base = frame.adopt(mark, frames, new PageFrameRecordCursorFactory(
                configuration,
                metadata,
                frames,
                new PageFrameRowCursorFactory(PartitionFrameCursorFactory.ORDER_ASC),
                false,
                null,
                true,
                columnIndexes,
                columnSizeShifts,
                true,
                false,
                false,
                workerCount
        ));
        final AsyncFilterResources filterResources;
        if (filter != null) {
            final PreparedFilter prepared = frame.pushPreparedFilter();
            Throwable primary = null;
            try {
                // Transfer filter ownership from the generation frame to PreparedFilter so
                // popPreparedFilter frees it exactly once if filter preparation fails.
                frame.untrack(mark, filter);
                prepared.of(scan.getResidual(), scan.getOutput(), filter, scan.isResidualJitEligible());
                filterGenerator.prepareParallel(frame, prepared, base, workerCount, executionContext);
                filterResources = prepared.adopt();
            } catch (Throwable th) {
                primary = th;
                throw th;
            } finally {
                frame.popPreparedFilter(primary);
            }
        } else {
            filterResources = new AsyncFilterResources();
        }
        frame.commitResources(mark);
        return new AsyncLatestByRecordCursorFactory(
                executionContext.getCairoEngine(),
                configuration,
                executionContext.getMessageBus(),
                asm,
                base,
                keyColumnFilter,
                keyColumnTypes,
                filterResources,
                workerCount,
                maxInFlight
        );
    }

    /**
     * Builds LATEST BY over a list of keys over the frames, both key lists and the filter, which the frame owns from
     * {@code mark} on until this hands them to the factory it builds.
     */
    private RecordCursorFactory generateLatestByKeyList(
            GenerationFrame frame,
            int mark,
            TableAccessInfo table,
            RecordMetadata metadata,
            PartitionFrameCursorFactory frames,
            int keyIndex,
            ObjList<Function> keys,
            ObjList<Function> excludedKeys,
            @Nullable Function filter,
            IntList columnIndexes,
            IntList columnSizeShifts,
            ScanPlan scan
    ) {
        final ScanPlan.IndexRead indexRead = scan.getIndexRead();
        if (indexRead == ScanPlan.IndexRead.NONE) {
            frame.commitResources(mark);
            return new LatestByDeferredListValuesFilteredRecordCursorFactory(configuration,
                    metadata, frames, keyIndex, keys, excludedKeys, filter, columnIndexes, columnSizeShifts);
        }
        assert excludedKeys.size() == 0;
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, excludedKeys));
        if (indexRead == ScanPlan.IndexRead.INDEX) {
            frame.commitResources(mark);
            return new LatestByValuesIndexedFilteredRecordCursorFactory(configuration,
                    metadata, frames, keyIndex, keys, filter, columnIndexes, columnSizeShifts);
        }
        final int readerKeyIndex = columnIndexes.getQuick(keyIndex);
        final int[] coveringMapping = ScanFactoryGenerator.buildCoveringMapping(table, readerKeyIndex, columnIndexes);
        frame.commitResources(mark);
        final RecordCursorFactory backup = scan.hasCoveringBackup()
                ? new LatestByValuesIndexedFilteredRecordCursorFactory(configuration, metadata,
                frames, keyIndex, keys, filter, columnIndexes, columnSizeShifts)
                : null;
        return new CoveringIndexRecordCursorFactory(metadata, frames, readerKeyIndex, null, columnIndexes,
                coveringMapping, keys, true, filter, null, backup, scan.isCoveringBackupSuppressed());
    }

    /**
     * Builds LATEST BY over a single key over the frames, the key and the filter, which the frame owns from
     * {@code mark} on until this hands them to the factory it builds.
     */
    private RecordCursorFactory generateLatestBySingleKey(
            GenerationFrame frame,
            int mark,
            TableAccessInfo table,
            RecordMetadata metadata,
            PartitionFrameCursorFactory frames,
            int keyIndex,
            Function key,
            @Nullable Function filter,
            IntList columnIndexes,
            IntList columnSizeShifts,
            ScanPlan scan
    ) {
        final ScanPlan.IndexRead indexRead = scan.getIndexRead();
        if (indexRead == ScanPlan.IndexRead.NONE) {
            frame.commitResources(mark);
            return new LatestByValueDeferredFilteredRecordCursorFactory(configuration, metadata, frames,
                    keyIndex, key, filter, columnIndexes, columnSizeShifts);
        }
        if (indexRead == ScanPlan.IndexRead.INDEX) {
            frame.commitResources(mark);
            return buildLatestByIndexScan(configuration, metadata, frames, keyIndex, key, filter, columnIndexes, columnSizeShifts);
        }
        final int readerKeyIndex = columnIndexes.getQuick(keyIndex);
        final int[] coveringMapping = ScanFactoryGenerator.buildCoveringMapping(table, readerKeyIndex, columnIndexes);
        frame.commitResources(mark);
        final RecordCursorFactory backup = scan.hasCoveringBackup()
                ? buildLatestByIndexScan(configuration, metadata, frames, keyIndex, key, filter, columnIndexes, columnSizeShifts)
                : null;
        return new CoveringIndexRecordCursorFactory(metadata, frames, readerKeyIndex, key, columnIndexes, coveringMapping,
                null, true, filter, null, backup, scan.isCoveringBackupSuppressed());
    }

    /**
     * Generates LATEST BY over a derived input; a table scan input takes the keyed scan path instead.
     */
    RecordCursorFactory generateLatestBy(GenerationFrame frame, LatestByPlan latest, SqlExecutionContext executionContext) throws SqlException {
        final LogicalPlan input = latest.getChild();
        // LATEST BY locates its timestamp by position; a declaration alone adds nothing.
        final RecordCursorFactory base = codeGenerator.generate(frame, PlanToFactoryRules.latestByBase(latest), executionContext);
        final int mark = frame.markResources();
        frame.own(base);
        try {
            final OutputSchema schema = input.getOutput();
            final ArrayColumnTypes keyTypes = frame.keyTypes;
            final ListColumnFilter listColumnFilterA = frame.listColumnFilterA;
            final RecordMetadata metadata = base.getMetadata();
            keyTypes.clear();
            listColumnFilterA.clear();
            for (int i = 0, n = latest.getKeyColumnIds().size(); i < n; i++) {
                final int index = schema.getColumnIndexById(latest.getKeyColumnIds().getQuick(i));
                keyTypes.add(metadata.getColumnType(index));
                listColumnFilterA.add(index + 1);
            }
            final RecordSink recordSink = RecordSinkFactory.getInstance(configuration, asm, metadata, listColumnFilterA);
            final int timestampIndex = schema.getColumnIndexById(latest.getTimestampColumnId());
            final LatestByPlan.Algorithm algorithm = latest.getAlgorithm();
            frame.commitResources(mark);
            return algorithm == LatestByPlan.Algorithm.MATERIALIZED
                    ? new LatestByRecordCursorFactory(configuration, base, recordSink, keyTypes, timestampIndex)
                    : new LatestByLightRecordCursorFactory(configuration, base, recordSink, keyTypes, timestampIndex,
                    algorithm == LatestByPlan.Algorithm.ASCENDING_LIGHT);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Builds the LATEST BY access path the scan records over the frames, the filter and the key functions, which the
     * frame owns from {@code mark} on until this hands them to the factory it builds.
     */
    RecordCursorFactory generateLatestByScan(
            GenerationFrame frame,
            int mark,
            ScanPlan scan,
            PartitionFrameCursorFactory frames,
            RecordMetadata queryMetadata,
            TableAccessInfo table,
            IntList columnIndexes,
            IntList columnSizeShifts,
            IntList keyColumnIds,
            @Nullable Function filter,
            ObjList<Function> keys,
            ObjList<Function> excludedKeys,
            SqlExecutionContext executionContext
    ) throws SqlException {
        tmpLongs.clear();
        if (scan.getWithin() != null) {
            PlanToFactoryRules.withinPrefixes(scan.getWithin(), scan.getOutput(), tmpLongs);
        }
        final ArrayColumnTypes keyTypes = frame.keyTypes;
        final ListColumnFilter listColumnFilterA = frame.listColumnFilterA;
        keyTypes.clear();
        listColumnFilterA.clear();
        for (int i = 0, n = keyColumnIds.size(); i < n; i++) {
            final int index = scan.getOutput().getColumnIndexById(keyColumnIds.getQuick(i));
            keyTypes.add(queryMetadata.getColumnType(index));
            listColumnFilterA.add(index + 1);
        }
        final int keyIndex = keyColumnIds.size() == 0 ? -1 : scan.getOutput().getColumnIndexById(keyColumnIds.getQuick(0));
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        return switch (accessPath) {
            case LATEST_BY_VALUE -> {
                assert keys.size() == 1 && excludedKeys.size() == 0;
                CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, excludedKeys));
                yield generateLatestBySingleKey(frame, mark, table, queryMetadata, frames, keyIndex, keys.getQuick(0), filter,
                        columnIndexes, columnSizeShifts, scan);
            }
            case LATEST_BY_VALUES ->
                    generateLatestByKeyList(frame, mark, table, queryMetadata, frames, keyIndex, keys, excludedKeys,
                            filter, columnIndexes, columnSizeShifts, scan);
            case LATEST_BY_ALL_INDEXED, LATEST_BY_STATIC_SYMBOL, LATEST_BY_SYMBOLS, LATEST_BY_ALL,
                 LATEST_BY_ALL_PARALLEL -> {
                assert keys.size() == 0 && excludedKeys.size() == 0;
                CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(Misc.freeObjListBestEffort(null, keys), excludedKeys));
                yield switch (accessPath) {
                    case LATEST_BY_ALL_INDEXED -> {
                        frame.commitResources(mark);
                        yield new LatestByAllIndexedRecordCursorFactory(executionContext.getCairoEngine(), configuration,
                                queryMetadata, frames, keyIndex, columnIndexes, columnSizeShifts, tmpLongs);
                    }
                    case LATEST_BY_STATIC_SYMBOL -> {
                        frame.commitResources(mark);
                        yield new LatestByDeferredListValuesFilteredRecordCursorFactory(
                                configuration, queryMetadata, frames, keyIndex, filter, columnIndexes, columnSizeShifts);
                    }
                    case LATEST_BY_ALL_PARALLEL ->
                            generateLatestByAllParallel(frame, mark, scan, queryMetadata, frames, columnIndexes,
                                    columnSizeShifts, filter, executionContext);
                    default ->
                            generateLatestByAll(frame, mark, queryMetadata, frames, columnIndexes, columnSizeShifts, filter,
                                    scan.getLatestKeyValueCounts(), accessPath == ScanPlan.AccessPath.LATEST_BY_SYMBOLS);
                };
            }
            default -> throw new IllegalStateException("scan access path is not a LATEST BY scan");
        };
    }
}
