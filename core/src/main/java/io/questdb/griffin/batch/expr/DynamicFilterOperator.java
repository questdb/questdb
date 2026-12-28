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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.LiveViewWalInput;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.griffin.batch.scan.LateFilterRows;
import io.questdb.griffin.batch.scan.MorselReader;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.function.LongConsumer;

/**
 * Vectorized runtime dynamic filter operator.
 * <p>
 * Supports all execution paths:
 * <ul>
 *   <li>Level 3 two-phase late materialization over {@link MorselReader} ({@link LateFilterRows}) across {@code mmap},
 *       {@code io}, and {@code direct_io}.</li>
 *   <li>Level 2B Parquet RLE dictionary filtering via {@link DictionaryConjuncts}.</li>
 *   <li>Fused native execution inside {@link NativeRun} ({@code Step::DynamicFilter}) on native {@code mmap} scans and
 *       Level 4 pipelines.</li>
 *   <li>Zero-copy {@code BYPASSED} pass-through, {@code EMPTY} short-circuit, and adaptive selectivity bypass with
 *       exponential backoff ({@code 1, 2, 4, ..., 64} batches when pass rate exceeds 50% after sampling 16 batches or
 *       32,768 rows, with periodic re-probing while active).</li>
 * </ul>
 */
final class DynamicFilterOperator implements BatchOperator, LiveViewWalInput.ScratchRetaining {
    private static final int ADAPTIVE_ACTIVE = 1;
    private static final int ADAPTIVE_RESTING = 2;
    private static final int ADAPTIVE_SAMPLING = 0;
    private static final int DEFAULT_ACTIVE_REPROBE_BATCHES = 64;
    private static final long DEFAULT_ACTIVE_REPROBE_ROWS = 131_072L;
    private static final int DEFAULT_MAX_REST_BATCHES = 64;
    private static final int DEFAULT_REPROBE_SAMPLE_BATCHES = 4;
    private static final long DEFAULT_REPROBE_SAMPLE_ROWS = 8_192L;
    private static final int DEFAULT_SAMPLE_BATCHES = 16;
    private static final long DEFAULT_SAMPLE_ROWS = 32_768L;

    private final IntList activeBindingIndices = new IntList();
    private final ObjList<IntList> bindingCompactKeyCols;
    private final ObjList<PhysicalDynamicFilter.Binding> bindings;
    private final int columnCount;
    private final @Nullable DictionaryConjuncts configuredDictionaries;
    private final @Nullable LateFilterRows configuredLateRows;
    private final KeptBlock descBlock;
    private final ObjList<RuntimeFilter> filters;
    private final ObjList<NativeDictionary> keyDictionaries;
    private final long[] localKept;
    private final long[] localTested;
    private final LongList mappingKeys = new LongList();
    private final ProbeScratchKept probeScratch;
    private final DirectIntList scratchSelection = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final ObjList<RuntimeFilter.ConsumerStats> stats;
    private final BatchTraits traits;
    private final IntList uniqueKeyColumns;
    private final IntList uniqueKeyTypes;

    private int activeBatchesRemaining;
    private long activeRowsRemaining;
    private long adaptiveBypassedBatches;
    private @Nullable LongConsumer adaptiveBypassObserver;
    private int adaptiveState;
    private int currentRestLimit;
    private @Nullable DictionaryConjuncts dictionaries;
    private boolean hasActiveFilters;
    private boolean hasEmptyFilter;
    private SymbolTableSource input;
    private boolean isAdaptiveBypassDisabled;
    private boolean isAnalyzed;
    private boolean isDictionaryFilterDeclined;
    private boolean isFiltersResolved;
    private boolean isPerRowProbeDisabled;
    private boolean isReprobing;
    private @Nullable LateFilterRows lateRows;
    private int restRemaining;
    private int sampleBatchThreshold;
    private long sampleRowThreshold;
    private int sampledBatches;
    private long sampledKept;
    private long sampledTested;
    private @Nullable SqlExecutionContext executionContext;
    private @Nullable MemoryTracker tracker;

    DynamicFilterOperator(
            int columnCount,
            BatchTraits traits,
            ObjList<PhysicalDynamicFilter.Binding> bindings,
            ObjList<RuntimeFilter> filters,
            ObjList<RuntimeFilter.ConsumerStats> stats,
            @Nullable IntHashSet lateColumns,
            boolean isParquetRead,
            @Nullable IntHashSet consumedColumns,
            boolean isLevel4,
            @Nullable ExecutionMemory driverMemory
    ) {
        this.columnCount = columnCount;
        this.traits = traits;
        this.bindings = bindings;
        this.filters = filters;
        this.stats = stats;
        this.configuredLateRows = lateColumns != null ? new LateFilterRows(lateColumns) : null;
        boolean hasSingleKey = false;
        for (int i = 0, n = bindings.size(); i < n; i++) {
            if (bindings.getQuick(i).keyColumns.size() == 1) {
                hasSingleKey = true;
                break;
            }
        }
        this.configuredDictionaries = isParquetRead && !isLevel4 && hasSingleKey
                ? new DictionaryConjuncts(bindings, filters, consumedColumns)
                : null;
        this.descBlock = new KeptBlock(driverMemory);
        this.probeScratch = new ProbeScratchKept(driverMemory);
        this.localKept = new long[bindings.size()];
        this.localTested = new long[bindings.size()];

        // Build compact unique key-column mapping once so execute() describes only key columns (O(K), zero allocs).
        this.uniqueKeyColumns = new IntList();
        this.uniqueKeyTypes = new IntList();
        this.keyDictionaries = new ObjList<>();
        this.bindingCompactKeyCols = new ObjList<>(bindings.size());
        for (int b = 0, nb = bindings.size(); b < nb; b++) {
            final PhysicalDynamicFilter.Binding binding = bindings.getQuick(b);
            final IntList compact = new IntList(binding.keyColumns.size());
            for (int k = 0, nk = binding.keyColumns.size(); k < nk; k++) {
                final int col = binding.keyColumns.getQuick(k);
                final int colType = binding.keyTypes.getQuick(k);
                int pos = -1;
                for (int u = 0, nu = uniqueKeyColumns.size(); u < nu; u++) {
                    if (uniqueKeyColumns.getQuick(u) == col) {
                        pos = u;
                        break;
                    }
                }
                if (pos < 0) {
                    pos = uniqueKeyColumns.size();
                    uniqueKeyColumns.add(col);
                    uniqueKeyTypes.add(colType);
                    keyDictionaries.add(ColumnType.isSymbol(colType) ? new NativeDictionary(driverMemory) : null);
                }
                compact.add(pos);
            }
            bindingCompactKeyCols.add(compact);
        }
    }

    @Override
    public boolean addReadColumns(IntHashSet columns) {
        if (configuredLateRows != null) {
            configuredLateRows.addColumns(columns);
            return true;
        }
        for (int i = 0, n = uniqueKeyColumns.size(); i < n; i++) {
            columns.add(uniqueKeyColumns.getQuick(i));
        }
        return true;
    }

    @Override
    public void addTo(NativeRun run) {
        assert isFiltersResolved;
        for (int i = 0, n = activeBindingIndices.size(); i < n; i++) {
            final int idx = activeBindingIndices.getQuick(i);
            final PhysicalDynamicFilter.Binding binding = bindings.getQuick(idx);
            final RuntimeFilter rf = filters.getQuick(idx);
            run.addDynamicFilter(columnCount, binding.keyColumns, binding.keyTypes, rf.getNativeHandle());
        }
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) {
        final SqlExecutionContext context = batchOpen.getExecutionContext();
        this.executionContext = context;
        this.input = input;
        this.tracker = context.getMemoryTracker();
        this.isAnalyzed = PlanAnalysis.of(context) != null;
        this.isFiltersResolved = false;
        this.hasActiveFilters = false;
        this.hasEmptyFilter = false;
        this.isPerRowProbeDisabled = false;
        this.activeBindingIndices.clear();
        for (int i = 0, n = localTested.length; i < n; i++) {
            localTested[i] = 0;
            localKept[i] = 0;
        }
        // Reset adaptive selectivity bypass state from hooks.
        final BatchTestHooks hooks = context.getCairoEngine().getBatchTestHooks();
        this.isAdaptiveBypassDisabled = hooks.isRuntimeFilterAdaptiveBypassDisabled();
        this.isDictionaryFilterDeclined = hooks.isDictionaryFilterDeclined();
        this.adaptiveBypassObserver = hooks.getRuntimeFilterAdaptiveBypassObserver();
        final int hookBatches = hooks.getRuntimeFilterSampleBatches();
        final long hookRows = hooks.getRuntimeFilterSampleRows();
        this.sampleBatchThreshold = hookBatches > 0 ? hookBatches : DEFAULT_SAMPLE_BATCHES;
        this.sampleRowThreshold = hookRows > 0 ? hookRows : DEFAULT_SAMPLE_ROWS;
        this.adaptiveState = isAdaptiveBypassDisabled ? ADAPTIVE_ACTIVE : ADAPTIVE_SAMPLING;
        this.activeBatchesRemaining = DEFAULT_ACTIVE_REPROBE_BATCHES;
        this.activeRowsRemaining = DEFAULT_ACTIVE_REPROBE_ROWS;
        this.isReprobing = false;
        this.sampledBatches = 0;
        this.sampledTested = 0;
        this.sampledKept = 0;
        this.currentRestLimit = 1;
        this.restRemaining = 0;
        this.adaptiveBypassedBatches = 0;

        scratchSelection.setMemoryTracker(tracker);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        descBlock.destroy();
        probeScratch.close();
        failure = Misc.freeObjListBestEffort(failure, keyDictionaries);
        keyDictionaries.clear();
        failure = Misc.freeBestEffort(failure, scratchSelection);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Disables two-phase late materialization before the first morsel is claimed when all attached runtime filters
     * are bypassed or empty.
     */
    void disableLateFilter() {
        lateRows = Misc.free(lateRows);
        if (dictionaries != null) {
            dictionaries.release();
            dictionaries = null;
        }
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (lateRows != null && lateRows.hasOutput()) {
            return emit(output);
        }
        if (!isFiltersResolved) {
            resolveFilters();
        }
        final int rowCount = input.getRowCount();
        if (rowCount == 0) {
            if (lateRows != null && lateRows.isKept()) {
                final BatchMapping selection = output.getIntList(0);
                selection.clear();
                if (lateRows.collect(input, selection, false)) {
                    return emit(output);
                }
            }
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        if (hasEmptyFilter) {
            if (lateRows != null && lateRows.isKept()) {
                final BatchMapping selection = output.getIntList(0);
                selection.clear();
                if (lateRows.collect(input, selection, false)) {
                    return emit(output);
                }
            }
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        if (!hasActiveFilters) {
            return passThroughAll(input, output, rowCount);
        }

        // Handle Parquet RLE dictionary results BEFORE adaptive resting so dictionary-dropped rows are never bypassed.
        final boolean isDictTested = dictionaries != null && dictionaries.isApplied();
        final boolean isAllActiveDictDecided = isDictTested && isAllActiveProvenByDictionaries();
        final int activeCount = activeBindingIndices.size();
        if (isAllActiveDictDecided && !dictionaries.isRangeWithDroppedRows()) {
            if (isAnalyzed) {
                for (int a = 0; a < activeCount; a++) {
                    final int idx = activeBindingIndices.getQuick(a);
                    localTested[idx] += rowCount;
                    localKept[idx] += rowCount;
                }
            }
            return passThroughAll(input, output, rowCount);
        }

        final BatchMapping outputSelection = output.getIntList(0);
        outputSelection.clear();
        if (isAllActiveDictDecided) {
            final int kept = dictionaries.collectKeptBatchRows(rowCount, outputSelection);
            if (isAnalyzed) {
                for (int a = 0; a < activeCount; a++) {
                    final int idx = activeBindingIndices.getQuick(a);
                    localTested[idx] += rowCount;
                    localKept[idx] += kept;
                }
            }
            if (lateRows != null && lateRows.collect(input, outputSelection, false)) {
                return emit(output);
            }
            if (kept == rowCount) {
                output.slice(input, 0, rowCount);
            } else {
                BatchView.select(input, outputSelection, output, mappingKeys);
            }
            return Progress.NEED_INPUT;
        }

        if (isPerRowProbeDisabled) {
            if (isDictTested && dictionaries.isRangeWithDroppedRows()) {
                final int kept = dictionaries.collectKeptBatchRows(rowCount, outputSelection);
                if (isAnalyzed) {
                    recordDictProvenRowStats(rowCount, kept);
                }
                if (lateRows != null && lateRows.collect(input, outputSelection, false)) {
                    return emit(output);
                }
                if (kept == 0) {
                    output.setRowCount(0);
                } else if (kept == rowCount) {
                    output.slice(input, 0, rowCount);
                } else {
                    BatchView.select(input, outputSelection, output, mappingKeys);
                }
                return Progress.NEED_INPUT;
            }
            return passThroughAll(input, output, rowCount);
        }

        // Check adaptive selectivity bypass rest period (skipping only remaining non-dictionary-proven probes).
        if (adaptiveState == ADAPTIVE_RESTING) {
            if (restRemaining > 0) {
                restRemaining--;
                adaptiveBypassedBatches++;
                if (isDictTested && dictionaries.isRangeWithDroppedRows()) {
                    final int kept = dictionaries.collectKeptBatchRows(rowCount, outputSelection);
                    if (isAnalyzed) {
                        recordDictProvenRowStats(rowCount, kept);
                    }
                    if (lateRows != null && lateRows.collect(input, outputSelection, false)) {
                        return emit(output);
                    }
                    if (kept == 0) {
                        output.setRowCount(0);
                    } else if (kept == rowCount) {
                        output.slice(input, 0, rowCount);
                    } else {
                        BatchView.select(input, outputSelection, output, mappingKeys);
                    }
                    return Progress.NEED_INPUT;
                }
                return passThroughAll(input, output, rowCount);
            }
            // Rest finished: re-enter sampling for a short probe window.
            enterReprobe();
        } else if (adaptiveState == ADAPTIVE_ACTIVE && !isAdaptiveBypassDisabled) {
            activeBatchesRemaining--;
            activeRowsRemaining -= rowCount;
            if (activeBatchesRemaining <= 0 || activeRowsRemaining <= 0) {
                enterReprobe();
            }
        }

        // Count how many active filters still need per-row probing (skipping those proven by RLE dictionary).
        int remainingProbes = 0;
        for (int a = 0; a < activeCount; a++) {
            final int bindingIdx = activeBindingIndices.getQuick(a);
            if (!isDictTested || !dictionaries.isRfBindingProven(bindingIdx)) {
                remainingProbes++;
            }
        }

        int kept = rowCount;
        boolean hasDictRowStats = false;
        boolean isDictEliminated = false;
        boolean isProbeOom = false;
        try {
            final long scratchPtr = probeScratch.open(executionContext);
            final long colDescsAddr = describeKeyColumns(input);

            DirectIntList inSel = null;
            int inSelCount = -1;
            if (isDictTested && dictionaries.isRangeWithDroppedRows()) {
                final DirectIntList initialTarget = (remainingProbes & 1) == 0 ? outputSelection : scratchSelection;
                kept = dictionaries.collectKeptBatchRows(rowCount, initialTarget);
                if (isAnalyzed) {
                    recordDictProvenRowStats(rowCount, kept);
                    hasDictRowStats = true;
                }
                if (kept == 0) {
                    outputSelection.clear();
                    isDictEliminated = true;
                } else {
                    inSel = initialTarget;
                    inSelCount = kept;
                }
            }

            if (kept > 0) {
                // Alternate destination buffers so the final active filter writes directly into outputSelection (zero memcpy).
                boolean isWritingToOutput = (remainingProbes & 1) == 1;
                for (int a = 0; a < activeCount; a++) {
                    final int bindingIdx = activeBindingIndices.getQuick(a);
                    if (isDictTested && dictionaries.isRfBindingProven(bindingIdx)) {
                        continue;
                    }
                    final RuntimeFilter rf = filters.getQuick(bindingIdx);
                    final IntList compactKeys = bindingCompactKeyCols.getQuick(bindingIdx);
                    final long keyColsAddr = writeKeyIndices(colDescsAddr, compactKeys);
                    final DirectIntList targetSel = isWritingToOutput ? outputSelection : scratchSelection;
                    targetSel.clear();
                    targetSel.ensureCapacity(kept);
                    final int testedHere = kept;
                    kept = NativeRuntimeFilters.probe(
                            rf.getNativeHandle(),
                            colDescsAddr,
                            uniqueKeyColumns.size(),
                            keyColsAddr,
                            compactKeys.size(),
                            rowCount,
                            inSel != null ? inSel.getAddress() : 0L,
                            inSelCount,
                            targetSel.getAddress(),
                            (int) targetSel.getCapacity(),
                            scratchPtr
                    );
                    targetSel.setPos(kept);
                    if (isAnalyzed) {
                        localTested[bindingIdx] += testedHere;
                        localKept[bindingIdx] += kept;
                    }
                    if (kept == 0) {
                        outputSelection.clear();
                        break;
                    }
                    inSel = targetSel;
                    inSelCount = kept;
                    isWritingToOutput = !isWritingToOutput;
                }
            }
        } catch (CairoException e) {
            if (!e.isOutOfMemory()) {
                throw e;
            }
            disablePerRowProbeForOom();
            isProbeOom = true;
        }

        if (isProbeOom) {
            if (isDictTested && dictionaries.isRangeWithDroppedRows()) {
                kept = dictionaries.collectKeptBatchRows(rowCount, outputSelection);
                if (isAnalyzed && !hasDictRowStats) {
                    recordDictProvenRowStats(rowCount, kept);
                }
                if (lateRows != null && lateRows.collect(input, outputSelection, false)) {
                    return emit(output);
                }
                if (kept == 0) {
                    output.setRowCount(0);
                } else if (kept == rowCount) {
                    output.slice(input, 0, rowCount);
                } else {
                    BatchView.select(input, outputSelection, output, mappingKeys);
                }
                return Progress.NEED_INPUT;
            }
            return passThroughAll(input, output, rowCount);
        }

        if (isDictEliminated) {
            if (lateRows != null && lateRows.collect(input, outputSelection, false)) {
                return emit(output);
            }
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }

        // Update adaptive selectivity controller during sampling.
        if (adaptiveState == ADAPTIVE_SAMPLING) {
            sampledBatches++;
            sampledTested += rowCount;
            sampledKept += kept;
            final int batchLimit = isReprobing
                    ? Math.min(sampleBatchThreshold, DEFAULT_REPROBE_SAMPLE_BATCHES)
                    : sampleBatchThreshold;
            final long rowLimit = isReprobing
                    ? Math.min(sampleRowThreshold, DEFAULT_REPROBE_SAMPLE_ROWS)
                    : sampleRowThreshold;
            if (sampledBatches >= batchLimit || sampledTested >= rowLimit) {
                // Pass rate > 50% (kept / tested > 0.50) -> enter exponential backoff rest.
                if (sampledKept * 2L > sampledTested) {
                    adaptiveState = ADAPTIVE_RESTING;
                    restRemaining = currentRestLimit;
                    currentRestLimit = Math.min(currentRestLimit << 1, DEFAULT_MAX_REST_BATCHES);
                } else {
                    adaptiveState = ADAPTIVE_ACTIVE;
                    activeBatchesRemaining = DEFAULT_ACTIVE_REPROBE_BATCHES;
                    activeRowsRemaining = DEFAULT_ACTIVE_REPROBE_ROWS;
                    currentRestLimit = 1;
                }
                isReprobing = false;
            }
        }

        if (lateRows != null && lateRows.collect(input, outputSelection, false)) {
            return emit(output);
        }
        if (kept == 0) {
            output.setRowCount(0);
        } else if (kept == rowCount) {
            output.slice(input, 0, rowCount);
        } else {
            BatchView.select(input, outputSelection, output, mappingKeys);
        }
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasEmptyRuntimeFilter() {
        for (int i = 0, n = filters.size(); i < n; i++) {
            if (filters.getQuick(i).isEmpty()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        for (int i = 0, n = filters.size(); i < n; i++) {
            final RuntimeFilter rf = filters.getQuick(i);
            if (rf.isUnbuilt() && RuntimeFilter.contains(candidates, rf)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isDynamicFilter() {
        return true;
    }

    @Override
    public boolean isApart() {
        if (!hasActiveFilters || isPerRowProbeDisabled) {
            return true;
        }
        return isAnalyzed
                || adaptiveState != ADAPTIVE_ACTIVE
                || (lateRows != null && lateRows.isKept())
                || (dictionaries != null && dictionaries.isApplied());
    }

    @Override
    public void noteFusedRows(int rowCount) {
        if (adaptiveState == ADAPTIVE_ACTIVE && !isAdaptiveBypassDisabled) {
            activeBatchesRemaining--;
            activeRowsRemaining -= rowCount;
            if (activeBatchesRemaining <= 0 || activeRowsRemaining <= 0) {
                enterReprobe();
            }
        }
    }

    @Override
    public boolean isNative() {
        if (!isFiltersResolved) {
            resolveFilters();
        }
        if (hasEmptyFilter || !hasActiveFilters || isPerRowProbeDisabled) {
            return false;
        }
        for (int i = 0, n = activeBindingIndices.size(); i < n; i++) {
            if (filters.getQuick(activeBindingIndices.getQuick(i)).getNativeHandle() == 0) {
                return false;
            }
        }
        return true;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public boolean prepareInput() {
        resolveFilters();
        if (hasEmptyFilter) {
            disableLateFilter();
            return !traits.hasEarlyEnd();
        }
        if (!hasActiveFilters) {
            disableLateFilter();
            return true;
        }
        if (input instanceof MorselReader reader) {
            try {
                if (configuredDictionaries != null && !isDictionaryFilterDeclined && hasActiveSingleKeyFilter()) {
                    configuredDictionaries.open(tracker);
                    dictionaries = configuredDictionaries;
                    reader.openDictionaries(dictionaries);
                }
                if (configuredLateRows != null) {
                    lateRows = configuredLateRows;
                    reader.openLateFilter(lateRows, tracker);
                }
            } catch (CairoException e) {
                if (e.isOutOfMemory()) {
                    reader.openDictionaries(null);
                    if (lateRows != null) {
                        lateRows = Misc.free(lateRows);
                    }
                    reader.closeLateFilter();
                    if (dictionaries != null) {
                        dictionaries.release();
                        dictionaries = null;
                    }
                    disablePerRowProbeForOom();
                    hasActiveFilters = false;
                    activeBindingIndices.clear();
                    return true;
                }
                throw e;
            }
        }
        return true;
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        if (dictionaries != null) {
            dictionaries.readEvidence(sink);
        }
    }

    @Override
    public boolean readsLongBatches() {
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseScratch(failure, false);
    }

    @Override
    public @Nullable Throwable releaseScratch(@Nullable Throwable failure, boolean retainScratch) {
        if (isAnalyzed) {
            for (int i = 0, n = stats.size(); i < n; i++) {
                final RuntimeFilter.ConsumerStats s = stats.getQuick(i);
                final long extraTested = dictionaries != null ? dictionaries.getDictSkippedRowCount(i) : 0;
                s.addRowStats(localKept[i], localTested[i] + extraTested);
                localKept[i] = 0;
                localTested[i] = 0;
            }
            if (adaptiveBypassedBatches > 0) {
                for (int a = 0, na = activeBindingIndices.size(); a < na; a++) {
                    stats.getQuick(activeBindingIndices.getQuick(a)).addAdaptiveBypassedBatches(adaptiveBypassedBatches);
                }
            }
        }
        if (adaptiveBypassObserver != null && adaptiveBypassedBatches > 0) {
            adaptiveBypassObserver.accept(adaptiveBypassedBatches);
        }
        adaptiveBypassedBatches = 0;
        adaptiveBypassObserver = null;
        if (dictionaries != null) {
            dictionaries.release();
            dictionaries = null;
        }
        failure = NativeDictionary.releaseAll(keyDictionaries, failure);
        if (!retainScratch) {
            probeScratch.release();
            descBlock.release();
            scratchSelection.close();
            scratchSelection.setMemoryTracker(null);
        } else {
            scratchSelection.clear();
        }
        lateRows = Misc.free(lateRows);
        mappingKeys.clear();
        activeBindingIndices.clear();
        isFiltersResolved = false;
        hasActiveFilters = false;
        hasEmptyFilter = false;
        isPerRowProbeDisabled = false;
        isAnalyzed = false;
        input = null;
        executionContext = null;
        tracker = null;
        return failure;
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }

    private void disablePerRowProbeForOom() {
        isPerRowProbeDisabled = true;
        probeScratch.release();
        descBlock.release();
        scratchSelection.close();
        NativeDictionary.releaseAll(keyDictionaries, null);
    }

    private long describeKeyColumns(BatchView batch) {
        final int keyColCount = uniqueKeyColumns.size();
        int maxKeys = 1;
        for (int i = 0, n = bindings.size(); i < n; i++) {
            maxKeys = Math.max(maxKeys, bindings.getQuick(i).keyColumns.size());
        }
        final long bytes = (long) keyColCount * NativeExpressions.COLUMN_DESC_SIZE + (long) maxKeys * Integer.BYTES;
        final long addr = descBlock.get(bytes, tracker);
        for (int i = 0; i < keyColCount; i++) {
            final int colIdx = uniqueKeyColumns.getQuick(i);
            final int colType = uniqueKeyTypes.getQuick(i);
            final ColumnView column = batch.getColumn(colIdx);
            final long descriptor = addr + (long) i * NativeExpressions.COLUMN_DESC_SIZE;
            column.describe(descriptor, colType);
            if (ColumnType.isSymbol(colType)) {
                Unsafe.putLong(
                        descriptor + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET,
                        keyDictionaries.getQuick(i).describe(column, tracker)
                );
            }
        }
        return addr;
    }

    private Progress emit(BatchView output) {
        lateRows.emit(output);
        return lateRows.hasOutput() ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    private void enterReprobe() {
        adaptiveState = ADAPTIVE_SAMPLING;
        isReprobing = true;
        sampledBatches = 0;
        sampledTested = 0;
        sampledKept = 0;
    }

    private Progress passThroughAll(BatchView input, BatchView output, int rowCount) {
        if (lateRows != null && lateRows.isKept() && lateRows.collectAll(input, output)) {
            return emit(output);
        }
        output.slice(input, 0, rowCount);
        return Progress.NEED_INPUT;
    }

    private void recordDictProvenRowStats(int tested, int kept) {
        boolean hasAttributed = false;
        for (int a = 0, n = activeBindingIndices.size(); a < n; a++) {
            final int idx = activeBindingIndices.getQuick(a);
            if (dictionaries.isRfBindingProven(idx)) {
                localTested[idx] += tested;
                localKept[idx] += kept;
                hasAttributed = true;
            }
        }
        if (!hasAttributed && activeBindingIndices.size() > 0) {
            final int idx = activeBindingIndices.getQuick(0);
            localTested[idx] += tested;
            localKept[idx] += kept;
        }
    }

    private void resolveFilters() {
        activeBindingIndices.clear();
        hasEmptyFilter = false;
        hasActiveFilters = false;
        for (int i = 0, n = filters.size(); i < n; i++) {
            final RuntimeFilter rf = filters.getQuick(i);
            final int state = rf.getState();
            if (state == NativeRuntimeFilters.STATE_EMPTY) {
                hasEmptyFilter = true;
                hasActiveFilters = false;
                activeBindingIndices.clear();
                isFiltersResolved = true;
                return;
            }
            if (state == NativeRuntimeFilters.STATE_READY || state == NativeRuntimeFilters.STATE_MINMAX_ONLY) {
                activeBindingIndices.add(i);
                hasActiveFilters = true;
            }
        }
        isFiltersResolved = true;
    }

    private boolean hasActiveSingleKeyFilter() {
        for (int i = 0, n = activeBindingIndices.size(); i < n; i++) {
            final int idx = activeBindingIndices.getQuick(i);
            if (bindings.getQuick(idx).keyColumns.size() == 1 && filters.getQuick(idx).getNativeHandle() != 0) {
                return true;
            }
        }
        return false;
    }

    private boolean isAllActiveProvenByDictionaries() {
        final int n = activeBindingIndices.size();
        if (n == 0 || dictionaries == null) {
            return false;
        }
        for (int i = 0; i < n; i++) {
            if (!dictionaries.isRfBindingProven(activeBindingIndices.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private long writeKeyIndices(long colDescsAddr, IntList compactKeys) {
        final long addr = colDescsAddr + (long) uniqueKeyColumns.size() * NativeExpressions.COLUMN_DESC_SIZE;
        for (int i = 0, n = compactKeys.size(); i < n; i++) {
            Unsafe.putInt(addr + (long) i * Integer.BYTES, compactKeys.getQuick(i));
        }
        return addr;
    }

    private static final class ProbeScratchKept extends KeptDriver {
        ProbeScratchKept(@Nullable ExecutionMemory memory) {
            super(memory, MemoryTag.NATIVE_DEFAULT);
        }

        @Override
        public long create(long allocator) {
            return NativeRuntimeFilters.createProbeScratch(allocator);
        }

        @Override
        public void destroy(long address) {
            NativeRuntimeFilters.destroyProbeScratch(address);
        }

        @Override
        public void renew(long address, long excess) {
            NativeRuntimeFilters.renewProbeScratch(address, excess);
        }
    }
}
