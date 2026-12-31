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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.GenerationFault;
import io.questdb.griffin.IntervalExtractor;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.PerWorkerFunctionList;
import io.questdb.griffin.engine.join.DomainKeepingEmptyRecordCursorFactory;
import io.questdb.griffin.engine.join.JoinKeyTable;
import io.questdb.griffin.engine.join.SharedRecordCursorFactory;
import io.questdb.griffin.engine.table.MasterSuffixRows;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.engine.window.WindowMapSpec;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.RetainedCapacity;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

/**
 * State of one {@link SqlCodeGenerator#generate} call. Function instantiation can compile a
 * sub-query, which re-enters generation before the outer call finishes, so the generator keeps
 * one frame per nesting depth and passes it explicitly to the operator generators, which keep
 * no state across a nested generation. The frame owns the map key and value types, the two
 * column filters, the symbol-as-string set and the join key layout that an operator fills before
 * it instantiates functions and reads after, so a sub-query generated in between, one frame
 * deeper, cannot overwrite them.
 */
final class GenerationFrame implements Closeable, Mutable {
    private static final String FREED_SHARED_FACTORY = "shared cursor reads a factory the generator freed";
    private static final int RESOURCE_CLOSEABLE = 0;
    private static final int RESOURCE_CLOSEABLE_LIST = 1;
    private static final int RESOURCE_PER_WORKER_LIST = 2;
    private static final int RESOURCE_SHARED_FUNC_LISTS = 3;
    final UniqueColumnNames columnNames = new UniqueColumnNames();
    final IntList columnReferenceCounts = new IntList();
    final ObjList<BoundExpression> expressions = new ObjList<>();
    final ObjList<Function> functions = new ObjList<>(2);
    final ObjList<JoinKeyLayout> horizonKeys = new ObjList<>();
    final IntList intListA = new IntList();
    final IntList intListB = new IntList();
    final IntList intListC = new IntList();
    final IntervalExtractor intervals;
    final JoinKeyLayout joinKeys;
    final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
    final ListColumnFilter listColumnFilterA = new ListColumnFilter();
    final ListColumnFilter listColumnFilterB = new ListColumnFilter();
    final IntList masterSymbolColumns = new IntList();
    final CodegenSupport.ProjectedSelection projectedSelection = new CodegenSupport.ProjectedSelection();
    final GenericRecordMetadata projectionScopeMetadata = new GenericRecordMetadata();
    final IntList sampleByFirstLastIndexes = new IntList();
    final IntList sampleByFirstLastKinds = new IntList();
    final IntList sampleByFirstLastPositions = new IntList();
    final IntList sampleByGroupByPositions = new IntList();
    final OutputSchema schema = new OutputSchema();
    final IntList slaveSymbolColumns = new IntList();
    final BitSet symbolAsString = new BitSet();
    final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
    final IntList windowFunctionPositions = new IntList();
    final ObjObjHashMap<IntList, WindowFactoryGenerator.SortGroup> windowGroups = new ObjObjHashMap<>();
    final ObjList<TableColumnMetadata> windowMetadata = new ObjList<>();
    final ObjList<TableColumnMetadata> windowOutputColumns = new ObjList<>();
    final WindowFactoryGenerator.WindowPartitionKeys windowPartitionKeys = new WindowFactoryGenerator.WindowPartitionKeys();
    final ObjList<WindowFunction> windowSpecFunctions = new ObjList<>();
    final ObjList<WindowMapSpec> windowSpecs = new ObjList<>();
    // The key tables of the later INNER join steps that outer steps read, see JoinInput.getKeyTableStep(), until the
    // generator builds those steps: keyTableSteps holds each step, keyTables its table.
    private final ObjList<JoinInput> keyTableSteps = new ObjList<>();
    private final ObjList<JoinKeyTable> keyTables = new ObjList<>();
    private final IntList ownedResourceKinds = new IntList();
    private final ObjList<Object> ownedResources = new ObjList<>();
    /**
     * The entries of the decorrelation domains whose factories a read built before the generator reached them, which
     * the frame owns until the generator reaches them, see {@link #claimProducer}.
     */
    private final IntList pendingProducers = new IntList();
    /**
     * The scan of each of {@link #placements} that is one, null for a decorrelation domain.
     */
    private final ObjList<ScanPlan> placedScans = new ObjList<>();
    /**
     * The table of each of {@link #placedScans}, null for a decorrelation domain.
     */
    private final ObjList<PlanTable> placedTables = new ObjList<>();
    /**
     * What the generator placed in the factory tree, in the order it placed it, see {@link #placementMark}: the entry
     * of a decorrelation domain, or -1 for a scan of a table, which {@link #placedScans} holds at the same index.
     */
    private final IntList placements = new IntList();
    private final ObjList<PreparedFilter> preparedFilters = new ObjList<>();
    private final IntList projectionReferenceCounts = new IntList();
    private final IntList projectionReferenceOffsets = new IntList();
    private final ObjList<ProjectPlan> projectionReferencePlans = new ObjList<>();
    private final ObjList<TableColumnMetadata> projectionSlotColumns = new ObjList<>();
    private final RetainedCapacity retainedColumnRefCounts = new RetainedCapacity(OutputSchema.MAX_RETAINED_CAPACITY);
    private final RetainedCapacity retainedProjectionPlans = new RetainedCapacity(OutputSchema.MAX_RETAINED_CAPACITY);
    private final RetainedCapacity retainedProjectionRefCounts = new RetainedCapacity(OutputSchema.MAX_RETAINED_CAPACITY);
    private final RetainedCapacity retainedSchemaColumns = new RetainedCapacity(OutputSchema.MAX_RETAINED_CAPACITY);
    private final RetainedCapacity retainedSlotColumns = new RetainedCapacity(OutputSchema.MAX_RETAINED_CAPACITY);
    /**
     * The next shared id of the factory at each entry.
     */
    private final IntList sharedConsumerCounts = new IntList();
    /**
     * The entry of the factory each of {@link #sharedConsumers} reads.
     */
    private final IntList sharedConsumerEntries = new IntList();
    /**
     * The shared cursors the frame handed out, see {@link #shareCursor}.
     */
    private final ObjList<SharedRecordCursorFactory> sharedConsumers = new ObjList<>();
    /**
     * The factory the frame built for each of {@link #sharedPlans}.
     */
    private final ObjList<RecordCursorFactory> sharedFactories = new ObjList<>();
    /**
     * The plans whose factories the frame built and other consumers may share, one entry each: the input of each join
     * input, which source reads share, the head of each set operation that a build of a source read's source again
     * reads, see {@link io.questdb.griffin.plan.logical.SetOperationPlan#isHeadShared()}, and each decorrelation domain
     * with readers.
     */
    private final ObjList<LogicalPlan> sharedPlans = new ObjList<>();
    /**
     * Whether the generator builds the master input of {@link #masterSuffixJoin}, the only build that may take
     * {@link #masterSuffixLimit}, see {@link FilterFactoryGenerator#instantiateMasterSuffixLimit}.
     */
    boolean isMasterSuffixMasterBuilding;
    /**
     * The MASTER_SUFFIX LIMIT the join is generated for until the generator builds the last rows read of the join's
     * master scan, see {@link #masterSuffixScan}; null otherwise.
     */
    LimitPlan masterSuffixLimit;
    /**
     * The rows of {@link #masterSuffixScan}, which the LIMIT over the join controls; null until the generator builds the
     * scan.
     */
    MasterSuffixRows masterSuffixRows;
    /**
     * The join under {@link #masterSuffixLimit}, see {@link PlanToFactoryRules#masterSuffixJoin}.
     */
    JoinPlan masterSuffixJoin;
    /**
     * The master scan of the join under {@link #masterSuffixLimit}.
     */
    ScanPlan masterSuffixScan;
    private int peakColumnRefCounts;
    private int peakProjectionPlans;
    private int peakProjectionRefCounts;
    private int peakSchemaColumns;
    private int peakSlotColumns;
    private int preparedFilterCount;

    GenerationFrame(CairoConfiguration configuration) {
        this.intervals = new IntervalExtractor(configuration);
        // Frame owns its own symbol-key scratch lists so nested generations never alias CompilerTemporaries.
        this.joinKeys = new JoinKeyLayout(listColumnFilterA, listColumnFilterB, keyTypes, intListA, intListB, symbolAsString,
                masterSymbolColumns, slaveSymbolColumns);
    }

    @Override
    public void clear() {
        Throwable failure = Misc.clearBestEffort(null, intervals);
        horizonKeys.clear();
        intListA.clear();
        intListB.clear();
        intListC.clear();
        masterSymbolColumns.clear();
        sampleByFirstLastIndexes.clear();
        sampleByFirstLastKinds.clear();
        sampleByFirstLastPositions.clear();
        sampleByGroupByPositions.clear();
        slaveSymbolColumns.clear();
        windowFunctionPositions.clear();
        keyTypes.clear();
        valueTypes.clear();
        listColumnFilterA.clear();
        listColumnFilterB.clear();
        functions.clear();
        symbolAsString.clear();
        joinKeys.clear();
        keyTableSteps.clear();
        keyTables.clear();
        isMasterSuffixMasterBuilding = false;
        masterSuffixJoin = null;
        masterSuffixLimit = null;
        masterSuffixRows = null;
        masterSuffixScan = null;
        expressions.clear();
        peakSchemaColumns = Math.max(peakSchemaColumns, schema.getColumnCount());
        schema.clear();
        columnNames.clear();
        peakColumnRefCounts = Math.max(peakColumnRefCounts, columnReferenceCounts.size());
        columnReferenceCounts.clear();
        peakProjectionPlans = Math.max(peakProjectionPlans, projectionReferencePlans.size());
        projectionReferencePlans.clear();
        projectionReferenceOffsets.clear();
        peakProjectionRefCounts = Math.max(peakProjectionRefCounts, projectionReferenceCounts.size());
        projectionReferenceCounts.clear();
        failure = releaseResources(0, failure);
        failure = freePendingProducers(failure);
        placements.clear();
        placedScans.clear();
        placedTables.clear();
        sharedConsumerCounts.clear();
        sharedConsumerEntries.clear();
        sharedConsumers.clear();
        sharedFactories.clear();
        sharedPlans.clear();
        projectedSelection.clear();
        projectionScopeMetadata.clear();
        windowGroups.clear();
        windowMetadata.clear();
        windowOutputColumns.clear();
        windowPartitionKeys.clear();
        windowSpecFunctions.clear();
        windowSpecs.clear();
        for (int i = 0; i < preparedFilterCount; i++) {
            failure = Misc.freeBestEffort(failure, preparedFilters.getQuick(i));
        }
        preparedFilterCount = 0;
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void close() {
        clear();
    }

    @TestOnly
    int getColumnRefCountCapacity() {
        return columnReferenceCounts.capacity();
    }

    @TestOnly
    int getProjectionPlanCapacity() {
        return projectionReferencePlans.capacity();
    }

    @TestOnly
    int getProjectionRefCountCapacity() {
        return projectionReferenceCounts.capacity();
    }

    @TestOnly
    int getSchemaCapacity() {
        return schema.getCapacity();
    }

    @TestOnly
    int getSlotColumnCapacity() {
        return projectionSlotColumns.capacity();
    }

    @TestOnly
    int getSlotColumnCount() {
        return projectionSlotColumns.size();
    }

    void trimRetainedCapacity() {
        schema.clearAndTrim(retainedSchemaColumns.endUseMaxCapacity(peakSchemaColumns));
        columnReferenceCounts.clearAndTrim(retainedColumnRefCounts.endUseMaxCapacity(peakColumnRefCounts));
        final int projectionPlansLimit = retainedProjectionPlans.endUseMaxCapacity(peakProjectionPlans);
        if (projectionReferencePlans.capacity() > projectionPlansLimit) {
            projectionReferencePlans.restoreInitialCapacity();
        }
        projectionReferenceOffsets.clearAndTrim(projectionPlansLimit);
        projectionReferenceCounts.clearAndTrim(retainedProjectionRefCounts.endUseMaxCapacity(peakProjectionRefCounts));
        if (projectionSlotColumns.capacity() > retainedSlotColumns.endUseMaxCapacity(peakSlotColumns)) {
            projectionSlotColumns.restoreInitialCapacity();
        }
        peakSchemaColumns = 0;
        peakColumnRefCounts = 0;
        peakProjectionPlans = 0;
        peakProjectionRefCounts = 0;
        peakSlotColumns = 0;
    }

    /**
     * Records the factory a domain read built for its producer before the generator reached the producer; the frame
     * owns it once this returns, until {@link #claimProducer}, and the caller owns it on failure. Returns its entry.
     */
    int addPendingProducer(LogicalPlan producer, RecordCursorFactory factory) {
        final int entry = addShared(producer, factory);
        pendingProducers.add(entry);
        return entry;
    }

    /**
     * Records the factory the frame built for a plan other consumers may share, once; returns its entry.
     */
    int addShared(LogicalPlan plan, RecordCursorFactory factory) {
        final int entry = sharedPlans.indexOf(plan);
        if (entry > -1) {
            return entry;
        }
        sharedPlans.add(plan);
        sharedFactories.add(factory);
        sharedConsumerCounts.add(1);
        return sharedPlans.size() - 1;
    }

    /**
     * Hands the factory a domain read built for the producer at {@code entry} over to the producer's place in the
     * factory tree, see {@link #placeProducer}.
     */
    RecordCursorFactory claimProducer(int entry) {
        final int index = pendingProducers.indexOf(entry, 0, pendingProducers.size());
        if (index < 0) {
            throw new IllegalStateException("decorrelation domain is generated twice");
        }
        place(entry, null, null);
        pendingProducers.removeIndex(index);
        return sharedFactories.getQuick(entry);
    }

    /**
     * Fails a generation that left the factory of a decorrelation domain to no place in the factory tree, freeing it
     * with {@code factory}, the tree, and one that freed a factory a shared cursor the tree keeps reads: a subtree the
     * generator replaced with an empty factory held it. It asserts that the factory of each GROUP BY handed out as
     * many shared cursors as operator planning counted, see {@link #isSharedCursorCounted}.
     */
    RecordCursorFactory claimedTree(RecordCursorFactory factory) {
        if (pendingProducers.size() > 0) {
            final IllegalStateException failure = new IllegalStateException("decorrelation domain read without its domain");
            Misc.free(factory, failure);
            freePendingProducers(failure);
            throw failure;
        }
        for (int i = 0, n = sharedConsumers.size(); i < n; i++) {
            if (!sharedConsumers.getQuick(i).isClosed() && isFreed(sharedFactories.getQuick(sharedConsumerEntries.getQuick(i)))) {
                final IllegalStateException failure = new IllegalStateException(FREED_SHARED_FACTORY);
                Misc.free(factory, failure);
                throw failure;
            }
        }
        assert isSharedCursorCounted() : "GROUP BY hands out other shared cursors than operator planning counted";
        return factory;
    }

    /**
     * Whether the factory of each GROUP BY the frame shares, unless the generator freed it, handed out as many shared
     * cursors as operator planning counted, see {@link AggregatePlan#getSharedConsumerCount()}.
     */
    private boolean isSharedCursorCounted() {
        for (int i = 0, n = sharedPlans.size(); i < n; i++) {
            final AggregatePlan aggregate = LogicalPlans.sharedCursorAggregate(sharedPlans.getQuick(i));
            if (aggregate != null && !isFreed(sharedFactories.getQuick(i)) && sharedConsumerCounts.getQuick(i) - 1 != aggregate.getSharedConsumerCount()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Replaces the factory, whose rows the generator proves empty, with an empty factory, consuming it, including on
     * failure. The factory holds what the generator placed from {@code placementLo} to {@code placementHi}, see
     * {@link #placementMark}. The empty factory checks, whenever it opens, that the context may read what each scan of
     * a table among them references, as the scan would. When the factory holds decorrelation domains that other
     * consumers share, the empty factory keeps the factory and opens those domains whenever it opens, so that their
     * consumers keep reading them. The empty factory copies the metadata container: closeable metadata may own lookup
     * state the copy must not retain once the factory closes. A source read the generator builds later of a shared
     * factory this frees reads no rows, see {@link #isFreed(int)}.
     */
    RecordCursorFactory emptied(int placementLo, int placementHi, RecordCursorFactory factory) {
        final RecordCursorFactory empty;
        ObjList<PartitionFrameCursorFactory> frames = null;
        try {
            final GenericRecordMetadata metadata = GenericRecordMetadata.copyOfNew(factory.getMetadata());
            ObjList<RecordCursorFactory> domains = null;
            for (int i = placementLo; i < placementHi; i++) {
                final ScanPlan scan = placedScans.getQuick(i);
                if (scan != null) {
                    if (frames == null) {
                        frames = new ObjList<>();
                    }
                    frames.add(ScanFactoryGenerator.newFrames(scan, null, placedTables.getQuick(i), PartitionFrameCursorFactory.ORDER_ASC));
                    continue;
                }
                final int entry = placements.getQuick(i);
                if (((AggregatePlan) sharedPlans.getQuick(entry)).getSharedConsumerCount() > 0) {
                    if (domains == null) {
                        domains = new ObjList<>();
                    }
                    domains.add(sharedFactories.getQuick(entry));
                }
            }
            if (domains != null) {
                return new DomainKeepingEmptyRecordCursorFactory(metadata, frames, factory, domains);
            }
            empty = new EmptyTableRecordCursorFactory(metadata, frames);
        } catch (Throwable th) {
            Misc.freeObjList(frames, th);
            Misc.free(factory, th);
            throw th;
        }
        return SqlCodeGenerator.closeAfter(factory, empty);
    }

    int getProjectionReferenceCount(int offset, ProjectPlan project, int columnIndex) {
        return offset >= 0
                ? projectionReferenceCounts.getQuick(offset + columnIndex)
                : getReferenceCount(project.getOutput().getColumnId(columnIndex));
    }

    int getProjectionReferenceOffset(ProjectPlan project) {
        for (int i = 0, n = projectionReferencePlans.size(); i < n; i++) {
            if (projectionReferencePlans.getQuick(i) == project) {
                return projectionReferenceOffsets.getQuick(i);
            }
        }
        return -1;
    }

    int getReferenceCount(int columnId) {
        return columnId < columnReferenceCounts.size() ? columnReferenceCounts.getQuick(columnId) : 0;
    }

    /**
     * Whether the generator freed the shared factory at {@code entry} as part of a factory whose rows it proves empty,
     * see {@link #emptied}. A source read of it reads no rows: the master rows of its step hold none of the source's
     * rows, so its domain may hold none.
     */
    boolean isFreed(int entry) {
        return isFreed(sharedFactories.getQuick(entry));
    }

    /**
     * Records the factory the generator built for a decorrelation domain at the domain's place in the factory tree,
     * which domain reads may then share.
     */
    void placeProducer(LogicalPlan producer, RecordCursorFactory factory) {
        place(addShared(producer, factory), null, null);
    }

    /**
     * Records the factory the generator built for a scan of a table at the scan's place in the factory tree, which an
     * empty factory that replaces it authorizes, see {@link #emptied}.
     */
    void placeScan(ScanPlan scan, PlanTable table) {
        place(-1, scan, table);
    }

    /**
     * The mark of the next decorrelation domain or scan of a table the generator places in the factory tree: a factory
     * it builds from here on holds what it places from this mark on, see {@link #emptied}.
     */
    int placementMark() {
        return placements.size();
    }

    /**
     * Pops the innermost holder, freeing what its consumer did not adopt; on the consumer's failure {@code primary},
     * which collects a failure to free the holder.
     */
    void popPreparedFilter(@Nullable Throwable primary) {
        final PreparedFilter filter = preparedFilters.getQuick(--preparedFilterCount);
        if (primary == null) {
            Misc.free(filter);
        } else {
            Misc.free(filter, primary);
        }
    }

    /**
     * Pops the innermost holder when {@code isFilterStolen}, see {@link #popPreparedFilter(Throwable)}.
     */
    void popPreparedFilter(boolean isFilterStolen, @Nullable Throwable primary) {
        if (isFilterStolen) {
            popPreparedFilter(primary);
        }
    }

    /**
     * The scope column a projection reserves for its output column at this index.
     */
    TableColumnMetadata projectionSlotColumn(int index, int type) {
        peakSlotColumns = Math.max(peakSlotColumns, index + 1);
        TableColumnMetadata column = projectionSlotColumns.getQuiet(index);
        if (column == null || column.getColumnType() != type) {
            final String name = column != null ? column.getColumnName() : "$projection" + index;
            column = new TableColumnMetadata(name, type, IndexType.NONE, 0, false, null);
            projectionSlotColumns.extendAndSet(index, column);
        }
        return column;
    }

    /**
     * The holder of the next filter a parallel consumer steals, which the consumer pops once its factory adopted the
     * filter, or on its failure.
     */
    PreparedFilter pushPreparedFilter() {
        PreparedFilter filter = preparedFilters.getQuiet(preparedFilterCount);
        if (filter == null) {
            filter = new PreparedFilter();
            preparedFilters.extendAndSet(preparedFilterCount, filter);
        }
        preparedFilterCount++;
        return filter;
    }

    /**
     * The holder of the filter a parallel consumer steals when {@code isFilterStolen}, see {@link #pushPreparedFilter()};
     * null otherwise.
     */
    @Nullable
    PreparedFilter pushPreparedFilter(boolean isFilterStolen) {
        return isFilterStolen ? pushPreparedFilter() : null;
    }

    void recordProjectionReferenceCounts(ProjectPlan project) {
        final OutputSchema output = project.getOutput();
        final int count = output.getColumnCount();
        projectionReferencePlans.add(project);
        projectionReferenceOffsets.add(projectionReferenceCounts.size());
        projectionReferenceCounts.checkCapacity(projectionReferenceCounts.size() + count);
        for (int i = 0; i < count; i++) {
            projectionReferenceCounts.add(getReferenceCount(output.getColumnId(i)));
        }
    }

    void setReferenceCount(int columnId, int count) {
        while (columnReferenceCounts.size() <= columnId) {
            columnReferenceCounts.add(0);
        }
        columnReferenceCounts.setQuick(columnId, count);
    }

    /**
     * Hands out the next shared cursor of the factory the frame built for the shared plan at {@code entry}.
     */
    RecordCursorFactory shareCursor(int entry) {
        return addSharedConsumer(entry, new SharedRecordCursorFactory(sharedFactory(entry), sharedConsumerCounts.getQuick(entry)));
    }

    /**
     * Hands out the next shared cursor of the factory the frame built for the join input at {@code entry} to a source
     * read, whose plan names the input, {@code sourceName}, instead of repeating its factory.
     */
    RecordCursorFactory shareSourceCursor(int entry, @Nullable CharSequence sourceName) {
        return addSharedConsumer(entry, new SharedRecordCursorFactory(sharedFactory(entry), sharedConsumerCounts.getQuick(entry),
                Chars.toString(sourceName)));
    }

    /**
     * The entry of the factory the frame built for {@code plan}, -1 when it has built none.
     */
    int sharedEntry(LogicalPlan plan) {
        return sharedPlans.indexOf(plan);
    }

    /**
     * The factory the frame built for the shared plan at {@code entry}, which a shared cursor reads; fails when the
     * generator freed it.
     */
    RecordCursorFactory sharedFactory(int entry) {
        final RecordCursorFactory factory = sharedFactories.getQuick(entry);
        if (isFreed(factory)) {
            throw new IllegalStateException(FREED_SHARED_FACTORY);
        }
        return factory;
    }

    private static boolean isFreed(RecordCursorFactory factory) {
        return factory instanceof AbstractRecordCursorFactory abstractFactory && abstractFactory.isClosed();
    }

    private RecordCursorFactory addSharedConsumer(int entry, SharedRecordCursorFactory consumer) {
        sharedConsumerCounts.setQuick(entry, sharedConsumerCounts.getQuick(entry) + 1);
        sharedConsumers.add(consumer);
        sharedConsumerEntries.add(entry);
        return consumer;
    }

    private Throwable freePendingProducers(Throwable failure) {
        for (int i = 0, n = pendingProducers.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, sharedFactories.getQuick(pendingProducers.getQuick(i)));
        }
        pendingProducers.clear();
        return failure;
    }

    /**
     * Owns the resource of {@code kind} until the caller commits or releases it; frees it when the frame cannot track
     * it, so that the caller, which hands it over, never holds it untracked.
     */
    private void track(@Nullable Object resource, int kind) {
        if (resource == null) {
            return;
        }
        final int size = ownedResources.size();
        try {
            ownedResourceKinds.add(kind);
            assert GenerationFault.TRACK.isClear();
            ownedResources.add(resource);
        } catch (Throwable th) {
            ownedResourceKinds.setPos(size);
            final Throwable failure = freeResource(th, resource, kind);
            assert failure == th;
            throw th;
        }
    }

    /**
     * Hands {@code adopted}, which the frame owns from {@code mark} on, to {@code owner}, and owns the owner in its
     * place. The caller builds the owner while the frame still owns what the owner adopts, so that a failure to build
     * it leaves them to the frame.
     */
    <T extends Closeable> T adopt(int mark, @Nullable Object adopted, T owner) {
        untrack(mark, adopted);
        return own(owner);
    }

    /**
     * Hands both resources to {@code owner}, see {@link #adopt(int, Object, Closeable)}.
     */
    <T extends Closeable> T adopt(int mark, @Nullable Object adoptedA, @Nullable Object adoptedB, T owner) {
        untrack(mark, adoptedA);
        return adopt(mark, adoptedB, owner);
    }

    /**
     * The key table of the INNER join step {@code step} that an earlier outer step reads, see
     * {@link JoinInput#getKeyTableStep}, which the generator passes to the factory of {@code step} as it builds it;
     * null when no earlier step reads it. A table goes to one factory.
     */
    @Nullable JoinKeyTable claimKeyTable(JoinInput step) {
        final int index = keyTableSteps.indexOf(step);
        if (index < 0) {
            return null;
        }
        final JoinKeyTable table = keyTables.getQuick(index);
        keyTableSteps.remove(index);
        keyTables.remove(index);
        return table;
    }

    /**
     * The number of key tables that outer steps read and whose INNER steps the generator has yet to build, see
     * {@link #keyTable} and {@link #claimKeyTable}.
     */
    int pendingKeyTableCount() {
        return keyTableSteps.size();
    }

    /**
     * The key table of the INNER join step {@code step} for an outer step that reads it, the one an earlier outer step
     * reads, else a new one, whose join condition {@code condition} the plan of the outer step shows.
     */
    JoinKeyTable keyTable(JoinInput step, Plannable condition) {
        final int index = keyTableSteps.indexOf(step);
        if (index >= 0) {
            return keyTables.getQuick(index);
        }
        final JoinKeyTable table = new JoinKeyTable(condition);
        keyTableSteps.add(step);
        keyTables.add(table);
        return table;
    }

    int markResources() {
        return ownedResources.size();
    }

    <T extends Closeable> @Nullable T own(@Nullable T resource) {
        track(resource, RESOURCE_CLOSEABLE);
        return resource;
    }

    <T extends Closeable> @Nullable ObjList<T> ownList(@Nullable ObjList<T> list) {
        track(list, RESOURCE_CLOSEABLE_LIST);
        return list;
    }

    @Nullable ObjList<ObjList<Function>> ownSharedFunctions(@Nullable ObjList<ObjList<Function>> shared) {
        track(shared, RESOURCE_SHARED_FUNC_LISTS);
        return shared;
    }

    <F extends Function> @Nullable ObjList<ObjList<F>> ownWorkers(@Nullable ObjList<ObjList<F>> workers) {
        track(workers, RESOURCE_PER_WORKER_LIST);
        return workers;
    }

    void commitResources(int mark) {
        for (int i = mark, n = ownedResources.size(); i < n; i++) {
            ownedResources.setQuick(i, null);
        }
        ownedResources.setPos(mark);
        ownedResourceKinds.setPos(mark);
    }

    @Nullable Throwable releaseResources(int mark, @Nullable Throwable primary) {
        Throwable failure = primary;
        for (int i = ownedResources.size() - 1; i >= mark; i--) {
            final Object resource = ownedResources.getQuick(i);
            ownedResources.setQuick(i, null);
            if (resource == null) {
                continue;
            }
            failure = freeResource(failure, resource, ownedResourceKinds.getQuick(i));
        }
        ownedResources.setPos(mark);
        ownedResourceKinds.setPos(mark);
        return failure;
    }

    void untrack(int mark, @Nullable Object resource) {
        if (resource == null) {
            return;
        }
        for (int i = ownedResources.size() - 1; i >= mark; i--) {
            if (ownedResources.getQuick(i) == resource) {
                ownedResources.setQuick(i, null);
                return;
            }
        }
        assert false : "the frame hands over a resource it does not own";
    }

    @SuppressWarnings("unchecked")
    private static @Nullable Throwable freeResource(@Nullable Throwable failure, Object resource, int kind) {
        return switch (kind) {
            case RESOURCE_CLOSEABLE -> Misc.freeBestEffort(failure, (Closeable) resource);
            case RESOURCE_CLOSEABLE_LIST ->
                    Misc.freeObjListBestEffort(failure, (ObjList<? extends Closeable>) resource);
            case RESOURCE_PER_WORKER_LIST ->
                    PerWorkerFunctionList.closePerWorker(failure, (ObjList<? extends ObjList<? extends Function>>) resource);
            case RESOURCE_SHARED_FUNC_LISTS ->
                    freeSharedFunctionsBestEffort(failure, (ObjList<ObjList<Function>>) resource);
            default -> throw new IllegalStateException("unknown resource kind: " + kind);
        };
    }

    private static @Nullable Throwable freeSharedFunctionsBestEffort(
            @Nullable Throwable primary,
            ObjList<ObjList<Function>> sharedRecordFunctions
    ) {
        Throwable failure = primary;
        for (int i = 0, n = sharedRecordFunctions.size(); i < n; i++) {
            failure = Misc.freeObjListBestEffort(failure, sharedRecordFunctions.getQuick(i));
        }
        return failure;
    }

    private void place(int entry, ScanPlan scan, PlanTable table) {
        placements.add(entry);
        placedScans.add(scan);
        placedTables.add(table);
    }
}
