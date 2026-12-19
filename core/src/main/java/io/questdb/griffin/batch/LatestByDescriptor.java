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

package io.questdb.griffin.batch;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.codegen.ScanFactoryGenerator;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.PlanRules.isIndexedLatestBy;

/**
 * The description of a {@link BatchLatestBy} over rows of {@code metadata}: the layout of its keys and the facts of the
 * table it reads newest first, if any. Each execution builds the operator's key sink and the keys its table can hold,
 * the functions of the listed keys among them, and finds the driver segment of the execution it reads, whose index read
 * reports the order of the listed keys, and whose scan keeps the operator's latest rows where the operator is the
 * segment's first stage. The keys a sub-query lists build from their own descriptor, see {@link #describeKeys}.
 */
final class LatestByDescriptor extends OperatorDescriptor<BatchLatestBy> {
    // the values the residual admits for each SYMBOL key of a table read with no key list, or null
    private final @Nullable IntList caps;
    private final CairoConfiguration configuration;
    private final boolean isKeyOrder;
    // the LATEST ON is the first stage over the segment, whose scan keeps its latest rows where the drivers pass them on
    private final boolean isOverScanRows;
    private final boolean isPartitioned;
    private final ListColumnFilter keyColumns = new ListColumnFilter();
    private final IntList keyIndexes;
    // the scan of the segment whose index read reports the order of the listed keys, in which the winners come out, or
    // null
    private final @Nullable Handle<TableScan> keyOrderScan;
    private final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
    // the sub-query of the keys of a table read whose keys it lists, or null
    private final @Nullable SubqueryKeys keys;
    private final CairoConfiguration mapConfiguration;
    private final RecordMetadata metadata;
    private final @Nullable ScanPlan scan;
    private final @Nullable Handle<DriverSegment> segment;
    private final int timestampIndex;

    /**
     * {@code scan}: the table the LATEST ON reads newest first, or null over a derived input. {@code segment}: the
     * driver segment the rows come from, or null, whose scan of the table's frames the descriptor requires where its
     * index read reports the order of the listed keys; with {@code isOverScanRows} the LATEST ON is its first stage.
     */
    LatestByDescriptor(CairoConfiguration configuration, CairoConfiguration mapConfiguration, LatestByPlan plan, @Nullable ScanPlan scan,
                       RecordMetadata metadata, boolean isPartitioned, @Nullable SegmentDescriptor segment, boolean isOverScanRows) {
        super(BatchLatestBy.TRAITS);
        assert segment != null || !isOverScanRows;
        this.configuration = configuration;
        this.mapConfiguration = mapConfiguration;
        this.scan = scan;
        this.metadata = metadata;
        this.isPartitioned = isPartitioned;
        this.segment = segment != null ? segment.getHandle() : null;
        this.isOverScanRows = isOverScanRows;
        this.isKeyOrder = plan.ordersWinnersByKey();
        final OutputSchema input = plan.getChild().getOutput();
        this.timestampIndex = input.getColumnIndexById(plan.getTimestampColumnId());
        // decorrelation drops the keys a correlated row fixes, which can leave none: the newest row wins
        final IntList keyIds = plan.getKeyColumnIds();
        keyIndexes = new IntList(keyIds.size());
        boolean hasOnlySymbolKeys = true;
        for (int i = 0, n = keyIds.size(); i < n; i++) {
            final int index = input.getColumnIndexById(keyIds.getQuick(i));
            final int type = metadata.getColumnType(index);
            hasOnlySymbolKeys &= ColumnType.isSymbol(type);
            keyTypes.add(ColumnType.isSymbol(type) ? ColumnType.INT : type);
            keyColumns.add(index + 1);
            keyIndexes.add(index);
        }
        final boolean isReadingKeyOrder = scan != null && scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_VALUES
                && scan.getIndexRead() == ScanPlan.IndexRead.COVERING;
        assert !isReadingKeyOrder || segment != null;
        keyOrderScan = isReadingKeyOrder ? segment.getTableScanHandle() : null;
        caps = scan != null && hasOnlySymbolKeys && isResidualRead(scan) ? ScanFactoryGenerator.symbolCounts(scan.getResidual(), keyIds) : null;
        keys = scan != null && !isIndexedLatestBy(scan) && scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_SUBQUERY
                ? new SubqueryKeys(scan.getKeySubquery()) : null;
    }

    /**
     * Whether the LATEST ON over {@code scan} reads every row of the table newest first, which stops at the keys the
     * residual admits: no index read and no key list selects them.
     */
    private static boolean isResidualRead(ScanPlan scan) {
        return !isIndexedLatestBy(scan) && switch (scan.getAccessPath()) {
            case LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_SUBQUERY -> false;
            default -> true;
        };
    }

    @Override
    BatchLatestBy build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment source = segment != null ? scope.get(segment) : null;
        final IntList latestKeyOrder = keyOrderScan != null ? scope.get(keyOrderScan).trackLatestKeyOrder() : null;
        final LatestByKeys tableKeys = scan != null ? tableKeys(scope, scan) : null;
        try {
            return new BatchLatestBy(mapConfiguration, metadata, timestampIndex, keyIndexes, keyTypes,
                    RecordSinkFactory.getInstance(configuration, scope.getAssembler(), metadata, keyColumns), isPartitioned, isKeyOrder,
                    latestKeyOrder, tableKeys, isOverScanRows ? source : null, scope.getDriverCount());
        } catch (Throwable th) {
            Misc.free(tableKeys, th);
            throw th;
        }
    }

    /**
     * Generates the sub-query of the keys of the plan's first execution as the plan is described, which shows it, and
     * whose plan each later execution builds its own from.
     */
    void describeKeys(ExecutionScope scope) throws SqlException {
        if (keys != null) {
            keys.describe(scope);
        }
    }

    /**
     * The keys the LATEST ON can find in the table {@code scan} reads: the requested keys of its key list, or over SYMBOL
     * keys the combinations of their symbols the residual admits, which legacy's backward scans stop at.
     */
    private LatestByKeys tableKeys(ExecutionScope scope, ScanPlan scan) throws SqlException {
        // a latest read through the index reads only the requested keys and ends once it has found them
        if (isIndexedLatestBy(scan)) {
            return new LatestByKeys(keyIndexes, null, null, null, false);
        }
        switch (scan.getAccessPath()) {
            case LATEST_BY_VALUE, LATEST_BY_VALUES -> {
                final ObjList<BoundExpression> values = BatchOperatorLowering.listedKeys(scan);
                // the values are constants and bind variables, which own no native memory
                final ObjList<Function> functions = new ObjList<>(values.size());
                for (int i = 0, n = values.size(); i < n; i++) {
                    functions.add(SymbolKeyExtractor.instantiateValue(values.getQuick(i), scan.getOutput(), metadata, scope.getFunctionInstantiator(),
                            scope.getExecutionContext()));
                }
                return new LatestByKeys(keyIndexes, null, functions, null, values == scan.getExcludedKeys());
            }
            case LATEST_BY_SUBQUERY -> {
                assert keys != null;
                return new LatestByKeys(keyIndexes, null, null, keys.instantiate(scope), false);
            }
            default -> {
                return new LatestByKeys(keyIndexes, caps, null, null, false);
            }
        }
    }

    /**
     * The description of the sub-query whose rows list the keys of a LATEST ON, which each execution builds from the
     * sub-query's plan, see {@link KeySubquery#of}.
     */
    private static final class SubqueryKeys extends Described<KeySubquery> {
        private final CursorExpression subquery;

        private SubqueryKeys(CursorExpression subquery) {
            this.subquery = subquery;
        }

        @Override
        KeySubquery build(ExecutionScope scope, int driver) throws SqlException {
            return KeySubquery.of(subquery, scope.getFunctionInstantiator(), scope.getExecutionContext());
        }
    }
}
