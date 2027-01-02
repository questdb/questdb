/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.expr.PhysicalFilter;
import io.questdb.griffin.batch.plan.BatchOperatorLowering;
import io.questdb.griffin.batch.plan.BatchPlanGenerator;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.scan.KeySubquery;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.codegen.ScanFactoryGenerator;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.PlanRules.isIndexedLatestBy;

/**
 * What a plan knows of a LATEST ON, see {@link LatestOn}: the keys and, over a table that the drivers read newest first,
 * the keys that the table can hold.
 */
public final class LatestOnSpec implements RoundsSpec {
    // the values that the residual admits for each SYMBOL key of a table read without a key list, or null
    private final @Nullable IntList caps;
    private final RecordMetadata input;
    private final IntList keyColumns;
    private final GenericRecordMetadata output;
    private final LatestByPlan plan;
    // the table that the drivers read newest first, or null over a derived input
    private final @Nullable ScanPlan scan;

    /**
     * The LATEST ON of {@code plan} over rows of {@code input}.
     */
    public LatestOnSpec(BatchPlanGenerator generator, LatestByPlan plan, RecordMetadata input) {
        this.plan = plan;
        this.input = input;
        this.scan = LogicalPlans.latestByScan(plan);
        this.output = GenericRecordMetadata.copyOfNew(input);
        output.setTimestampIndex(PhysicalProperties.timestampIndex(plan));
        final OutputSchema schema = plan.getChild().getOutput();
        // decorrelation drops the keys that a correlated row fixes, which can leave none: the newest row wins
        final IntList keyIds = plan.getKeyColumnIds();
        keyColumns = new IntList(keyIds.size());
        boolean hasOnlySymbols = true;
        for (int i = 0, n = keyIds.size(); i < n; i++) {
            final int index = schema.getColumnIndexById(keyIds.getQuick(i));
            hasOnlySymbols &= ColumnType.isSymbol(input.getColumnType(index));
            keyColumns.add(index);
        }
        caps = scan != null && hasOnlySymbols && readsEveryKey(scan) ? ScanFactoryGenerator.symbolCounts(scan.getResidual(), keyIds) : null;
        if (readsKeySubquery()) {
            generator.claimSubquery(scan.getKeySubquery().getSubquery(), false);
        }
    }

    @Override
    public RecordMetadata addInput(ObjList<PhysicalOperator<?>> stages, ExecutionScope scope) {
        return input;
    }

    /**
     * Adds the filter of the WITHIN prefixes of the scan: they keep the latest row of a key or drop the key, as legacy's
     * index read does.
     */
    @Override
    public RecordMetadata addOutput(ObjList<PhysicalOperator<?>> stages, ExecutionScope scope) throws SqlException {
        if (scan != null && scan.getWithin() != null) {
            final OutputSchema childOutput = plan.getChild().getOutput();
            stages.add(PhysicalFilter.of(scan.getWithin(), childOutput,
                    BatchPlanGenerator.leadingMetadata(output, childOutput.getColumnCount()),
                    output, PhysicalFilter.DriverReads.NONE, scope));
        }
        return output;
    }

    @Override
    public RecordMetadata getBase() {
        return input;
    }

    @Override
    public String getOrder() {
        return "restores input order";
    }

    @Override
    public RecordMetadata getOutput() {
        return output;
    }

    @Override
    public RoundsKernel newKernel(@Nullable DriverSegment rows, ExecutionScope scope) throws SqlException {
        // over a table, and over rows that come oldest first, the order of these tells the latest one of a key
        final int timestampIndex = scan != null || plan.getAlgorithm() == LatestByPlan.Algorithm.ASCENDING_LIGHT ? -1
                : plan.getChild().getOutput().getColumnIndexById(plan.getTimestampColumnId());
        final LatestByKeys keys = scan != null ? newTableKeys(scope) : null;
        try {
            final IntList listedOrder = !plan.isInputOrderPreserved() && rows != null && scan != null
                    && scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_VALUES
                    && scan.getIndexRead() == ScanPlan.IndexRead.COVERING ? rows.trackListedKeys() : null;
            return new LatestOn(input, output, keyColumns, timestampIndex, plan.ordersWinnersByKey(), listedOrder, keys, rows,
                    scope.getMemory());
        } catch (Throwable th) {
            Misc.free(keys, th);
            throw th;
        }
    }

    /**
     * Whether the LATEST ON over {@code scan} reads every row of the table newest first, which stops at the keys the
     * residual admits: no index read and no key list selects them.
     */
    private static boolean readsEveryKey(ScanPlan scan) {
        return !isIndexedLatestBy(scan) && switch (scan.getAccessPath()) {
            case LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_SUBQUERY -> false;
            default -> true;
        };
    }

    /**
     * The keys that the LATEST ON can find in the table: the requested keys of its key list, or over SYMBOL keys the
     * combinations of their symbols that the residual admits.
     */
    private LatestByKeys newTableKeys(ExecutionScope scope) throws SqlException {
        assert scan != null;
        if (readsKeySubquery()) {
            return new LatestByKeys(keyColumns, null, null,
                    KeySubquery.of(scan.getKeySubquery(), scope.getFunctionInstantiator(), scope.getExecutionContext()), false);
        }
        if (isIndexedLatestBy(scan) || readsEveryKey(scan)) {
            // a read through the index reads the requested keys alone, and ends once it has found them
            return new LatestByKeys(keyColumns, caps, null, null, false);
        }
        final ObjList<BoundExpression> values = BatchOperatorLowering.listedKeys(scan);
        final boolean isExcluded = values == scan.getExcludedKeys();
        // the values are constants and bind variables, which own no native memory
        final ObjList<Function> functions = new ObjList<>(values.size());
        for (int i = 0, n = values.size(); i < n; i++) {
            functions.add(SymbolKeyExtractor.instantiateValue(values.getQuick(i), scan.getOutput(), input, scope.getFunctionInstantiator(),
                    scope.getExecutionContext()));
        }
        if (!isExcluded && functions.size() == 1 && values.getQuick(0) instanceof BindVariableExpression) {
            functions.setQuick(0, SymbolKeyExtractor.restrictKey(functions.getQuick(0), scan.getResidual(), scan.getIndexColumnId()));
        }
        return new LatestByKeys(keyColumns, null, functions, null, isExcluded);
    }

    private boolean readsKeySubquery() {
        return scan != null && scan.getAccessPath() == ScanPlan.AccessPath.LATEST_BY_SUBQUERY && !isIndexedLatestBy(scan);
    }
}
