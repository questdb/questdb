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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.griffin.batch.scan.LateColumns;
import io.questdb.griffin.batch.scan.LateReadRows;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.engine.functions.window.LeadLagSymbolFunctionFactoryHelper;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.StorageOrderProof;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BoolList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The calls of a window that share a PARTITION BY, which the Rust engine computes together, see {@link WindowSteps}: the
 * columns of its input that they read, and the columns that it puts out, those of its input among them.
 */
public final class WindowStep {
    // the columns each call reads
    private final ObjList<IntList> arguments;
    private final RecordMetadata base;
    private final ObjList<FunctionExpression> calls = new ObjList<>();
    private final RecordMetadata input;
    private final LogicalPlan inputPlan;
    private final boolean isFirstStep;
    private final boolean isLegacyStreamed;
    private final boolean isLogicalStream;
    private final boolean isStreamed;
    private final IntList keys;
    // the columns that an execution may read after the last step, or null
    private final @Nullable LateColumns late;
    private final RecordMetadata metadata;
    private final ObjList<IntList> orders;
    // the PARTITION BY of the calls, for the rows that others partitioned
    private final ObjList<BoundExpression> partitionBy;
    private final OutputSchema schema;
    // by output column: whether the sole downstream projection drops this pass-through column
    private final BoolList deadOutputs = new BoolList();
    // by output column: whether it is one of the late columns
    private final BoolList lateOutputs = new BoolList();
    // the output column with the locators of the rows, or -1
    private final int locator;
    // by output column: the input column it takes, or -1 - i for the result of call i
    private final IntList sources;
    private final ObjList<WindowSpec> specs = new ObjList<>();
    // pairs of (input column, error position) for a step that only enforces string_agg() text limits, or null
    private final @Nullable IntList textLimits;
    // the input column of the designated timestamp, or -1
    private final int timestamp;

    /**
     * The step of {@code plan}, a window over rows of {@code base}, that computes the calls of {@code slots}. The columns
     * of {@code input} hold {@code inputSlots}, and those of {@code metadata}, which the step puts out,
     * {@code outputSlots}, where the result of call {@code i} of the plan has slot {@code firstResult + i}. {@code late}:
     * the columns of the base that an execution may read after the last step, or null. The slot after those of the results
     * is the locator of each row then, which the first step finds in the ids of its rows, see {@link #isLocating}.
     */
    WindowStep(WindowPlan plan, RecordMetadata base, Slots slots, RecordMetadata input, IntList inputSlots, RecordMetadata metadata,
               IntList outputSlots, int firstResult, boolean isStreamed, boolean isLogicalStream, boolean isFirstStep,
               @Nullable LateColumns late, @Nullable BoolList deadOutputs) {
        this.base = base;
        this.input = input;
        this.inputPlan = plan.getChild();
        this.metadata = metadata;
        this.isFirstStep = isFirstStep;
        this.isStreamed = isStreamed;
        // LEGACY compares the bytes of the keys only when LEGACY itself streams the window
        boolean isLegacyStreamed = isLogicalStream;
        for (int i = 0, n = plan.getSpecs().size(); isLegacyStreamed && i < n; i++) {
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            isLegacyStreamed = !call.isAggregate()
                    && (spec.getOrderByColumnIds().size() == 0 || spec.isLegacyOrderDelivered())
                    && (call.getFunctionFlags() & BoundExpression.MULTI_PASS) == 0;
        }
        this.isLegacyStreamed = isLegacyStreamed;
        this.isLogicalStream = isLogicalStream;
        this.late = late;
        this.schema = plan.getChild().getOutput();
        this.keys = columnsOf(slots.keys, inputSlots);
        this.arguments = new ObjList<>(slots.calls.size());
        this.orders = new ObjList<>(slots.calls.size());
        for (int i = 0, n = slots.calls.size(); i < n; i++) {
            calls.add(plan.getFunctions().getQuick(slots.calls.getQuick(i)));
            specs.add(plan.getSpecs().getQuick(slots.calls.getQuick(i)));
            arguments.add(columnsOf(slots.arguments.getQuick(i), inputSlots));
            orders.add(columnsOf(slots.orders.getQuick(i), inputSlots));
        }
        this.partitionBy = specs.getQuick(0).getPartitionBy();
        this.timestamp = base.getTimestampIndex() < 0 ? -1 : columnOf(base.getTimestampIndex(), inputSlots);
        this.sources = new IntList(outputSlots.size());
        for (int i = 0, n = outputSlots.size(); i < n; i++) {
            final int slot = outputSlots.getQuick(i);
            final int call = slot < firstResult ? -1 : slots.calls.indexOf(slot - firstResult, 0, calls.size());
            final boolean isDead = deadOutputs != null && deadOutputs.get(i);
            this.deadOutputs.add(isDead);
            sources.add(call < 0 ? (isDead ? Integer.MIN_VALUE : columnOf(slot, inputSlots)) : -call - 1);
            lateOutputs.add(!isDead && late != null && late.placeOf(slot) >= 0);
        }
        this.locator = outputSlots.indexOf(firstResult + plan.getFunctions().size(), 0, outputSlots.size());
        this.textLimits = null;
    }

    private WindowStep(RecordMetadata metadata, IntList textLimits) {
        this.base = metadata;
        this.input = metadata;
        this.inputPlan = null;
        this.metadata = metadata;
        this.isFirstStep = false;
        this.isStreamed = true;
        this.isLegacyStreamed = false;
        this.isLogicalStream = true;
        this.late = null;
        this.schema = null;
        this.keys = null;
        this.arguments = null;
        this.orders = null;
        this.partitionBy = null;
        this.timestamp = -1;
        final int columnCount = metadata.getColumnCount();
        this.sources = new IntList(columnCount);
        for (int i = 0; i < columnCount; i++) {
            deadOutputs.add(false);
            lateOutputs.add(false);
            sources.add(i);
        }
        this.locator = -1;
        this.textLimits = textLimits;
    }

    /**
     * A streamed step over rows of {@code metadata} that passes every column through and enforces the total-byte limits
     * described by {@code textLimits}, pairs of (column, error position).
     */
    public static WindowStep ofTextLimits(RecordMetadata metadata, IntList textLimits) {
        assert textLimits.size() > 0 && (textLimits.size() & 1) == 0;
        return new WindowStep(metadata, textLimits);
    }

    /**
     * What the engine computes: an instance of its own for each execution, as it opens.
     */
    NativeWindowSpec build(ExecutionScope scope) throws SqlException {
        return build(scope, !isStreamed);
    }

    /**
     * Builds the native specification for either stored ({@code forStored == true}) or streamed
     * execution while preserving the step's logical peer-comparison semantics.
     */
    NativeWindowSpec build(ExecutionScope scope, boolean forStored) throws SqlException {
        final NativeWindowSpec lowered = new NativeWindowSpec();
        try {
            if (textLimits != null) {
                final long maxBytes = scope.getExecutionContext().getCairoEngine().getConfiguration().getStrFunctionMaxBufferLength();
                for (int i = 0, n = textLimits.size(); i < n; i += 2) {
                    final int column = textLimits.getQuick(i);
                    lowered.addTextLimit(column, input.getColumnType(column), maxBytes, textLimits.getQuick(i + 1));
                }
                return lowered;
            }
            for (int i = 0, n = keys.size(); i < n; i++) {
                lowered.addKey(keys.getQuick(i), input.getColumnType(keys.getQuick(i)));
            }
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                final WindowSpec spec = specs.getQuick(i);
                final WindowFrame frame = WindowFrame.of(call, spec, base.getTimestampType());
                final LongList constants = BatchWindowCompiler.nativeParameters(call, spec, schema, base, scope);
                if (frame.isLegacyDesignatedTimeRange() || BatchWindowCompiler.isDecaying(call, constants)) {
                    lowered.setTime(timestamp, input.getColumnType(timestamp));
                }
                // LEGACY compares the bytes of the keys when it streams one partition; SQL:2011 peer-aware
                // frames (GROUPS, RANGE, EXCLUDE GROUP, EXCLUDE TIES) always require exact peer equality.
                final boolean hasExactPeers = isLegacyStreamed && spec.getPartitionBy().size() == 0
                        || frame.readsPeers();
                final int deliveredKeys = deliveredKeys(inputPlan, spec);
                lowered.addCall(call, spec, frame, typed(arguments.getQuick(i)), constants,
                        BatchWindowCompiler.subsampleParameters(call, schema, base, scope), typed(orders.getQuick(i)), deliveredKeys, hasExactPeers);
            }
            for (int i = 0, n = calls.size(); i < n; i++) {
                if (!specs.getQuick(i).isOrderDelivered()) {
                    // legacy rejects the keys once it built every function, as it compiles the comparator of each order
                    RecordComparatorCompiler.validateKeyTypes(input, oneBased(orders.getQuick(i)));
                }
            }
            if (forStored) {
                putOut(lowered, false);
            }
            return lowered;
        } catch (Throwable th) {
            Misc.free(lowered, th);
            throw th;
        }
    }

    /**
     * The rows whose late columns the step leaves out in the execution of {@code scope}, or null for a step that has none.
     * The first step asks the scan of {@code segment}, whose drivers deliver its input, to keep them.
     */
    @Nullable LateReadRows buildLateReadRows(ExecutionScope scope, @Nullable DriverSegment segment) {
        if (late == null) {
            return null;
        }
        return isLocating() ? late.build(scope, segment) : late.getRows(scope);
    }

    RecordMetadata getInput() {
        return input;
    }

    public RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The input column that output column {@code column} takes, or {@code -1 - i} for the result of call {@code i}.
     */
    int getSource(int column) {
        assert !isDead(column) : "read source of omitted window output";
        return sources.getQuick(column);
    }

    /**
     * Whether the locators of the rows are their ids in the batches of the input, rather than one of its columns.
     */
    boolean isLocating() {
        return locator >= 0 && sources.getQuick(locator) == input.getColumnCount();
    }

    boolean isDead(int column) {
        return deadOutputs.get(column);
    }

    /**
     * Whether output column {@code column} has values in an execution that reads columns late, or in one that does not with
     * {@code isLate} false.
     */
    boolean isPutOut(int column, boolean isLate) {
        return column == locator ? isLate : !deadOutputs.get(column) && (!isLate || !lateOutputs.get(column));
    }

    public boolean isStreamed() {
        return isStreamed;
    }

    /**
     * Whether the step only checks running byte limits on text columns and passes every column through.
     */
    boolean isTextLimit() {
        return textLimits != null;
    }

    /**
     * Whether the step has no effective PARTITION BY keys (empty or constant/NULL-only keys stripped).
     */
    public boolean isUnpartitioned() {
        return keys.size() == 0;
    }

    /**
     * Whether any call in this step does heavy per-row work (sliding frame, RANGE bounds, IGNORE NULLS,
     * statistical/EMA/Kahan/DECIMAL computation) that benefits from parallel stored execution at a lower
     * row threshold.
     */
    public boolean hasHeavyCalls() {
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final WindowSpec spec = specs.getQuick(i);
            final WindowFrame frame = WindowFrame.of(call, spec, base.getTimestampType());
            if (frame.isLegacyDesignatedTimeRange() || frame.isGenericRange() || frame.isGroups()
                    || frame.exclusion != NativeWindow.EXCLUSION_NO_OTHERS || frame.isIgnoreNulls
                    || frame.loKind == NativeWindow.BOUND_FOLLOWING || frame.hiKind == NativeWindow.BOUND_FOLLOWING
                    || (frame.lo != Long.MIN_VALUE && (frame.lo < frame.hi || frame.hi < 0))) {
                return true;
            }
            if (ColumnType.isDecimal(call.getDataType())) {
                return true;
            }
            final WindowLowering.Family family = call.getOverload().getWindowLowering();
            if (family != null) {
                switch (family) {
                    case CORR, COVAR_POP, COVAR_SAMP, EMA, KSUM, STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP, VWEMA -> {
                        return true;
                    }
                    default -> {
                    }
                }
            }
        }
        return false;
    }

    /**
     * Conservative byte-per-row estimate for materializing this unpartitioned step in {@link StoredWindow},
     * or {@code -1} when an unretained variable-width column has unbounded per-row size.
     */
    long estimateStoredBytesPerRow(boolean retainsNativePages) {
        // Internal StoredWindow per-row overhead (order indices, frame bounds, marks/scratch).
        long bytes = 32L;
        for (int i = 0, n = calls.size(); i < n; i++) {
            final int size = ColumnType.sizeOf(calls.getQuick(i).getDataType());
            if (size <= 0) {
                return -1L;
            }
            bytes += size;
        }
        final boolean canShareBase = retainsNativePages && isFirstStep;
        final int baseCols = base.getColumnCount();
        for (int col = 0, n = input.getColumnCount(); col < n; col++) {
            if (!isStoredInputColumn(col)) {
                continue;
            }
            final int size = ColumnType.sizeOf(input.getColumnType(col));
            final boolean isZeroCopyBase = canShareBase && col < baseCols && isDirectScanColumn(col);
            if (size <= 0) {
                if (!isZeroCopyBase) {
                    return -1L;
                }
                bytes += 16L;
            } else if (!isZeroCopyBase) {
                bytes += size;
            } else {
                bytes += 8L;
            }
        }
        return bytes;
    }

    private boolean isStoredInputColumn(int col) {
        if (col == timestamp) {
            return true;
        }
        if (keys.indexOf(col, 0, keys.size()) >= 0) {
            return true;
        }
        for (int i = 0, n = sources.size(); i < n; i++) {
            if (!deadOutputs.get(i) && sources.getQuick(i) == col) {
                return true;
            }
        }
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final IntList args = arguments.getQuick(i);
            if (args.indexOf(col, 0, args.size()) >= 0) {
                return true;
            }
        }
        for (int i = 0, n = orders.size(); i < n; i++) {
            final IntList ord = orders.getQuick(i);
            if (ord.indexOf(col, 0, ord.size()) >= 0) {
                return true;
            }
        }
        return false;
    }

    private boolean isDirectScanColumn(int col) {
        LogicalPlan node = inputPlan;
        int colIdx = col;
        while (node != null) {
            if (node instanceof ScanPlan) {
                return true;
            }
            if (node instanceof FilterPlan filter) {
                node = filter.getChild();
                continue;
            }
            if (node instanceof ProjectPlan project) {
                if (colIdx < 0 || colIdx >= project.getExpressions().size()) {
                    return false;
                }
                if (project.getExpressions().getQuick(colIdx) instanceof ColumnExpression ce && ce.isDirectReference()) {
                    final int outType = project.getOutput().getColumnType(colIdx);
                    final int childIdx = project.getChild().getOutput().getColumnIndexById(ce.getColumnId());
                    if (childIdx >= 0 && ce.getDataType() == outType && project.getChild().getOutput().getColumnType(childIdx) == outType) {
                        colIdx = childIdx;
                        node = project.getChild();
                        continue;
                    }
                }
                return false;
            }
            return false;
        }
        return false;
    }

    /**
     * Whether every partition has its rows in one part of rows that {@code partitioning} divides.
     */
    public boolean isWithin(@Nullable RowPartitioning partitioning) {
        return partitioning != null && partitionBy != null && partitioning.isWithin(partitionBy);
    }

    /**
     * A symbol table of its own for output column {@code column} over rows of {@code source}.
     */
    @Nullable SymbolTable newSymbolTable(int column, SymbolTableSource source) {
        if (deadOutputs.get(column)) {
            return null;
        }
        final int inputColumn = sources.getQuick(column);
        if (inputColumn >= 0) {
            return source.newSymbolTable(inputColumn);
        }
        // lag() and lead(), whose results are values of their argument, or NULL past the partition
        final int callIndex = -inputColumn - 1;
        final int argument = arguments.getQuick(callIndex).getQuick(0);
        final SymbolTable table = source.newSymbolTable(argument);
        if (table == null) {
            return new LeadLagSymbolFunctionFactoryHelper.CopyingSymbolTable(source.getSymbolTable(argument));
        }
        if (table instanceof StaticSymbolTable symbols && metadata.isSymbolTableStatic(column)) {
            if (canSynthesizeNull(calls.getQuick(callIndex))) {
                return new NullIncludingSymbolTable(symbols, true, false);
            }
            if (symbols.getBackingSymbolMapReader() != null) {
                return new NonPassThroughStaticSymbolTable(symbols);
            }
        }
        return table;
    }

    private static boolean canSynthesizeNull(FunctionExpression call) {
        final WindowLowering.Family family = call.getOverload().getWindowLowering();
        if ((family == WindowLowering.Family.LAG || family == WindowLowering.Family.LEAD)
                && call.getArgumentCount() > 1
                && call.argumentAt(1) instanceof ConstantExpression offset) {
            return offset.getLong() != 0;
        }
        return true;
    }

    /**
     * Has {@code lowered}, which {@link #build} built, put out the columns of the input that {@link #isPutOut}.
     */
    void putOut(NativeWindowSpec lowered, boolean isLate) {
        lowered.clearOutputs();
        for (int i = 0, n = sources.size(); i < n; i++) {
            final int column = sources.getQuick(i);
            if (column >= 0 && isPutOut(i, isLate)) {
                lowered.putOut(column, column < input.getColumnCount() ? input.getColumnType(column) : ColumnType.LONG);
            }
        }
    }

    /**
     * How many leading ORDER BY keys of {@code spec} the input plan already delivers: positive when in the requested
     * direction, negative when in the exact reverse direction, or 0 when none.
     */
    static int deliveredKeys(LogicalPlan input, WindowSpec spec) {
        final IntList colIds = spec.getOrderByColumnIds();
        final int keyCount = colIds.size();
        if (keyCount == 0) {
            return 0;
        }
        if (spec.isOrderDelivered()) {
            return keyCount;
        }
        final ObjList<SortDirection> dirs = spec.getOrderByDirections();

        // 1) Multi-key order delivered by an upstream SortPlan through order-preserving nodes (only direct column
        //    references in ProjectPlan so exact tie boundaries are preserved for multi-key prefixes).
        int fromSort = deliveredFromSort(input, colIds, dirs, spec);

        // 2) Multi-key stored order from the underlying table scan (handles both forward and reverse scan directions).
        int fromStorage = deliveredFromStorage(input, colIds, dirs, spec);

        int best = Math.abs(fromSort) >= Math.abs(fromStorage) ? fromSort : fromStorage;
        if (best != 0) {
            return best;
        }

        // 3) Single-key order proved by PhysicalProperties.orderOf (e.g., designated timestamp, stream GROUP BY,
        //    SAMPLE BY, UNION ALL merge, monotone projection).
        if (spec.getOrderByNullPlacement(0) != null) {
            return 0;
        }
        final int firstIndex = input.getOutput().getColumnIndexById(colIds.getQuick(0));
        if (firstIndex >= 0) {
            final PhysicalProperties.ScanDirection order = PhysicalProperties.orderOf(input, firstIndex);
            if (order == PhysicalProperties.ScanDirection.FORWARD || order == PhysicalProperties.ScanDirection.BACKWARD) {
                final boolean wantAsc = dirs.getQuick(0) == SortDirection.ASCENDING;
                final boolean gotAsc = order == PhysicalProperties.ScanDirection.FORWARD;
                return wantAsc == gotAsc ? 1 : -1;
            }
        }
        return 0;
    }

    private static int deliveredFromSort(LogicalPlan input, IntList specColIds, ObjList<SortDirection> specDirs, WindowSpec spec) {
        final int keyCount = specColIds.size();
        final IntList mapped = new IntList(keyCount);
        for (int i = 0; i < keyCount; i++) {
            mapped.add(specColIds.getQuick(i));
        }
        LogicalPlan node = input;
        while (node != null) {
            if (node instanceof SortPlan sort && sort.requiresSort()) {
                final IntList sortCols = sort.getColumnIds();
                final ObjList<SortDirection> sortDirs = sort.getDirections();
                final int max = Math.min(keyCount, sortCols.size());
                int sign = 0;
                int matched = 0;
                for (int i = 0; i < max; i++) {
                    if (mapped.getQuick(i) < 0 || sortCols.getQuick(i) != mapped.getQuick(i)) {
                        break;
                    }
                    final int s = specDirs.getQuick(i) == sortDirs.getQuick(i) ? 1 : -1;
                    final NullPlacement sortNulls = sort.getNullPlacement(i);
                    final NullPlacement specNulls = spec.getOrderByNullPlacement(i);
                    final NullPlacement expectedSortNulls = s < 0 && specNulls != null ? specNulls.reverse() : specNulls;
                    if (sortNulls != expectedSortNulls) {
                        break;
                    }
                    if (i == 0) {
                        sign = s;
                    } else if (s != sign) {
                        break;
                    }
                    matched++;
                }
                return sign * matched;
            }
            if (node instanceof ProjectPlan project) {
                final OutputSchema out = project.getOutput();
                final OutputSchema childOut = project.getChild().getOutput();
                for (int i = 0; i < keyCount; i++) {
                    final int id = mapped.getQuick(i);
                    if (id < 0) {
                        continue;
                    }
                    final int idx = out.getColumnIndexById(id);
                    if (idx >= 0 && project.getExpressions().getQuick(idx) instanceof ColumnExpression col
                            && col.isDirectReference()) {
                        final int childIdx = childOut.getColumnIndexById(col.getColumnId());
                        final int outType = out.getColumnType(idx);
                        if (childIdx >= 0 && col.getDataType() == outType && childOut.getColumnType(childIdx) == outType) {
                            mapped.setQuick(i, col.getColumnId());
                        } else {
                            mapped.setQuick(i, -1);
                        }
                    } else {
                        mapped.setQuick(i, -1);
                    }
                }
                if (mapped.getQuick(0) < 0) {
                    return 0;
                }
            }
            node = PhysicalProperties.orderedInput(node);
        }
        return 0;
    }

    private static int deliveredFromStorage(LogicalPlan input, IntList specColIds, ObjList<SortDirection> specDirs, WindowSpec spec) {
        final ScanPlan scan = StorageOrderProof.orderBase(input);
        if (scan == null) {
            return 0;
        }
        final PhysicalProperties.ScanDirection read = PhysicalProperties.scanDirection(scan);
        if (read != PhysicalProperties.ScanDirection.FORWARD && read != PhysicalProperties.ScanDirection.BACKWARD) {
            return 0;
        }
        final boolean isBackward = read == PhysicalProperties.ScanDirection.BACKWARD;
        final int keyCount = specColIds.size();
        final IntList prefixIds = new IntList(keyCount);
        final ObjList<SortDirection> prefixDirs = new ObjList<>(keyCount);
        int fwd = 0;
        for (int k = 1; k <= keyCount; k++) {
            if (spec.getOrderByNullPlacement(k - 1) != null) {
                break;
            }
            prefixIds.add(specColIds.getQuick(k - 1));
            prefixDirs.add(specDirs.getQuick(k - 1));
            if (StorageOrderProof.isStoredOrder(input, scan, prefixIds, prefixDirs, isBackward)) {
                fwd = k;
            } else {
                break;
            }
        }
        if (fwd > 0) {
            return fwd;
        }
        prefixIds.clear();
        prefixDirs.clear();
        int rev = 0;
        for (int k = 1; k <= keyCount; k++) {
            if (spec.getOrderByNullPlacement(k - 1) != null) {
                break;
            }
            prefixIds.add(specColIds.getQuick(k - 1));
            prefixDirs.add(specDirs.getQuick(k - 1) == SortDirection.ASCENDING ? SortDirection.DESCENDING : SortDirection.ASCENDING);
            if (StorageOrderProof.isStoredOrder(input, scan, prefixIds, prefixDirs, isBackward)) {
                rev = k;
            } else {
                break;
            }
        }
        return -rev;
    }

    private static int columnOf(int slot, IntList slots) {
        final int column = slots.indexOf(slot, 0, slots.size());
        assert column >= 0 : "a step before this one dropped a value it reads";
        return column;
    }

    private static IntList columnsOf(IntList values, IntList slots) {
        final IntList columns = new IntList(values.size());
        for (int i = 0, n = values.size(); i < n; i++) {
            columns.add(columnOf(values.getQuick(i), slots));
        }
        return columns;
    }

    private static IntList oneBased(IntList columns) {
        final IntList keys = new IntList(columns.size());
        for (int i = 0, n = columns.size(); i < n; i++) {
            keys.add(columns.getQuick(i) + 1);
        }
        return keys;
    }

    // the columns, each with its type
    private IntList typed(IntList columns) {
        final IntList typed = new IntList(2 * columns.size());
        for (int i = 0, n = columns.size(); i < n; i++) {
            typed.add(columns.getQuick(i));
            typed.add(input.getColumnType(columns.getQuick(i)));
        }
        return typed;
    }

    /**
     * The slots that the calls of a step read, see {@link WindowSteps}, while the calls are assigned to steps.
     */
    static final class Slots {
        // by call: the values it reads
        final ObjList<IntList> arguments = new ObjList<>();
        final IntList calls = new IntList();
        final IntList keys;
        // by call
        final ObjList<IntList> orders = new ObjList<>();
        // the ORDER BY whose peers a call of a stream asks for, or null
        @Nullable IntList peers;

        Slots(IntList keys) {
            this.keys = keys;
        }

        void add(int call, IntList arguments, IntList order) {
            calls.add(call);
            this.arguments.add(arguments);
            orders.add(order);
        }

        /**
         * Adds every slot that the step reads to {@code read}.
         */
        void addTo(IntHashSet read) {
            read.addAll(keys);
            for (int i = 0, n = calls.size(); i < n; i++) {
                read.addAll(arguments.getQuick(i));
                read.addAll(orders.getQuick(i));
            }
        }
    }

    private static final class NonPassThroughStaticSymbolTable implements StaticSymbolTable, QuietCloseable {
        private final StaticSymbolTable delegate;

        private NonPassThroughStaticSymbolTable(StaticSymbolTable delegate) {
            this.delegate = delegate;
        }

        @Override
        public void close() {
            Misc.freeIfCloseable(delegate);
        }

        @Override
        public boolean containsNullValue() {
            return delegate.containsNullValue();
        }

        @Override
        public @Nullable SymbolMapReader getBackingSymbolMapReader() {
            return null;
        }

        @Override
        public int getSymbolCount() {
            return delegate.getSymbolCount();
        }

        @Override
        public long getSymbolTableGeneration() {
            return delegate.getSymbolTableGeneration();
        }

        @Override
        public int keyOf(CharSequence value) {
            return delegate.keyOf(value);
        }

        @Override
        public int keyOf(CharSequence value, int cachedKey) {
            return delegate.keyOf(value, cachedKey);
        }

        @Override
        public CharSequence valueBOf(int key) {
            return delegate.valueBOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            return delegate.valueOf(key);
        }

        @Override
        public CharSequence valueOfOnce(int key) {
            return delegate.valueOfOnce(key);
        }
    }
}
