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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.StorageOrder;
import io.questdb.cairo.sql.TableRowCountProbe;
import io.questdb.cairo.view.ViewRead;
import io.questdb.std.Chars;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

/**
 * A read of a table. Access path planning decides how the scan reads it, see {@link #getAccessPath}, and records the
 * access path facts with it: the index and its keys, the residual and how a filter evaluates it, the intervals, the
 * order the access path emits and the row counts operator planning depends on. Under
 * {@link io.questdb.ParanoiaState#PLAN_PARANOIA_MODE} a read of an access path fact fails until the access path is
 * decided, as {@link #clearAccessPath} forgets it.
 */
public final class ScanPlan extends LeafPlan {
    public static final ObjectFactory<ScanPlan> FACTORY = ScanPlan::new;
    public static final int HINT_FORCE_USE_COVERING = 4;
    public static final int HINT_NO_COVERING = 2;
    public static final int HINT_NO_INDEX = 1;
    public static final int HINT_NO_SYMBOL_PATTERN_INDEX = 8;
    public static final int HINT_PRE_TOUCH = 16;
    private static final int NO_ORIGIN = Integer.MIN_VALUE;
    private static final int PRUNED_TIMESTAMP_ORIGIN = Integer.MIN_VALUE + 1;
    private final IntList authorizedColumnIndexes = new IntList();
    private final LongList authorizedColumns = new LongList();
    private final IntList authorizedOrigins = new IntList();
    private final ObjList<BoundExpression> excludedKeys = new ObjList<>();
    private final IntList indexedColumnIds = new IntList();
    private final ObjList<BoundExpression> indexKeys = new ObjList<>();
    private final LongList joinIntervals = new LongList();
    private final IntList latestKeyValueCounts = new IntList();
    private final ParquetPushdown pushdown = new ParquetPushdown();
    private final IntList referencedColumnIndexes = new IntList();
    private final ObjList<CharSequence> referencedColumnNames = new ObjList<>();
    private final IntList referencedColumnPositions = new IntList();
    private final SortKeys requestedOrder = new SortKeys();
    private final IntList sourceColumnIndexes = new IntList();
    // the order the table keeps its rows in, see StorageOrder
    private final StorageOrder storageOrder = new StorageOrder();
    private final LongList staticIntervals = new LongList();
    private AccessPath accessPath;
    private CharSequence bindingAlias;
    private UnnestSpec countedUnnest;
    private int depth;
    private BoundExpression frameResidual;
    private boolean hasDelta;
    private boolean hasParquetPartitions;
    private int hints;
    private int indexColumnId = -1;
    private SortDirection indexDirection = SortDirection.ASCENDING;
    private IndexOrder indexOrder = IndexOrder.NONE;
    private IndexRead indexRead = IndexRead.NONE;
    private BoundExpression intervalPredicate;
    private IntervalScan intervalScan = IntervalScan.NONE;
    // the authorized columns are ordered once for a detached plan, whose executions read them concurrently
    private boolean isAuthorizationOrdered;
    private boolean isCoveringReadReversible;
    private boolean isExpiringRead;
    private boolean isMasterSuffixRead;
    private boolean isRandomAccess = true;
    private boolean isResidualJitEligible;
    private boolean isRewound;
    private boolean isRowIdKept;
    private boolean isRowIdRead;
    private boolean isSequencedUpdate;
    private boolean isTimestampDropped;
    private boolean isUpdate;
    private WindowJoinStep joinIntervalStep;
    private FunctionExpression keyPattern;
    private CursorExpression keySubquery;
    private BoundExpression limitHi;
    private BoundExpression limitLo;
    private long maxRowCount = Long.MAX_VALUE;
    private long metadataVersion = -1;
    private long minRowCount;
    private int nativeTimestampColumnId = -1;
    private CharSequence nativeTimestampColumnName;
    private int nativeTimestampSourceIndex = -1;
    private int nativeTimestampType = ColumnType.UNDEFINED;
    private long nativeTimestampUpperBound = Long.MAX_VALUE;
    private CharSequence qbName;
    private BoundExpression residual;
    private FilterPlan.Algorithm residualAlgorithm;
    private TableRowCountProbe rowCountProbe;
    private LogicalPlan rowIdFrameReader;
    private SortDirection scanDirection = SortDirection.ASCENDING;
    private TableToken tableToken;
    private ViewRead viewRead;
    private FunctionExpression within;

    @Override
    void ownNames() {
        super.ownNames();
        bindingAlias = Chars.toString(bindingAlias);
        nativeTimestampColumnName = Chars.toString(nativeTimestampColumnName);
        qbName = Chars.toString(qbName);
        OutputSchema.ownNames(referencedColumnNames);
        orderAuthorizedColumns();
        isAuthorizationOrdered = true;
    }

    /**
     * Takes over the columns that the query references in {@code other}, a read of the same table that this one
     * replaces.
     */
    public void addReferencedColumns(ScanPlan other) {
        if (this == other) {
            return;
        }
        for (int i = 0, n = other.referencedColumnIndexes.size(); i < n; i++) {
            final int colIdx = other.referencedColumnIndexes.getQuick(i);
            final CharSequence colName = other.referencedColumnNames.getQuick(i);
            final int colPos = other.referencedColumnPositions.getQuick(i);
            if (!hasReferencedColumn(colIdx, colName, colPos)) {
                referencedColumnIndexes.add(colIdx);
                referencedColumnNames.add(colName);
                referencedColumnPositions.add(colPos);
            }
        }
    }

    private boolean hasReferencedColumn(int colIdx, CharSequence colName, int colPos) {
        for (int i = 0, n = referencedColumnIndexes.size(); i < n; i++) {
            if (referencedColumnIndexes.getQuick(i) == colIdx
                    && referencedColumnPositions.getQuick(i) == colPos
                    && Chars.equals(referencedColumnNames.getQuick(i), colName)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void clear() {
        super.clear();
        authorizedColumnIndexes.clear();
        authorizedColumns.clear();
        authorizedOrigins.clear();
        isAuthorizationOrdered = false;
        indexedColumnIds.clear();
        referencedColumnIndexes.clear();
        referencedColumnNames.clear();
        referencedColumnPositions.clear();
        requestedOrder.clear();
        sourceColumnIndexes.clear();
        storageOrder.clear();
        limitHi = null;
        limitLo = null;
        bindingAlias = null;
        qbName = null;
        metadataVersion = -1;
        nativeTimestampColumnId = -1;
        nativeTimestampColumnName = null;
        nativeTimestampSourceIndex = -1;
        nativeTimestampType = ColumnType.UNDEFINED;
        nativeTimestampUpperBound = Long.MAX_VALUE;
        tableToken = null;
        viewRead = null;
        isExpiringRead = false;
        isUpdate = false;
        isSequencedUpdate = false;
        isRandomAccess = true;
        isRowIdKept = false;
        isRewound = false;
        isRowIdRead = false;
        rowCountProbe = null;
        rowIdFrameReader = null;
        scanDirection = SortDirection.ASCENDING;
        hints = 0;
        clearAccessPath();
    }

    /**
     * Forgets the access path, before access path planning decides it again.
     */
    public void clearAccessPath() {
        accessPath = null;
        depth = 0;
        frameResidual = null;
        hasDelta = false;
        hasParquetPartitions = false;
        excludedKeys.clear();
        indexKeys.clear();
        joinIntervals.clear();
        indexColumnId = -1;
        indexDirection = SortDirection.ASCENDING;
        indexOrder = IndexOrder.NONE;
        indexRead = IndexRead.NONE;
        intervalPredicate = null;
        intervalScan = IntervalScan.NONE;
        staticIntervals.clear();
        countedUnnest = null;
        isCoveringReadReversible = false;
        isMasterSuffixRead = false;
        isTimestampDropped = false;
        joinIntervalStep = null;
        keyPattern = null;
        keySubquery = null;
        latestKeyValueCounts.clear();
        maxRowCount = Long.MAX_VALUE;
        minRowCount = 0;
        residual = null;
        residualAlgorithm = null;
        isResidualJitEligible = false;
        pushdown.clear();
        within = null;
    }

    /**
     * Adds to {@code sink} the names of the table columns the query references or the scan reads, which selecting from
     * the table requires the permission on: the referenced ones in the order the query text first references them,
     * then the ones only the scan reads, in table order.
     */
    public void collectAuthorizedColumnNames(ObjList<CharSequence> sink) {
        if (!isAuthorizationOrdered) {
            orderAuthorizedColumns();
        }
        for (int i = 0, n = authorizedColumns.size(); i < n; i++) {
            final int origin = authorizedOrigins.getQuick((int) authorizedColumns.getQuick(i));
            if (origin == PRUNED_TIMESTAMP_ORIGIN) {
                sink.add(nativeTimestampColumnName);
            } else {
                sink.add(origin < 0 ? getOutput().getColumnName(-origin - 1) : referencedColumnNames.getQuick(origin));
            }
        }
    }

    /**
     * How the scan reads the table, which access path planning decides; null until it has.
     */
    public AccessPath getAccessPath() {
        checkPhysicalRead("ScanPlan.accessPath");
        return accessPath;
    }

    /**
     * The alias the query gives this table scan, or the table name when unaliased; null for synthetic scans.
     */
    public @Nullable CharSequence getBindingAlias() {
        return bindingAlias;
    }

    /**
     * The {@code qb_name} of the query block that bound this scan, or null when the block has none.
     */
    public @Nullable CharSequence getQbName() {
        return qbName;
    }

    /**
     * The table indexes of the columns {@link #collectAuthorizedColumnNames} names, in its order.
     */
    public IntList getAuthorizedColumnIndexes() {
        if (!isAuthorizationOrdered) {
            orderAuthorizedColumns();
        }
        return authorizedColumnIndexes;
    }

    /**
     * The UNNEST step of the join whose master the scan is, for which the parallel filter over the scan counts the
     * rows of each master row it keeps, so that the LIMIT the scan is read for as {@link #isMasterSuffixRead} says
     * reads just the last master rows that join its rows, see {@link PlanToFactoryRules#countedUnnest}. Null when the
     * filter counts its own rows.
     */
    public @Nullable UnnestSpec getCountedUnnest() {
        checkAccessPath("ScanPlan.countedUnnest");
        return countedUnnest;
    }

    /**
     * The row count the filter over a covering index or symbol pattern access path may stop after: the plain LIMIT
     * count of the consumers when they request no order, or the order of a single column that a forward read of the
     * rows in the order the scan is declared to read them in delivers, which both access paths keep, see
     * {@link StorageOrderProof#declaredReadDirection}; otherwise null.
     */
    public BoundExpression getCoveredFilterLimit() {
        if (limitHi != null) {
            return null;
        }
        return requestedOrder.isEmpty() || requestedOrder.size() == 1 && StorageOrderProof.declaredReadDirection(this, this,
                requestedOrder.getColumnIds().getQuick(0), requestedOrder.getDirections().getQuick(0)) == SortDirection.ASCENDING ? limitLo : null;
    }

    /**
     * The generation depth of the query level the scan belongs to: 0 for the statement, one more for each sub-query
     * around it. It caps how deep interval extraction speculates on sub-query bounds.
     */
    public int getDepth() {
        checkAccessPath("ScanPlan.depth");
        return depth;
    }

    /**
     * The key values the index access path excludes: the symbol values it reads are all the others.
     */
    public ObjList<BoundExpression> getExcludedKeys() {
        checkAccessPath("ScanPlan.excludedKeys");
        return excludedKeys;
    }

    /**
     * The filter the scan applies if it reads page frames in place of the rows its symbol keys select from the index,
     * see {@link #readFrames}; null for a scan that reads no symbol keys from an index.
     */
    public BoundExpression getFrameResidual() {
        checkAccessPath("ScanPlan.frameResidual");
        return frameResidual;
    }

    /**
     * The row count a filter over the scan may stop after: the plain LIMIT count of its consumers when the scan
     * delivers the order they request, otherwise null; for a scan read as {@link #isMasterSuffixRead} says, the lower
     * bound of the LIMIT that controls the count.
     */
    public BoundExpression getFilterLimit() {
        if (isMasterSuffixRead) {
            return limitLo;
        }
        if (limitHi != null) {
            return null;
        }
        return requestedOrder.isEmpty() || getStoredReadDirection() == scanDirection ? limitLo : null;
    }

    public int getHints() {
        return hints;
    }

    /**
     * The id of the column whose index the access path reads, -1 for none.
     */
    public int getIndexColumnId() {
        checkAccessPath("ScanPlan.indexColumnId");
        return indexColumnId;
    }

    /**
     * The direction the access path reads the row ids of each key from the index in.
     */
    public SortDirection getIndexDirection() {
        checkAccessPath("ScanPlan.indexDirection");
        return indexDirection;
    }

    public IntList getIndexedColumnIds() {
        return indexedColumnIds;
    }

    /**
     * The key values whose rows the index access path reads.
     */
    public ObjList<BoundExpression> getIndexKeys() {
        checkAccessPath("ScanPlan.indexKeys");
        return indexKeys;
    }

    /**
     * The requested order the index access path emits its rows in.
     */
    public IndexOrder getIndexOrder() {
        checkAccessPath("ScanPlan.indexOrder");
        return indexOrder;
    }

    /**
     * How the access path reads the index of {@link #getIndexColumnId}.
     */
    public IndexRead getIndexRead() {
        checkAccessPath("ScanPlan.indexRead");
        return indexRead;
    }

    /**
     * The predicate the generator extracts the intervals of a {@link IntervalScan#RUNTIME runtime} interval scan from as
     * it instantiates the functions of their bounds: the predicate of the filter the scan fuses with; null for any other
     * scan, and where only the execution context bounds the intervals.
     */
    public BoundExpression getIntervalPredicate() {
        checkAccessPath("ScanPlan.intervalPredicate");
        return intervalPredicate;
    }

    /**
     * How the scan reads the partitions of the table through intervals, which access path planning decides.
     */
    public IntervalScan getIntervalScan() {
        checkAccessPath("ScanPlan.intervalScan");
        return intervalScan;
    }

    /**
     * The static intervals of the window join master the scan narrows its intervals to, see
     * {@link #getJoinIntervalStep}.
     */
    public LongList getJoinIntervals() {
        checkAccessPath("ScanPlan.joinIntervals");
        return joinIntervals;
    }

    /**
     * The window join step whose window widens the {@link #getJoinIntervals master intervals} the scan of its slave
     * reads, or null.
     */
    public WindowJoinStep getJoinIntervalStep() {
        checkAccessPath("ScanPlan.joinIntervalStep");
        return joinIntervalStep;
    }

    /**
     * The conjunct of the {@link #getResidual residual} whose matching symbol values the pattern access path reads from
     * the index; the other conjuncts of the residual filter the rows the pattern admits.
     */
    public FunctionExpression getKeyPattern() {
        checkAccessPath("ScanPlan.keyPattern");
        return keyPattern;
    }

    /**
     * The sub-query whose values the index access path reads the rows of.
     */
    public CursorExpression getKeySubquery() {
        checkAccessPath("ScanPlan.keySubquery");
        return keySubquery;
    }

    /**
     * How many values of each LATEST BY key, in key order, the residual of a
     * {@link AccessPath#LATEST_BY_SYMBOLS LATEST_BY_SYMBOLS} scan admits, {@link Integer#MAX_VALUE} for a key it does
     * not bound; empty for any other access path and for a scan without residual. The factory estimates the key
     * combinations it may find from them.
     */
    public IntList getLatestKeyValueCounts() {
        checkAccessPath("ScanPlan.latestKeyValueCounts");
        return latestKeyValueCounts;
    }

    /**
     * The upper bound of the LIMIT that bounds the rows the scan's consumers read, or null.
     */
    public BoundExpression getLimitHi() {
        return limitHi;
    }

    /**
     * The LIMIT that bounds the rows the scan's consumers read, or null when they may read every row; a filter
     * over the scan may stop once it has produced that many rows.
     */
    public BoundExpression getLimitLo() {
        return limitLo;
    }

    /**
     * The most rows the table may hold for the choices operator planning made from its row count to hold, see
     * {@link #keepRowCountWithin}; {@link Long#MAX_VALUE} when no choice depends on it.
     */
    public long getMaxRowCount() {
        checkAccessPath("ScanPlan.maxRowCount");
        return maxRowCount;
    }

    public long getMetadataVersion() {
        return metadataVersion;
    }

    /**
     * The fewest rows the table may hold for the choices operator planning made from its row count to hold, see
     * {@link #keepRowCountWithin}; 0 when no choice depends on it.
     */
    public long getMinRowCount() {
        checkAccessPath("ScanPlan.minRowCount");
        return minRowCount;
    }

    public int getNativeTimestampColumnId() {
        return nativeTimestampColumnId;
    }

    /**
     * The column name of the native timestamp when pruned from the scan output after interval absorption, or null.
     */
    public @Nullable CharSequence getNativeTimestampColumnName() {
        return nativeTimestampColumnName;
    }

    public void setNativeTimestampColumnName(@Nullable CharSequence nativeTimestampColumnName) {
        this.nativeTimestampColumnName = nativeTimestampColumnName;
    }

    /**
     * The table column index of the native timestamp, which the output need not hold.
     */
    public int getNativeTimestampSourceIndex() {
        return nativeTimestampSourceIndex;
    }

    public int getNativeTimestampType() {
        return nativeTimestampType;
    }

    public long getNativeTimestampUpperBound() {
        return nativeTimestampUpperBound;
    }

    public IntList getReferencedColumnIndexes() {
        return referencedColumnIndexes;
    }

    public ObjList<CharSequence> getReferencedColumnNames() {
        return referencedColumnNames;
    }

    public IntList getReferencedColumnPositions() {
        return referencedColumnPositions;
    }

    /**
     * The order the consumers of the scan would like its rows in; an index access path may deliver it.
     */
    public SortKeys getRequestedOrder() {
        return requestedOrder;
    }

    /**
     * The Parquet row-group pushdown conditions of the residual, which operator planning records, see
     * {@link ParquetPushdown}.
     */
    public ParquetPushdown getPushdown() {
        checkAccessPath("ScanPlan.pushdown");
        return pushdown;
    }

    /**
     * The predicate the access path filters the rows it reads with, null for none. The pattern access path filters
     * with it whole, its key pattern included.
     */
    public BoundExpression getResidual() {
        checkAccessPath("ScanPlan.residual");
        return residual;
    }

    /**
     * How the generator applies the residual, which operator planning records where the generator builds a filter over
     * it whose execution it chooses: over page frames, where it may also fold or gate the residual, see
     * {@link FilterPlan.Algorithm}, over a covering index and within a pattern scan.
     */
    public FilterPlan.Algorithm getResidualAlgorithm() {
        checkAccessPath("ScanPlan.residualAlgorithm");
        return residualAlgorithm;
    }

    /**
     * The probe the scan's frames report the table's row count to at each cursor open, for an operator that makes a
     * choice from it again at each execution, see {@link #observeRowCount}; null when none does.
     */
    public TableRowCountProbe getRowCountProbe() {
        return rowCountProbe;
    }

    /**
     * The plan above the scan that may read the page frames of its rows in parallel instead of reading them back by
     * row id, see {@link #isRowIdRead}: a filter, or the HORIZON JOIN, or the aggregate over it, whose master the rows
     * are; null when none does.
     */
    public LogicalPlan getRowIdFrameReader() {
        return rowIdFrameReader;
    }

    /**
     * The direction the scan reads the table in, relative to the order the table keeps its rows in, see
     * {@link #getStorageOrder()}.
     */
    public SortDirection getScanDirection() {
        return scanDirection;
    }

    /**
     * The order the table keeps its rows in: a scan reading forward emits its rows in it and one reading backward in
     * its reverse, see {@link #getScanDirection()}, unless its access path emits them out of it, see
     * {@link #isTimestampDropped()}.
     */
    public StorageOrder getStorageOrder() {
        return storageOrder;
    }

    /**
     * The direction in which to read the table, in the order it keeps its rows in, to deliver the order the consumers
     * request of a single column, see {@link StorageOrderProof#readDirection}; null when they request no single column
     * or no read of the stored order delivers its order.
     */
    public @Nullable SortDirection getStoredReadDirection() {
        return requestedOrder.size() == 1
                ? StorageOrderProof.readDirection(this, this, requestedOrder.getColumnIds().getQuick(0), requestedOrder.getDirections().getQuick(0))
                : null;
    }

    public IntList getSourceColumnIndexes() {
        return sourceColumnIndexes;
    }

    /**
     * The intervals of a {@link IntervalScan#STATIC static} interval scan as sorted [lo, hi] pairs at the precision
     * of the designated timestamp, empty for any other scan.
     */
    public LongList getStaticIntervals() {
        checkAccessPath("ScanPlan.staticIntervals");
        return staticIntervals;
    }

    public TableToken getTableToken() {
        return tableToken;
    }

    /**
     * The read of the table through the view the scan reads it through, or null for a scan that reads its table
     * directly, see {@link #setViewRead}.
     */
    public ViewRead getViewRead() {
        return viewRead;
    }

    /**
     * The within() conjunct whose GeoHash prefixes the indexed LATEST BY access path matches, or null.
     */
    public FunctionExpression getWithin() {
        checkAccessPath("ScanPlan.within");
        return within;
    }

    /**
     * Whether a covering index scan keeps an index scan as its backup, for a key that may be NULL.
     */
    public boolean hasCoveringBackup() {
        return !hasHint(HINT_FORCE_USE_COVERING) && hasNullableKey();
    }

    /**
     * Whether the table holds any cold Delta partition at access path planning, making its declared row count neither
     * an upper bound nor a floor on the rows the scan returns.
     */
    public boolean hasDelta() {
        checkAccessPath("ScanPlan.hasDelta");
        return hasDelta;
    }

    public boolean hasHint(int hint) {
        return (hints & hint) != 0;
    }

    /**
     * Whether the table had Parquet partitions when access path planning read its intervals, which depend on it, see
     * {@link io.questdb.griffin.IntervalExtractor}.
     */
    public boolean hasParquetPartitions() {
        checkAccessPath("ScanPlan.hasParquetPartitions");
        return hasParquetPartitions;
    }

    /**
     * Whether an index key may be NULL: a NULL literal, or a bind variable whose value execution supplies.
     */
    public boolean hasNullableKey() {
        checkAccessPath("ScanPlan.indexKeys");
        for (int i = 0, n = indexKeys.size(); i < n; i++) {
            final BoundExpression key = indexKeys.getQuick(i);
            if (key instanceof BindVariableExpression || key instanceof ConstantExpression constant && switch (ColumnType.tagOf(constant.getDataType())) {
                case ColumnType.CHAR -> constant.getLongValue() == 0;
                case ColumnType.STRING -> constant.getStrValue() == null;
                case ColumnType.VARCHAR -> constant.getVarcharValue() == null;
                default -> true;
            }) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a covering index scan has no backup for a key that may be NULL, because the {@code force_use_covering}
     * hint suppresses it.
     */
    public boolean isCoveringBackupSuppressed() {
        return hasHint(HINT_FORCE_USE_COVERING) && hasNullableKey();
    }

    /**
     * Whether a covering index scan emits its rows in the direction of the index scan that it stands for, as one of the
     * batch engine does. Any other emits them forward.
     */
    public boolean isCoveringReadReversible() {
        checkAccessPath("ScanPlan.isCoveringReadReversible");
        return isCoveringReadReversible;
    }

    /**
     * True when this read of the table applies its EXPIRE ROWS policy.
     */
    public boolean isExpiringRead() {
        return isExpiringRead;
    }

    /**
     * Whether the generator has the scan return its last rows ahead of the filter over the residual, if any, and read
     * its page frames last one first: the scan is read as {@link #isMasterSuffixRead} says and no parallel filter over
     * it returns the last rows that pass the filter.
     */
    public boolean isLastRowsRead() {
        return isMasterSuffixRead && (residualAlgorithm == null || !residualAlgorithm.isParallel());
    }

    /**
     * Whether a {@link LimitPlan.Application#MASTER_SUFFIX} LIMIT over the join whose master the scan is reads the last
     * rows of the scan that its bounds, {@link #getLimitLo} and {@link #getLimitHi}, ask for, and older ones while the
     * join emits too few, which operator planning records.
     */
    public boolean isMasterSuffixRead() {
        checkAccessPath("ScanPlan.isMasterSuffixRead");
        return isMasterSuffixRead;
    }

    /**
     * Whether the consumers request the order of a single column that a read of the table in the order it keeps its
     * rows in delivers, in either direction, see {@link #getStoredReadDirection()}.
     */
    public boolean isStoredOrderRequested() {
        return getStoredReadDirection() != null;
    }

    public boolean isRandomAccess() {
        return isRandomAccess;
    }

    /**
     * Whether the generator compiles the residual with the JIT, which operator planning records where the execution
     * context enables the JIT: the residual of a page-frame scan it filters in parallel, see
     * {@link #getResidualAlgorithm}, and the residual of a LATEST BY scan that reads no index. The generator builds the
     * Java filter when the JIT declines the residual.
     */
    public boolean isResidualJitEligible() {
        checkAccessPath("ScanPlan.isResidualJitEligible");
        return isResidualJitEligible;
    }

    /**
     * Whether the parallel filter over the residual, as operator planning records it, pre-touches the column memory
     * of the rows it keeps, which the {@code enable_pre_touch} hint asks of the scan.
     */
    public boolean isResidualPreTouched() {
        checkAccessPath("ScanPlan.residualAlgorithm");
        return residualAlgorithm == FilterPlan.Algorithm.PARALLEL && hasHint(HINT_PRE_TOUCH);
    }

    /**
     * Whether the access path emits the rows in the order the consumers request.
     */
    public boolean isRequestedOrderDelivered() {
        checkAccessPath("ScanPlan.indexOrder");
        return accessPath == AccessPath.SORTED_SYMBOL_INDEX || indexOrder.isRequested();
    }

    /**
     * Whether the generator reads the partitions of the table through intervals: the ones the predicate implies, the
     * ones the execution context overrides or the ones a window join narrows the scan to.
     */
    public boolean isIntervalScan() {
        checkAccessPath("ScanPlan.isIntervalScan");
        return intervalScan != IntervalScan.NONE;
    }

    /**
     * Whether the consumer of the statement reads the update row ids of this scan's rows, see
     * {@link io.questdb.griffin.SqlCompiler#compile(CharSequence, io.questdb.griffin.SqlExecutionContext, TableToken)}.
     */
    public boolean isRowIdKept() {
        return isRowIdKept;
    }

    /**
     * True when the scan belongs to the client-side compilation of an UPDATE of a WAL table, see
     * {@link io.questdb.griffin.bind.UpdateTarget#isSequenced()}, and is not the scan of a sub-query whose rows
     * binding consumes, which the client runs: the client only validates the statement, so the scan reads no rows and
     * takes no reader, and only the WAL apply job reads the rows. The target binds the sequencer metadata; a
     * sub-query's scan binds the table it reads as any scan does.
     */
    public boolean isSequencedUpdate() {
        return isSequencedUpdate;
    }

    /**
     * True when a nested loop reads the rows of the scan again for each row of its other input.
     */
    public boolean isRewound() {
        return isRewound;
    }

    /**
     * True when a consumer reads the scan's rows back by row id without a sort between them, unless a frame reader
     * takes their page frames in parallel instead, see {@link #getRowIdFrameReader}.
     */
    public boolean isRowIdRead() {
        return isRowIdRead;
    }

    /**
     * Whether the access path emits rows out of the order the table keeps them in, see {@link #getStorageOrder()}, so
     * its metadata declares no timestamp.
     */
    public boolean isTimestampDropped() {
        checkAccessPath("ScanPlan.isTimestampDropped");
        return isTimestampDropped;
    }

    /**
     * True when the scan reads the target table of an UPDATE, which the binder opened for write.
     */
    public boolean isUpdate() {
        return isUpdate;
    }

    /**
     * Records that a choice of operator planning holds only while the table holds {@code min} to {@code max} rows: a
     * cursor open of the scan that finds another row count asks for the statement to be compiled again.
     */
    public void keepRowCountWithin(long min, long max) {
        minRowCount = Math.max(minRowCount, min);
        maxRowCount = Math.min(maxRowCount, max);
    }

    /**
     * Records the columns of the scan the query references, with the text position of their first reference; the
     * binder calls it once the query is bound, before any pass prunes them. A scan that reads a table through a view
     * records none: the view's own text references its columns, and the view's permission covers them.
     */
    public void markReferencedColumns(IntIntHashMap referencePositions) {
        final OutputSchema output = getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int index = referencePositions.keyIndex(output.getColumnId(i));
            if (index < 0) {
                referencedColumnIndexes.add(sourceColumnIndexes.getQuick(i));
                referencedColumnNames.add(output.getColumnName(i));
                referencedColumnPositions.add(referencePositions.valueAt(index));
            }
        }
    }

    /**
     * Marks this read of the table as one that applies its EXPIRE ROWS policy, see {@link #isExpiringRead}.
     */
    public void markExpiringRead() {
        isExpiringRead = true;
    }

    public void markRowIdKept() {
        isRowIdKept = true;
    }

    public void markRowIdRead(LogicalPlan frameReader) {
        checkRewritable("ScanPlan.markRowIdRead");
        isRowIdRead = true;
        rowIdFrameReader = frameReader;
    }

    /**
     * Marks the scan as part of the client-side compilation of an UPDATE of a WAL table, see
     * {@link #isSequencedUpdate}; the binder marks every scan it binds for such a statement but the scans of a
     * sub-query whose rows binding consumes.
     */
    public void markSequencedUpdate() {
        isSequencedUpdate = true;
    }

    /**
     * Has the LIMIT over the join whose master the scan is read the scan as {@link #isMasterSuffixRead} says, or, when
     * {@code limit} is null, read every row of it. {@code countedUnnest}: see {@link #getCountedUnnest()}.
     */
    public void readMasterSuffix(@Nullable LimitPlan limit, @Nullable UnnestSpec countedUnnest) {
        this.countedUnnest = countedUnnest;
        isMasterSuffixRead = limit != null;
        limitLo = limit != null ? limit.getLo() : null;
        limitHi = limit != null ? limit.getHi() : null;
    }

    public ScanPlan of(TableToken tableToken, long metadataVersion, int position) {
        return of(tableToken, metadataVersion, position, false);
    }

    /**
     * Makes a scan that reads the rows of symbol keys from the index read every page frame of its intervals, filtered
     * by {@link #getFrameResidual}, as it does without the index.
     */
    public void readFrames() {
        accessPath = AccessPath.PAGE_FRAMES;
        residual = frameResidual;
        frameResidual = null;
        excludedKeys.clear();
        indexKeys.clear();
        indexColumnId = -1;
        indexDirection = SortDirection.ASCENDING;
        indexOrder = IndexOrder.NONE;
        indexRead = IndexRead.NONE;
        isTimestampDropped = false;
    }

    /**
     * Asks the scan's frames to report the table's row count at each cursor open, for an operator that makes a choice
     * from it again at each execution, see {@link BuildSideRule}, and returns the probe they report to.
     */
    public TableRowCountProbe observeRowCount() {
        if (rowCountProbe == null) {
            rowCountProbe = new TableRowCountProbe();
        }
        return rowCountProbe;
    }

    public ScanPlan of(TableToken tableToken, long metadataVersion, int position, boolean isUpdate) {
        this.tableToken = Objects.requireNonNull(tableToken);
        this.metadataVersion = metadataVersion;
        this.isUpdate = isUpdate;
        setPosition(position);
        return this;
    }

    public void setAccessPath(AccessPath accessPath, BoundExpression residual) {
        this.accessPath = accessPath;
        this.residual = residual;
    }

    public void setDepth(int depth) {
        this.depth = depth;
    }

    public void setExcludedKeys(ObjList<BoundExpression> keys) {
        excludedKeys.clear();
        excludedKeys.addAll(keys);
    }

    /**
     * Records the filter of a scan that reads the rows of symbol keys from the index, were it to read page frames
     * instead, see {@link #readFrames}.
     */
    public void setFrameResidual(BoundExpression frameResidual) {
        this.frameResidual = frameResidual;
    }

    public void setHasDelta(boolean hasDelta) {
        this.hasDelta = hasDelta;
    }

    public void setHasParquetPartitions(boolean hasParquetPartitions) {
        this.hasParquetPartitions = hasParquetPartitions;
    }

    public void setHints(int hints) {
        this.hints = hints;
    }

    public void setCoveringReadReversible(boolean isCoveringReadReversible) {
        this.isCoveringReadReversible = isCoveringReadReversible;
    }

    public void setIndex(int columnId, IndexRead read) {
        indexColumnId = columnId;
        indexRead = read;
    }

    public void setIndexKeys(ObjList<BoundExpression> keys) {
        indexKeys.clear();
        indexKeys.addAll(keys);
    }

    public void setIndexOrder(IndexOrder order, SortDirection direction) {
        indexOrder = order;
        indexDirection = direction;
    }

    /**
     * Narrows the intervals the scan of a window join slave reads to the static {@code intervals} of the join master,
     * widened by the window of {@code step}.
     */
    public void setJoinIntervals(WindowJoinStep step, LongList intervals) {
        joinIntervalStep = step;
        joinIntervals.clear();
        joinIntervals.add(intervals);
    }

    /**
     * Records the conjunct of the residual that drives the pattern access path, see {@link #getKeyPattern}.
     */
    public void setKeyPattern(FunctionExpression pattern) {
        keyPattern = pattern;
    }

    public void setKeySubquery(CursorExpression subquery) {
        keySubquery = subquery;
    }

    public void setLimit(BoundExpression lo, BoundExpression hi) {
        checkRewritable("ScanPlan.setLimit");
        limitLo = lo;
        limitHi = hi;
    }

    public void setNativeTimestamp(int columnId, int columnType, int sourceIndex) {
        assert columnId < 0 || sourceIndex >= 0 : "a native timestamp is a column of the table";
        nativeTimestampColumnId = columnId;
        nativeTimestampType = columnType;
        nativeTimestampSourceIndex = sourceIndex;
    }

    public void setNativeTimestampUpperBound(long upperBound) {
        nativeTimestampUpperBound = upperBound;
    }

    public void setRandomAccess(boolean isRandomAccess) {
        this.isRandomAccess = isRandomAccess;
    }

    public void setResidualAlgorithm(FilterPlan.Algorithm residualAlgorithm) {
        this.residualAlgorithm = residualAlgorithm;
    }

    public void setResidualJitEligible(boolean isResidualJitEligible) {
        this.isResidualJitEligible = isResidualJitEligible;
    }

    public void setRewound(boolean isRewound) {
        checkRewritable("ScanPlan.setRewound");
        this.isRewound = isRewound;
    }

    public void setScanDirection(SortDirection scanDirection) {
        this.scanDirection = scanDirection;
    }

    /**
     * Records how the scan reads the partitions through intervals, with the intervals as sorted [lo, hi] pairs when
     * they are {@link IntervalScan#STATIC static}, and the predicate they come from, see {@link #getIntervalPredicate},
     * when runtime values bound them.
     */
    public void setIntervalScan(IntervalScan intervalScan, LongList staticIntervals, BoundExpression predicate) {
        this.intervalScan = intervalScan;
        this.staticIntervals.clear();
        if (intervalScan == IntervalScan.STATIC) {
            this.staticIntervals.add(staticIntervals);
        }
        intervalPredicate = intervalScan == IntervalScan.RUNTIME ? predicate : null;
    }

    public void setTimestampDropped(boolean isTimestampDropped) {
        this.isTimestampDropped = isTimestampDropped;
    }

    /**
     * Records the read of the table through the view the scan reads it through, which the binder builds once for the
     * scan, and the copies of the scan and the frames of its cursor share, see {@link ViewRead}.
     */
    public void setViewRead(ViewRead viewRead) {
        this.viewRead = viewRead;
    }

    public void setBindingAlias(@Nullable CharSequence bindingAlias) {
        this.bindingAlias = bindingAlias;
    }

    public void setQbName(@Nullable CharSequence qbName) {
        this.qbName = qbName;
    }

    public void setWithin(FunctionExpression within) {
        this.within = within;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.columnIds("indexedColumnIds", indexedColumnIds);
        visitor.facts("referencedColumnIndexes", referencedColumnIndexes);
        visitor.facts("referencedColumnNames", referencedColumnNames);
        visitor.facts("referencedColumnPositions", referencedColumnPositions);
        visitor.columnIds("requestedOrder", requestedOrder.getColumnIds());
        visitor.facts("requestedOrder", requestedOrder.getDirections());
        visitor.facts("sourceColumnIndexes", sourceColumnIndexes);
        visitor.fact("accessPath", accessPath);
        visitor.fact("bindingAlias", bindingAlias);
        visitor.reference("countedUnnest", countedUnnest);
        visitor.fact("depth", depth);
        visitor.fact("hasDelta", hasDelta);
        visitor.fact("hasParquetPartitions", hasParquetPartitions);
        visitor.fact("hints", hints);
        visitor.fact("indexDirection", indexDirection);
        visitor.fact("indexOrder", indexOrder);
        visitor.fact("indexRead", indexRead);
        visitor.fact("intervalScan", intervalScan);
        visitor.fact("isCoveringReadReversible", isCoveringReadReversible);
        visitor.fact("isMasterSuffixRead", isMasterSuffixRead);
        visitor.fact("isRandomAccess", isRandomAccess);
        visitor.fact("isResidualJitEligible", isResidualJitEligible);
        visitor.fact("isRewound", isRewound);
        visitor.fact("isRowIdKept", isRowIdKept);
        visitor.fact("isRowIdRead", isRowIdRead);
        visitor.fact("isSequencedUpdate", isSequencedUpdate);
        visitor.fact("isTimestampDropped", isTimestampDropped);
        visitor.fact("isUpdate", isUpdate);
        visitor.facts("joinIntervals", joinIntervals);
        visitor.reference("joinIntervalStep", joinIntervalStep);
        visitor.facts("latestKeyValueCounts", latestKeyValueCounts);
        visitor.fact("maxRowCount", maxRowCount);
        visitor.fact("metadataVersion", metadataVersion);
        visitor.fact("minRowCount", minRowCount);
        visitor.columnId("nativeTimestampColumnId", nativeTimestampColumnId);
        visitor.fact("nativeTimestampColumnName", nativeTimestampColumnName);
        visitor.fact("nativeTimestampSourceIndex", nativeTimestampSourceIndex);
        visitor.fact("nativeTimestampType", nativeTimestampType);
        visitor.fact("nativeTimestampUpperBound", nativeTimestampUpperBound);
        visitor.fact("qbName", qbName);
        pushdown.visitFacts(visitor);
        visitor.fact("residualAlgorithm", residualAlgorithm);
        visitor.fact("rowCountProbe", rowCountProbe);
        visitor.fact("rowIdFrameReader", rowIdFrameReader);
        visitor.fact("scanDirection", scanDirection);
        visitor.facts("staticIntervals", staticIntervals);
        visitor.facts("storageOrderKeys", storageOrder.getPackedKeys());
        visitor.fact("isStorageOrderGlobal", storageOrder.isGlobal());
        visitor.fact("tableToken", tableToken);
        visitor.fact("isExpiringRead", isExpiringRead);
        visitor.fact("viewRead", viewRead);
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        limitLo = PlanReads.expression(limitLo, visitor);
        limitHi = PlanReads.expression(limitHi, visitor);
        indexColumnId = PlanReads.columnId(indexColumnId, -1, visitor);
        residual = PlanReads.expression(residual, visitor);
        intervalPredicate = PlanReads.expression(intervalPredicate, visitor);
        frameResidual = PlanReads.expression(frameResidual, visitor);
        PlanReads.expressions(indexKeys, visitor);
        PlanReads.expressions(excludedKeys, visitor);
        keySubquery = (CursorExpression) PlanReads.expression(keySubquery, visitor);
        keyPattern = (FunctionExpression) PlanReads.expression(keyPattern, visitor);
        within = (FunctionExpression) PlanReads.expression(within, visitor);
    }

    /**
     * Fails, under paranoia, a read of the access path fact {@code fact} before access path planning decides the
     * access path, see {@link #getAccessPath}.
     */
    private void checkAccessPath(String fact) {
        PlanFacts.checkDecided(accessPath != null, fact);
    }

    /**
     * Fills {@link #authorizedColumns} with one {@code position << 32 | table index} key per column the scan
     * authorizes, ordered by its first reference position then table index, {@link #authorizedColumnIndexes} with the
     * table indexes in that order, and {@link #authorizedOrigins}, by table
     * index, with the origin of each: an index into the referenced columns, or {@code -1 - i} for output column
     * {@code i}, which takes the position {@link Integer#MAX_VALUE}.
     */
    private void orderAuthorizedColumns() {
        int columnCount = 0;
        for (int i = 0, n = referencedColumnIndexes.size(); i < n; i++) {
            columnCount = Math.max(columnCount, referencedColumnIndexes.getQuick(i) + 1);
        }
        for (int i = 0, n = sourceColumnIndexes.size(); i < n; i++) {
            columnCount = Math.max(columnCount, sourceColumnIndexes.getQuick(i) + 1);
        }
        if (nativeTimestampColumnName != null && nativeTimestampSourceIndex >= 0) {
            columnCount = Math.max(columnCount, nativeTimestampSourceIndex + 1);
        }
        authorizedOrigins.setAll(columnCount, NO_ORIGIN);
        for (int i = 0, n = referencedColumnIndexes.size(); i < n; i++) {
            final int columnIndex = referencedColumnIndexes.getQuick(i);
            final int origin = authorizedOrigins.getQuick(columnIndex);
            if (origin == NO_ORIGIN || referencedColumnPositions.getQuick(i) < referencedColumnPositions.getQuick(origin)) {
                authorizedOrigins.setQuick(columnIndex, i);
            }
        }
        for (int i = 0, n = sourceColumnIndexes.size(); i < n; i++) {
            final int columnIndex = sourceColumnIndexes.getQuick(i);
            if (authorizedOrigins.getQuick(columnIndex) < 0) {
                authorizedOrigins.setQuick(columnIndex, -i - 1);
            }
        }
        if (nativeTimestampColumnName != null && nativeTimestampSourceIndex >= 0
                && authorizedOrigins.getQuick(nativeTimestampSourceIndex) == NO_ORIGIN) {
            authorizedOrigins.setQuick(nativeTimestampSourceIndex, PRUNED_TIMESTAMP_ORIGIN);
        }
        authorizedColumns.clear();
        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            final int origin = authorizedOrigins.getQuick(columnIndex);
            if (origin != NO_ORIGIN) {
                final int position = origin < 0 ? Integer.MAX_VALUE : referencedColumnPositions.getQuick(origin);
                authorizedColumns.add((long) position << 32 | columnIndex);
            }
        }
        authorizedColumns.sort();
        authorizedColumnIndexes.clear();
        for (int i = 0, n = authorizedColumns.size(); i < n; i++) {
            authorizedColumnIndexes.add((int) authorizedColumns.getQuick(i));
        }
    }

    /**
     * How the scan reads the table, see {@link #getAccessPath}.
     */
    public enum AccessPath {
        /**
         * No row: the intervals or the key values the predicate implies contradict each other, or the residual of an
         * index access path is false.
         */
        EMPTY,
        /**
         * Every partition, or the intervals the predicate implies, page frame by page frame.
         */
        PAGE_FRAMES,
        /**
         * The rows of a single partition in the requested key order, key by key from the index.
         */
        SORTED_SYMBOL_INDEX,
        /**
         * The rows of the index keys, one value or a list, from the index.
         */
        SYMBOL_INDEX,
        /**
         * The rows of every symbol value but the excluded keys, from the index.
         */
        EXCLUDED_SYMBOL_INDEX,
        /**
         * The rows of the symbol values the key sub-query returns, from the index.
         */
        SYMBOL_SUBQUERY,
        /**
         * The rows of the symbol values the key pattern matches, from the index or the covering index, or page frame
         * by page frame, whichever the execution estimates is cheaper.
         */
        SYMBOL_PATTERN,
        /**
         * The distinct values of the key column, from its posting index.
         */
        POSTING_DISTINCT,
        /**
         * The latest row of each value the key sub-query returns.
         */
        LATEST_BY_SUBQUERY,
        /**
         * The latest row of the single index key.
         */
        LATEST_BY_VALUE,
        /**
         * The latest row of each index key, or of every value but the excluded keys.
         */
        LATEST_BY_VALUES,
        /**
         * The latest row of each value of the single key column, from its index.
         */
        LATEST_BY_ALL_INDEXED,
        /**
         * The latest row of each value of the single key column, whose symbol table is static.
         */
        LATEST_BY_STATIC_SYMBOL,
        /**
         * The latest row of each combination of the symbol key columns.
         */
        LATEST_BY_SYMBOLS,
        /**
         * The latest row of each combination of the key columns.
         */
        LATEST_BY_ALL,
        /**
         * The empty stub a client-side UPDATE of a WAL table reads.
         */
        UPDATE_STUB
    }

    /**
     * How an access path reads the index of its key column.
     */
    public enum IndexRead {
        /**
         * Not at all.
         */
        NONE,
        /**
         * The row ids of each key, then the rows.
         */
        INDEX,
        /**
         * The column values the covering index includes, without the rows.
         */
        COVERING
    }

    /**
     * How a scan reads the partitions of its table through intervals: the ones the predicate implies, the ones the
     * execution context overrides or the ones a window join narrows the scan to.
     */
    public enum IntervalScan {
        /**
         * Through no intervals: the scan reads every partition.
         */
        NONE,
        /**
         * Through the intervals planning computed, see {@link #getStaticIntervals}.
         */
        STATIC,
        /**
         * Through intervals that runtime values bound, which the generator extracts with their functions.
         */
        RUNTIME
    }
}
