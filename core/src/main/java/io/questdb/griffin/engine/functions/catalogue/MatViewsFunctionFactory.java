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

package io.questdb.griffin.engine.functions.catalogue;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.RowExpiryUtil;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewColumnMapping;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.CursorBatchSource;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class MatViewsFunctionFactory implements FunctionFactory {
    private static final Log LOG = LogFactory.getLog(MatViewsFunctionFactory.class);
    @TestOnly
    private static volatile Runnable onBucketSamplerCreatedForTesting;
    @TestOnly
    private static volatile Runnable onPeriodSamplerCreatedForTesting;

    public static String getIntervalUnit(char unit) {
        return switch (unit) {
            case 'm' -> "MINUTE";
            case 'h' -> "HOUR";
            case 'd' -> "DAY";
            case 'w' -> "WEEK";
            case 'y' -> "YEAR";
            case 'M' -> "MONTH";
            default -> null;
        };
    }

    /**
     * Test seam: runs whenever {@code ViewsListCursor} invokes
     * {@link MatViewBackfillValidator#createBucketSampler(MatViewDefinition)}.
     * Persistent: fires on every sampler allocation until reset to {@code null}.
     */
    @TestOnly
    public static void setOnBucketSamplerCreatedForTesting(@Nullable Runnable listener) {
        onBucketSamplerCreatedForTesting = listener;
    }

    /**
     * Test seam: runs whenever {@code ViewsListCursor} invokes
     * {@link MatViewBackfillValidator#createPeriodSampler(MatViewDefinition)}.
     * Persistent: fires on every period sampler allocation until reset to {@code null}.
     */
    @TestOnly
    public static void setOnPeriodSamplerCreatedForTesting(@Nullable Runnable listener) {
        onPeriodSamplerCreatedForTesting = listener;
    }

    @Override
    public int getExecutionRequirements() {
        // lists only the objects the caller may see, see SqlExecutionRequirements
        return SqlExecutionRequirements.DISCLOSES_OBJECTS;
    }

    @Override
    public String getSignature() {
        return "materialized_views()";
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.CURSOR;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return new CursorFunction(new MatViewsCursorFactory(sqlExecutionContext.getCairoEngine())) {
            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        };
    }

    private static class MatViewsCursorFactory implements RecordCursorFactory, BatchSourceProvider {
        private static final int COLUMN_VIEW_NAME = 0;
        private static final int COLUMN_REFRESH_TYPE = COLUMN_VIEW_NAME + 1;
        private static final int COLUMN_BASE_TABLE_NAME = COLUMN_REFRESH_TYPE + 1;
        private static final int COLUMN_LAST_REFRESH_START_TIMESTAMP = COLUMN_BASE_TABLE_NAME + 1;
        private static final int COLUMN_LAST_REFRESH_FINISH_TIMESTAMP = COLUMN_LAST_REFRESH_START_TIMESTAMP + 1;
        private static final int COLUMN_VIEW_SQL = COLUMN_LAST_REFRESH_FINISH_TIMESTAMP + 1;
        private static final int COLUMN_TABLE_DIR_NAME = COLUMN_VIEW_SQL + 1;
        private static final int COLUMN_INVALIDATION_REASON = COLUMN_TABLE_DIR_NAME + 1;
        private static final int COLUMN_VIEW_STATUS = COLUMN_INVALIDATION_REASON + 1;
        private static final int COLUMN_REFRESH_PERIOD_HI = COLUMN_VIEW_STATUS + 1;
        private static final int COLUMN_REFRESH_BASE_TABLE_TXN = COLUMN_REFRESH_PERIOD_HI + 1;
        private static final int COLUMN_APPLIED_BASE_TABLE_TXN = COLUMN_REFRESH_BASE_TABLE_TXN + 1;
        private static final int COLUMN_REFRESH_LIMIT = COLUMN_APPLIED_BASE_TABLE_TXN + 1;
        private static final int COLUMN_REFRESH_LIMIT_UNIT = COLUMN_REFRESH_LIMIT + 1;
        private static final int COLUMN_TIMER_TIME_ZONE = COLUMN_REFRESH_LIMIT_UNIT + 1;
        private static final int COLUMN_TIMER_START = COLUMN_TIMER_TIME_ZONE + 1;
        private static final int COLUMN_TIMER_INTERVAL = COLUMN_TIMER_START + 1;
        private static final int COLUMN_TIMER_INTERVAL_UNIT = COLUMN_TIMER_INTERVAL + 1;
        private static final int COLUMN_PERIOD_LENGTH = COLUMN_TIMER_INTERVAL_UNIT + 1;
        private static final int COLUMN_PERIOD_LENGTH_UNIT = COLUMN_PERIOD_LENGTH + 1;
        private static final int COLUMN_PERIOD_DELAY = COLUMN_PERIOD_LENGTH_UNIT + 1;
        private static final int COLUMN_PERIOD_DELAY_UNIT = COLUMN_PERIOD_DELAY + 1;
        private static final int COLUMN_REFRESH_AVG_COMMIT_NANOS = COLUMN_PERIOD_DELAY_UNIT + 1;
        private static final int COLUMN_REFRESH_AVG_SCAN_SAMPLE_NANOS = COLUMN_REFRESH_AVG_COMMIT_NANOS + 1;
        private static final int COLUMN_REFRESH_AVG_SCAN_RANGE_TS_UNITS = COLUMN_REFRESH_AVG_SCAN_SAMPLE_NANOS + 1;
        private static final int COLUMN_REFRESH_GAP_THRESHOLD_TS_UNITS = COLUMN_REFRESH_AVG_SCAN_RANGE_TS_UNITS + 1;
        private static final int COLUMN_TIMERS_REGISTERED = COLUMN_REFRESH_GAP_THRESHOLD_TS_UNITS + 1;
        private static final int COLUMN_EXPIRE_CLAUSE = COLUMN_TIMERS_REGISTERED + 1;
        private static final int COLUMN_EXPIRE_CLEANUP_EVERY = COLUMN_EXPIRE_CLAUSE + 1;
        private static final int COLUMN_EXPIRE_ENFORCEMENT = COLUMN_EXPIRE_CLEANUP_EVERY + 1;
        private static final int COLUMN_BACKFILL_MAX_TS = COLUMN_EXPIRE_ENFORCEMENT + 1;
        private static final int COLUMN_LAST_REFRESH_ERROR = COLUMN_BACKFILL_MAX_TS + 1;
        private static final int COLUMN_UNMAPPED_VIEW_COLUMNS = COLUMN_LAST_REFRESH_ERROR + 1;
        private static final int COLUMN_IGNORED_QUERY_COLUMNS = COLUMN_UNMAPPED_VIEW_COLUMNS + 1;
        private static final RecordMetadata METADATA;
        private final ViewsListCursor cursor;

        public MatViewsCursorFactory(CairoEngine engine) {
            this.cursor = new ViewsListCursor(engine);
        }

        @Override
        public void close() {
            Misc.free(cursor);
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Function Scan").table("materialized_views");
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            cursor.circuitBreaker = executionContext.getCircuitBreaker();
            // The expire_enforcement column classifies a scalar policy through the compiler, which binds the
            // predicate against the view's columns; that needs an execution context.
            cursor.executionContext = executionContext;
            cursor.securityContext = executionContext.getSecurityContext();
            cursor.toTop();
            return cursor;
        }

        @Override
        public RecordMetadata getMetadata() {
            return METADATA;
        }

        @Override
        public BatchSource newBatchSource(IntList columnIndexes) {
            return new CursorBatchSource(this, columnIndexes);
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("materialized_views()");
        }

        private static class ViewsListCursor implements NoRandomAccessRecordCursor {
            private final CairoEngine engine;
            private final Path path;
            private final MatViewsRecord record = new MatViewsRecord();
            private final BlockFileReader viewStateFileReader;
            private final MatViewStateReader viewStateReader = new MatViewStateReader();
            private final ObjList<TableToken> viewTokens = new ObjList<>();
            // max(base_ts) memoized per base table keyed by (base token, base writer txn) so
            // interleaved views sharing a base table open the base reader at most once per
            // distinct base table per pass. Lazily allocated on first REFRESH LIMIT view.
            // baseMaxTsSlots maps baseTableToken -> even index into baseMaxTsEntries, where
            // [slot] = lastAppliedBaseTxn and [slot + 1] = baseMaxTs (Long.MIN_VALUE means
            // empty or unreadable base).
            private LongList baseMaxTsEntries;
            private ObjIntHashMap<TableToken> baseMaxTsSlots;
            // Period grid sampler reused across rows of views with the same PERIOD LENGTH; backfill_max_ts sets its
            // start from each view's definition. Its grid is in microseconds whatever the base table's driver.
            private int cachedPeriodLength;
            private char cachedPeriodLengthUnit;
            private TimestampSampler cachedPeriodSampler;
            // Sampler reused across rows when the sampling interval/unit, timezone, offset, AND
            // the base timestamp driver all match the previous view. Driver
            // must be in the key because TimestampSampler is driver-bound:
            // a MICROS sampler returned for view A would mis-round NANOS
            // timestamps from view B even when (interval, unit) match.
            private TimestampSampler cachedSampler;
            private TimestampDriver cachedSamplerDriver;
            private long cachedSamplerFixedOffset = Long.MIN_VALUE;
            private long cachedSamplerInterval = Long.MIN_VALUE;
            private TimeZoneRules cachedSamplerTzRules;
            private char cachedSamplerUnit;
            private SqlExecutionCircuitBreaker circuitBreaker;
            private SqlExecutionContext executionContext;
            private SecurityContext securityContext;
            private int viewIndex = 0;

            public ViewsListCursor(CairoEngine engine) {
                this.engine = engine;
                this.viewStateFileReader = new BlockFileReader(engine.getConfiguration());
                this.path = new Path();
            }

            @Override
            public void close() {
                Misc.free(path);
                Misc.free(viewStateFileReader);
                clearBaseMaxTsCache();
            }

            @Override
            public Record getRecord() {
                return record;
            }

            @Override
            public boolean hasNext() {
                final CairoConfiguration configuration = engine.getConfiguration();
                path.of(configuration.getDbRoot());
                final int pathLen = path.size();

                final int n = viewTokens.size();
                for (; viewIndex < n; viewIndex++) {
                    // reads a view state file per row, so observe the breaker each iteration
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    final TableToken viewToken = viewTokens.get(viewIndex);
                    if (securityContext.isTableVisible(viewToken) && engine.getTableTokenIfExists(viewToken.getTableName()) != null) {
                        final MatViewDefinition viewDefinition = engine.getDependentViewGraph().getViewDefinition(viewToken);
                        if (viewDefinition == null) {
                            continue; // mat view was dropped concurrently
                        }

                        viewStateReader.clear();
                        final boolean isMatViewStateExists = TableUtils.isMatViewStateFileExists(configuration, path, viewToken.getDirName());
                        if (isMatViewStateExists) {
                            try {
                                // a view's first state write creates the file before it commits a block: list the
                                // view with the cleared state then, as with no file
                                if (viewStateFileReader.ofCommitted(path.trimTo(pathLen).concat(viewToken.getDirName()).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$())) {
                                    viewStateReader.of(viewStateFileReader, viewToken);
                                }
                            } catch (CairoException e) {
                                LOG.info().$("could not read materialized view state file [view=").$(viewToken)
                                        .$(", msg=").$safe(e.getFlyweightMessage())
                                        .$(", errno=").$(e.getErrno())
                                        .I$();
                                continue;
                            }
                        }

                        final long lastPeriodHi = viewDefinition.getBaseTableTimestampDriver().toMicros(viewStateReader.getLastPeriodHi());
                        final long lastRefreshedBaseTxn = viewStateReader.getLastRefreshBaseTxn();
                        final long lastRefreshTimestampUs = viewStateReader.getLastRefreshTimestampUs();

                        final TableToken baseTableToken = engine.getTableTokenIfExists(viewDefinition.getBaseTableName());
                        // Read base table txn after mat view's last refreshed txn to avoid
                        // showing obsolete base table txn.
                        final long lastAppliedBaseTxn = baseTableToken != null
                                ? engine.getTableSequencerAPI().getTxnTracker(baseTableToken).getWriterTxn() : -1;

                        final int refreshLimitHoursOrMonths = viewDefinition.getRefreshLimitHoursOrMonths();
                        final int periodLength = viewDefinition.getPeriodLength();
                        final char periodLengthUnit = viewDefinition.getPeriodLengthUnit();
                        final int periodDelay = viewDefinition.getPeriodDelay();
                        final char periodDelayUnit = viewDefinition.getPeriodDelayUnit();
                        long timerStartUs = Numbers.LONG_NULL;
                        int timerInterval = 0;
                        char timerIntervalUnit = 0;
                        if (viewDefinition.getRefreshType() == MatViewDefinition.REFRESH_TYPE_TIMER || periodLength > 0) {
                            timerStartUs = viewDefinition.getTimerStartUs();
                            timerInterval = viewDefinition.getTimerInterval();
                            timerIntervalUnit = viewDefinition.getTimerUnit();
                        }

                        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
                        // start timestamp is not persisted
                        final long lastRefreshStartTimestamp = state != null ? state.getLastRefreshStartTimestampUs() : Numbers.LONG_NULL;
                        // EMA stats are transient (refresh job re-seeds them) and
                        // not persisted to disk; only available when the engine
                        // has the view state in memory.
                        final long avgCommitNanos = state != null ? state.getAvgCommitNanos() : 0L;
                        final long avgScanSampleNanos = state != null ? state.getAvgScanSampleNanos() : 0L;
                        final long avgScanRangeTsUnits = state != null ? state.getAvgScanRangeTsUnits() : 0L;
                        final long commitGapThresholdTsUnits = state != null ? state.getCommitGapThresholdTsUnits() : 0L;
                        // A pending retry deadline (in-memory only) means an incremental refresh was
                        // deferred after a transient "table busy" or out-of-memory error.
                        final boolean retrying = state != null && state.getRefreshRetryAfterMicros() != Numbers.LONG_NULL;
                        // Timers live only in MatViewTimerJob's in-memory heap, which is where this
                        // count comes from. Zero is expected for an immediate, non-period view, which
                        // base table commits drive on their own. Zero on any other refresh type means
                        // nothing schedules the view: the timer job never registered it, or lost it.
                        // No other column shows that -- view_status keeps reporting 'valid'.
                        final int timersRegistered = state != null ? state.getRegisteredTimerCount() : 0;
                        // Kept in memory only: unknown until the view's SQL compiles in this process.
                        final MatViewColumnMapping.Summary columnMappingSummary = state != null ? state.getColumnMappingSummary() : null;
                        // Kept in memory only: the error of the last user REFRESH ... RANGE that failed.
                        final String lastRefreshError = state != null ? state.getLastRefreshError() : null;

                        // The row-expiry policy lives in the view's table metadata (_meta), not the
                        // mat-view definition. The graph is populated synchronously at startup while the
                        // metadata cache is hydrated asynchronously, so hydrate this view before reading it.
                        CharSequence expirePredicate = null;
                        long expireCleanupMicros = 0;
                        engine.getMetadataCache().hydrateTableOnDemand(viewToken);
                        try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
                            final CairoTable viewTable = metadataRO.getTable(viewToken);
                            if (viewTable != null) {
                                expirePredicate = viewTable.getExpiryPredicate();
                                expireCleanupMicros = viewTable.getExpiryCleanupIntervalMicros();
                            }
                        }
                        final String expireEnforcement = expirePredicate != null
                                ? expireEnforcement(viewToken, expirePredicate)
                                : null;

                        // backfill_max_ts is a snapshot of the frozen-zone cutoff in
                        // the base table's timestamp units; convert to micros for the
                        // column. LONG_NULL stays LONG_NULL. The helper takes the loaded
                        // mat-view state (may be null when the engine has not hydrated
                        // it) so its bound clamps to the last refresh tick's anchor.
                        // Only needed when a frozen-zone cutoff could exist; skip sampler
                        // allocation, reader open, and cache allocation entirely when there
                        // is no REFRESH LIMIT or the escape hatch is on.
                        boolean isFrozenZonePossible = refreshLimitHoursOrMonths != 0
                                && !configuration.isMatViewRefreshLimitWallClockEnabled();
                        if (isFrozenZonePossible) {
                            // Reuse the sampler across rows whose sampling matches.
                            // Driver identity is part of the key because samplers are
                            // driver-bound -- see field comment for the MICROS/NANOS
                            // mis-rounding hazard.
                            // Time zone + fixed offset are part of the key: createBucketSampler bakes the
                            // tz-aware grid in, so two views with the same (driver, interval, unit) but
                            // different alignment must not share a sampler.
                            if (cachedSampler == null
                                    || cachedSamplerDriver != viewDefinition.getBaseTableTimestampDriver()
                                    || cachedSamplerInterval != viewDefinition.getSamplingInterval()
                                    || cachedSamplerUnit != viewDefinition.getSamplingIntervalUnit()
                                    || cachedSamplerTzRules != viewDefinition.getTzRules()
                                    || cachedSamplerFixedOffset != viewDefinition.getFixedOffset()) {
                                cachedSampler = MatViewBackfillValidator.createBucketSampler(viewDefinition);
                                final Runnable listener = onBucketSamplerCreatedForTesting;
                                if (listener != null) {
                                    listener.run();
                                }
                                cachedSamplerDriver = viewDefinition.getBaseTableTimestampDriver();
                                cachedSamplerInterval = viewDefinition.getSamplingInterval();
                                cachedSamplerUnit = viewDefinition.getSamplingIntervalUnit();
                                cachedSamplerTzRules = viewDefinition.getTzRules();
                                cachedSamplerFixedOffset = viewDefinition.getFixedOffset();
                            }
                            isFrozenZonePossible = cachedSampler != null;
                        }
                        // Resolve max(base_ts) once per (base token, txn) and reuse it for
                        // every view on that base table, so the cursor opens at most one base
                        // reader per distinct base table per pass rather than one per row.
                        long baseMaxTs = Long.MIN_VALUE;
                        if (isFrozenZonePossible && baseTableToken != null) {
                            if (baseMaxTsSlots == null) {
                                baseMaxTsSlots = new ObjIntHashMap<>(16, 0.5, -1);
                                baseMaxTsEntries = new LongList(32);
                            }
                            final int keyIdx = baseMaxTsSlots.keyIndex(baseTableToken);
                            final int slot = keyIdx < 0 ? baseMaxTsSlots.valueAt(keyIdx) : -1;
                            if (slot >= 0 && baseMaxTsEntries.getQuick(slot) == lastAppliedBaseTxn) {
                                baseMaxTs = baseMaxTsEntries.getQuick(slot + 1);
                            } else {
                                try (TableReader baseReader = engine.getReader(baseTableToken)) {
                                    baseMaxTs = baseReader.getMaxTimestamp();
                                } catch (CairoException | TableReferenceOutOfDateException e) {
                                    baseMaxTs = Long.MIN_VALUE;
                                    // Mirror the validator's advisory so operators polling backfill_max_ts
                                    // can spot a persistent base-reader fallback (the column then reflects the
                                    // wall-clock anchor rather than min(max(base_ts), now)).
                                    LOG.advisory().$("mat view backfill_max_ts falling back to wall clock; base reader unavailable [view=").$(viewToken)
                                            .$(", base=").$(baseTableToken)
                                            .$(", reason=").$safe(e.getMessage())
                                            .I$();
                                }
                                if (slot >= 0) {
                                    baseMaxTsEntries.setQuick(slot, lastAppliedBaseTxn);
                                    baseMaxTsEntries.setQuick(slot + 1, baseMaxTs);
                                } else {
                                    final int newSlot = baseMaxTsEntries.size();
                                    baseMaxTsEntries.add(lastAppliedBaseTxn, baseMaxTs);
                                    baseMaxTsSlots.putAt(keyIdx, baseTableToken, newSlot);
                                }
                            }
                        }
                        TimestampSampler periodSampler = null;
                        if (isFrozenZonePossible && periodLength > 0) {
                            if (cachedPeriodSampler == null || cachedPeriodLength != periodLength || cachedPeriodLengthUnit != periodLengthUnit) {
                                cachedPeriodSampler = MatViewBackfillValidator.createPeriodSampler(viewDefinition);
                                final Runnable listener = onPeriodSamplerCreatedForTesting;
                                if (listener != null) {
                                    listener.run();
                                }
                                cachedPeriodLength = periodLength;
                                cachedPeriodLengthUnit = periodLengthUnit;
                            }
                            periodSampler = cachedPeriodSampler;
                        }
                        final long backfillBucketFloor = !isFrozenZonePossible
                                ? Numbers.LONG_NULL
                                : MatViewBackfillValidator.computeFrozenBoundaryBucketFloor(engine, viewDefinition, state, cachedSampler, periodSampler, baseMaxTs);
                        final long backfillMaxTs = backfillBucketFloor == Numbers.LONG_NULL
                                ? Numbers.LONG_NULL
                                : viewDefinition.getBaseTableTimestampDriver().toMicros(backfillBucketFloor);

                        record.of(
                                viewDefinition,
                                lastRefreshStartTimestamp,
                                lastRefreshTimestampUs,
                                lastPeriodHi,
                                lastRefreshedBaseTxn,
                                lastAppliedBaseTxn,
                                viewStateReader.getInvalidationReason(),
                                viewStateReader.isInvalid(),
                                refreshLimitHoursOrMonths,
                                timerStartUs,
                                timerInterval,
                                timerIntervalUnit,
                                periodLength,
                                periodLengthUnit,
                                periodDelay,
                                periodDelayUnit,
                                avgCommitNanos,
                                avgScanSampleNanos,
                                avgScanRangeTsUnits,
                                commitGapThresholdTsUnits,
                                retrying,
                                timersRegistered,
                                expirePredicate,
                                expireCleanupMicros,
                                expireEnforcement,
                                backfillMaxTs,
                                lastRefreshError,
                                columnMappingSummary
                        );
                        viewIndex++;
                        return true;
                    }
                }
                return false;
            }

            @Override
            public long preComputedStateSize() {
                return 0;
            }

            @Override
            public long size() {
                return -1;
            }

            @Override
            public void toTop() {
                viewTokens.clear();
                engine.getDependentViewGraph().getViews(viewTokens);
                viewIndex = 0;
                // Defensively drop the per-(base token, base txn) max(base_ts) memo on restart.
                // The cache key already captures freshness (the base writer txn is re-read live
                // each pass), so this is not required for correctness today, but resetting here
                // removes the dependency on that reasoning if the key ever changes.
                clearBaseMaxTsCache();
            }

            private void clearBaseMaxTsCache() {
                if (baseMaxTsSlots != null) {
                    baseMaxTsSlots.clear();
                    baseMaxTsEntries.clear();
                }
            }

            /**
             * Whether the cleanup job frees disk space for this view's policy, in the same terms the job
             * itself uses: {@link RowExpiryUtil#isReclaimingPolicy}. A structural policy answers from its
             * encoding alone; a scalar one needs the predicate bound against the view's columns, so it
             * borrows a compiler and the view's metadata. A view that went away under the snapshot reports
             * FILTER_ONLY, the same verdict the cleanup job gives a policy it cannot classify. This method
             * lets any other borrow failure travel on, so the column reports only a verdict it reached.
             * <p>
             * This method recomputes the verdict for every row on every call and caches nothing. For a scalar
             * policy that costs less than the rest of the row does, and only catalogue queries, such as the
             * web console's schema refresh after DDL/DML, reach this path; no query, ingestion or refresh
             * does. That cost does not justify a cache, which every policy and column change would have to
             * invalidate.
             */
            private String expireEnforcement(TableToken viewToken, CharSequence predicate) {
                if (RowExpiryUtil.isStructuralPolicy(predicate)) {
                    return RowExpiryUtil.ENFORCEMENT_FILTER_ONLY;
                }
                try (
                        TableMetadata viewMetadata = engine.getTableMetadata(viewToken);
                        SqlCompiler compiler = engine.getSqlCompiler()
                ) {
                    return compiler.isExpiryCleanupReclaiming(executionContext, viewMetadata, predicate)
                            ? RowExpiryUtil.ENFORCEMENT_FILTER_AND_RECLAIM
                            : RowExpiryUtil.ENFORCEMENT_FILTER_ONLY;
                } catch (CairoException e) {
                    // A borrow that fails because the metadata entry is locked or the compiler pool is
                    // exhausted says nothing about the policy, so it travels on as the error it is. The view
                    // itself can be dropped, renamed or recreated between the token snapshot and this
                    // lookup; it holds no policy any more, so report what cleanup does with a policy it
                    // cannot classify and let the catalogue query finish.
                    if (!e.isTableDoesNotExist() && !e.isTableDropped()) {
                        throw e;
                    }
                    return RowExpiryUtil.ENFORCEMENT_FILTER_ONLY;
                } catch (TableReferenceOutOfDateException e) {
                    // Stale token: the view was recreated under the same name since the snapshot.
                    return RowExpiryUtil.ENFORCEMENT_FILTER_ONLY;
                }
            }

            private static class MatViewsRecord implements Record {
                private final StringSink expireCleanupEverySink = new StringSink();
                private final StringSink expirePredicateSink = new StringSink();
                private String expireEnforcement;
                private final StringSink invalidationReason = new StringSink();
                private long avgCommitNanos;
                private long avgScanRangeTsUnits;
                private long avgScanSampleNanos;
                private long backfillMaxTs;
                private MatViewColumnMapping.Summary columnMappingSummary;
                private long commitGapThresholdTsUnits;
                private boolean hasExpireCleanupEvery;
                private boolean hasExpirePredicate;
                private boolean invalid;
                private long lastAppliedBaseTxn;
                private long lastPeriodHi;
                private String lastRefreshError;
                private long lastRefreshFinishTimestamp;
                private long lastRefreshStartTimestamp;
                private long lastRefreshTxn;
                private int periodDelay;
                private char periodDelayUnit;
                private int periodLength;
                private char periodLengthUnit;
                private int refreshLimitHoursOrMonths;
                private boolean retrying;
                private int timerInterval;
                private char timerIntervalUnit;
                private long timerStart;
                private int timersRegistered;
                private MatViewDefinition viewDefinition;

                @Override
                public int getInt(int col) {
                    return switch (col) {
                        case COLUMN_REFRESH_LIMIT -> TablesFunctionFactory.getTtlValue(refreshLimitHoursOrMonths);
                        case COLUMN_TIMER_INTERVAL -> timerInterval;
                        case COLUMN_PERIOD_LENGTH -> periodLength;
                        case COLUMN_PERIOD_DELAY -> periodDelay;
                        case COLUMN_TIMERS_REGISTERED -> timersRegistered;
                        default -> 0;
                    };
                }

                @Override
                public long getLong(int col) {
                    return switch (col) {
                        case COLUMN_REFRESH_AVG_COMMIT_NANOS -> avgCommitNanos;
                        case COLUMN_REFRESH_AVG_SCAN_SAMPLE_NANOS -> avgScanSampleNanos;
                        case COLUMN_REFRESH_AVG_SCAN_RANGE_TS_UNITS -> avgScanRangeTsUnits;
                        case COLUMN_REFRESH_GAP_THRESHOLD_TS_UNITS -> commitGapThresholdTsUnits;
                        case COLUMN_LAST_REFRESH_START_TIMESTAMP -> lastRefreshStartTimestamp;
                        case COLUMN_LAST_REFRESH_FINISH_TIMESTAMP -> lastRefreshFinishTimestamp;
                        case COLUMN_REFRESH_PERIOD_HI -> lastPeriodHi;
                        case COLUMN_REFRESH_BASE_TABLE_TXN -> lastRefreshTxn;
                        case COLUMN_APPLIED_BASE_TABLE_TXN -> lastAppliedBaseTxn;
                        case COLUMN_TIMER_START -> timerStart;
                        case COLUMN_BACKFILL_MAX_TS -> backfillMaxTs;
                        default -> 0;
                    };
                }

                @Override
                public CharSequence getStrA(int col) {
                    return switch (col) {
                        case COLUMN_VIEW_NAME -> viewDefinition.getMatViewToken().getTableName();
                        case COLUMN_REFRESH_TYPE -> switch (viewDefinition.getRefreshType()) {
                            case MatViewDefinition.REFRESH_TYPE_IMMEDIATE -> "immediate";
                            case MatViewDefinition.REFRESH_TYPE_TIMER -> "timer";
                            case MatViewDefinition.REFRESH_TYPE_MANUAL -> "manual";
                            default -> "unknown";
                        };
                        case COLUMN_BASE_TABLE_NAME -> viewDefinition.getBaseTableName();
                        case COLUMN_VIEW_SQL -> viewDefinition.getMatViewSql();
                        case COLUMN_TABLE_DIR_NAME -> viewDefinition.getMatViewToken().getDirName();
                        case COLUMN_VIEW_STATUS -> getViewStatus();
                        case COLUMN_INVALIDATION_REASON -> !invalidationReason.isEmpty() ? invalidationReason : null;
                        case COLUMN_REFRESH_LIMIT_UNIT -> {
                            if (refreshLimitHoursOrMonths == 0) {
                                yield null;
                            }
                            yield TablesFunctionFactory.getTtlUnit(refreshLimitHoursOrMonths);
                        }
                        case COLUMN_TIMER_INTERVAL_UNIT -> getIntervalUnit(timerIntervalUnit);
                        case COLUMN_TIMER_TIME_ZONE -> viewDefinition.getTimerTimeZone();
                        case COLUMN_PERIOD_LENGTH_UNIT -> getIntervalUnit(periodLengthUnit);
                        case COLUMN_PERIOD_DELAY_UNIT -> getIntervalUnit(periodDelayUnit);
                        case COLUMN_EXPIRE_CLAUSE -> hasExpirePredicate ? expirePredicateSink : null;
                        case COLUMN_EXPIRE_CLEANUP_EVERY -> hasExpireCleanupEvery ? expireCleanupEverySink : null;
                        case COLUMN_EXPIRE_ENFORCEMENT -> expireEnforcement;
                        case COLUMN_LAST_REFRESH_ERROR -> lastRefreshError;
                        case COLUMN_UNMAPPED_VIEW_COLUMNS ->
                                columnMappingSummary != null ? columnMappingSummary.getUnmappedViewColumns() : null;
                        case COLUMN_IGNORED_QUERY_COLUMNS ->
                                columnMappingSummary != null ? columnMappingSummary.getIgnoredQueryColumns() : null;
                        default -> null;
                    };
                }

                @Override
                public CharSequence getStrB(int col) {
                    return getStrA(col);
                }

                @Override
                public int getStrLen(int col) {
                    return TableUtils.lengthOf(getStrA(col));
                }

                public void of(
                        MatViewDefinition viewDefinition,
                        long lastRefreshStartTimestamp,
                        long lastRefreshFinishTimestamp,
                        long lastPeriodHi,
                        long lastRefreshTxn,
                        long lastAppliedBaseTxn,
                        CharSequence invalidationReason,
                        boolean invalid,
                        int refreshLimitHoursOrMonths,
                        long timerStart,
                        int timerInterval,
                        char timerIntervalUnit,
                        int periodLength,
                        char periodLengthUnit,
                        int periodDelay,
                        char periodDelayUnit,
                        long avgCommitNanos,
                        long avgScanSampleNanos,
                        long avgScanRangeTsUnits,
                        long commitGapThresholdTsUnits,
                        boolean retrying,
                        int timersRegistered,
                        CharSequence expirePredicate,
                        long expireCleanupMicros,
                        String expireEnforcement,
                        long backfillMaxTs,
                        String lastRefreshError,
                        MatViewColumnMapping.Summary columnMappingSummary
                ) {
                    this.viewDefinition = viewDefinition;
                    this.lastRefreshStartTimestamp = lastRefreshStartTimestamp;
                    this.lastRefreshFinishTimestamp = lastRefreshFinishTimestamp;
                    this.lastPeriodHi = lastPeriodHi;
                    this.lastRefreshTxn = lastRefreshTxn;
                    this.lastAppliedBaseTxn = lastAppliedBaseTxn;
                    this.invalidationReason.clear();
                    this.invalidationReason.put(invalidationReason);
                    this.invalid = invalid;
                    this.refreshLimitHoursOrMonths = refreshLimitHoursOrMonths;
                    this.timerStart = timerStart;
                    this.timerInterval = timerInterval;
                    this.timerIntervalUnit = timerIntervalUnit;
                    this.periodLength = periodLength;
                    this.periodLengthUnit = periodLengthUnit;
                    this.periodDelay = periodDelay;
                    this.periodDelayUnit = periodDelayUnit;
                    this.avgCommitNanos = avgCommitNanos;
                    this.avgScanSampleNanos = avgScanSampleNanos;
                    this.avgScanRangeTsUnits = avgScanRangeTsUnits;
                    this.commitGapThresholdTsUnits = commitGapThresholdTsUnits;
                    this.backfillMaxTs = backfillMaxTs;
                    this.lastRefreshError = lastRefreshError;
                    this.columnMappingSummary = columnMappingSummary;
                    this.retrying = retrying;
                    this.timersRegistered = timersRegistered;
                    expirePredicateSink.clear();
                    hasExpirePredicate = expirePredicate != null;
                    if (hasExpirePredicate) {
                        RowExpiryUtil.appendDisplayPredicate(expirePredicateSink, expirePredicate);
                    }
                    this.expireEnforcement = expireEnforcement;
                    expireCleanupEverySink.clear();
                    hasExpireCleanupEvery = expireCleanupMicros > 0;
                    if (hasExpireCleanupEvery) {
                        RowExpiryUtil.appendCleanupEvery(expireCleanupEverySink, expireCleanupMicros);
                    }
                }

                private CharSequence getViewStatus() {
                    if (invalid) {
                        return "invalid";
                    }
                    if (retrying) {
                        return "retrying";
                    }
                    return (lastRefreshStartTimestamp != Numbers.LONG_NULL && lastRefreshStartTimestamp > lastRefreshFinishTimestamp)
                            ? "refreshing"
                            : "valid";
                }
            }
        }

        static {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("view_name", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("refresh_type", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("base_table_name", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("last_refresh_start_timestamp", ColumnType.TIMESTAMP_MICRO));
            metadata.add(new TableColumnMetadata("last_refresh_finish_timestamp", ColumnType.TIMESTAMP_MICRO));
            metadata.add(new TableColumnMetadata("view_sql", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("view_table_dir_name", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("invalidation_reason", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("view_status", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("refresh_period_hi", ColumnType.TIMESTAMP_MICRO));
            metadata.add(new TableColumnMetadata("refresh_base_table_txn", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("base_table_txn", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("refresh_limit", ColumnType.INT));
            metadata.add(new TableColumnMetadata("refresh_limit_unit", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("timer_time_zone", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("timer_start", ColumnType.TIMESTAMP_MICRO));
            metadata.add(new TableColumnMetadata("timer_interval", ColumnType.INT));
            metadata.add(new TableColumnMetadata("timer_interval_unit", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("period_length", ColumnType.INT));
            metadata.add(new TableColumnMetadata("period_length_unit", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("period_delay", ColumnType.INT));
            metadata.add(new TableColumnMetadata("period_delay_unit", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("refresh_avg_commit_nanos", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("refresh_avg_scan_sample_nanos", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("refresh_avg_scan_range_ts_units", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("refresh_gap_threshold_ts_units", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("timers_registered", ColumnType.INT));
            metadata.add(new TableColumnMetadata("expire_clause", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("expire_cleanup_every", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("expire_enforcement", ColumnType.STRING));
            // Snapshot of the current frozen-zone cutoff: rows with ts strictly
            // less than this value can be backfilled into the view; equal-or-greater
            // rows fall in or past the managed zone and are rejected at commit.
            // NULL when REFRESH LIMIT is not set (no frozen zone exists).
            metadata.add(new TableColumnMetadata("backfill_max_ts", ColumnType.TIMESTAMP_MICRO));
            // The error of the last user REFRESH ... RANGE that failed, which leaves the view valid; NULL once the next
            // user RANGE succeeds, and before any failed in this process, see MatViewState.
            metadata.add(new TableColumnMetadata("last_refresh_error", ColumnType.STRING));
            // What the column mapping that the last compile of the view's SQL built leaves out: the view columns the
            // SQL does not produce, which receive NULL, and the SQL's columns the view lacks, which refresh ignores.
            // Comma-separated, empty for none, NULL until the SQL compiles in this process, see MatViewState.
            metadata.add(new TableColumnMetadata("unmapped_view_columns", ColumnType.STRING));
            metadata.add(new TableColumnMetadata("ignored_query_columns", ColumnType.STRING));
            METADATA = metadata;
        }
    }
}
