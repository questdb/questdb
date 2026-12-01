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

package io.questdb.cairo.mv;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.WalPreCommitValidator;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Enforces the bucket-whole rule on direct user writes into a materialized view.
 * <p>
 * A backfill txn is accepted only if the bucket containing its max-row timestamp
 * ends at-or-before the effective frozen-zone boundary's bucket floor. The
 * effective floor is the minimum of: (1) what this commit's own snapshot of
 * {@code min(max(base_ts), wallClock) - LIMIT}, snapped through the sampler,
 * produces, and (2) the snapped REPLACE_RANGE.lo the most recent refresh tick
 * published via {@link MatViewState#setLastRefreshFrozenBoundaryFloor(long, int)}.
 * Taking the minimum keeps the accepted ceiling strictly below the lo of any
 * in-flight refresh's REPLACE_RANGE coverage even when ALTER SET REFRESH LIMIT
 * changes LIMIT between refresh publish and the user commit, because the
 * published value is the floor refresh actually wipes -- not the anchor it
 * derived it from.
 * <p>
 * Refresh-job writes carry {@link WalTxnType#MAT_VIEW_DATA} or
 * {@link WalTxnType#DATA} with {@link WalUtils#WAL_DEDUP_MODE_REPLACE_RANGE} and
 * are passed through untouched; only generic {@link WalTxnType#DATA} with the
 * default dedup mode -- user INSERT, ILP, QWP and HTTP /imp -- is checked.
 * <p>
 * Without {@code REFRESH LIMIT}, or with the wall-clock escape hatch on, no
 * frozen zone exists and the view accepts no user write: the validator refuses
 * every user DATA txn that has rows, with the entry-point gate's message. The
 * gate ({@code engine.isBackfillableMatView}) runs once, when a write handle is
 * created. A compiled INSERT, an open transaction, an ILP/QWP
 * {@code TableUpdateDetails} or a running import outlives
 * {@code ALTER ... SET REFRESH LIMIT 0}, and only this check sees the view
 * definition its commit lands under.
 * <p>
 * A backfill that the frozen zone accepts is refused when its rows can fall into
 * a read-only partition of the view, which the WAL apply would skip, see
 * {@code checkReadOnlyPartitions()}.
 * <p>
 * All refusals repeat when the client sends the same rows again, so they carry
 * the {@link CairoException#schemaMismatch()} marker, which tells the ingestion
 * protocols to answer them as client errors that the client must not retry.
 */
public final class MatViewBackfillValidator implements WalPreCommitValidator {
    private static final Log LOG = LogFactory.getLog(MatViewBackfillValidator.class);
    private final CairoEngine engine;
    private final TableToken matViewToken;
    // Per-writer cache: token, txn, max-base-ts, and a validity flag. The flag
    // lets the cache hold a legitimate Long.MIN_VALUE max-ts (empty base
    // table) without colliding with the "no cache yet" sentinel.
    private TableToken cachedBaseToken;
    private long cachedBaseTxn = -1;
    private long cachedMaxBaseTs = Long.MIN_VALUE;
    // Sampler is lazily allocated on first validated commit and reused across
    // subsequent commits on this writer. Sample interval and unit are fixed at
    // mat-view creation (changing either requires DROP + recreate), so the
    // cached sampler stays valid for the writer's lifetime.
    private TimestampSampler cachedSampler;
    private boolean isBaseCacheValid;

    public MatViewBackfillValidator(CairoEngine engine, TableToken matViewToken) {
        assert matViewToken.isMatView();
        this.engine = engine;
        this.matViewToken = matViewToken;
    }

    /**
     * Compute the current frozen-zone cutoff for {@code def} as the boundary's
     * bucket floor (in the base table's timestamp driver units). Returns
     * {@link Numbers#LONG_NULL} when no cutoff is meaningful: the view has no
     * {@code REFRESH LIMIT} set (no frozen zone exists), the wall-clock
     * escape-hatch config is on (the whole frozen-zone feature is off so the
     * entry-point gate would reject backfill anyway), or the sampler cannot be
     * reconstructed.
     * <p>
     * When a cutoff is returned, it matches the validator's commit-time check:
     * {@code min(own anchor, published anchor) - LIMIT}, snapped to the
     * sampler's bucket floor. {@code state} carries the published anchor when
     * the engine has the view in memory; when {@code state} is null (transient
     * race with create/drop) the helper falls back to its own snapshot.
     * <p>
     * Allocates a sampler per call and opens the base reader once per call.
     * Callers iterating many views (e.g. the {@code materialized_views()}
     * cursor) should build the sampler with {@link #createBucketSampler(MatViewDefinition)}
     * once per distinct (driver, interval, unit, time-zone, offset) and pass the
     * reused sampler in via the four-arg overload.
     */
    public static long computeFrozenBoundaryBucketFloor(
            CairoEngine engine,
            MatViewDefinition def,
            @Nullable MatViewState state
    ) {
        final TimestampSampler sampler = createBucketSampler(def);
        if (sampler == null) {
            return Numbers.LONG_NULL;
        }
        return computeFrozenBoundaryBucketFloor(engine, def, state, sampler);
    }

    /**
     * Overload that reuses a caller-managed sampler. The sampler must be built via
     * {@link #createBucketSampler(MatViewDefinition)} (one per unique (driver, interval, unit,
     * time-zone, offset) tuple) so its grid matches the refresh; the caller may pass the same
     * sampler across many calls.
     */
    public static long computeFrozenBoundaryBucketFloor(
            CairoEngine engine,
            MatViewDefinition def,
            @Nullable MatViewState state,
            TimestampSampler sampler
    ) {
        if (def.getRefreshLimitHoursOrMonths() == 0) {
            return Numbers.LONG_NULL;
        }
        if (engine.getConfiguration().isMatViewRefreshLimitWallClockEnabled()) {
            // Escape-hatch on: entire frozen-zone feature is meant to be off.
            // Surface no cutoff so the gate and the metadata stay consistent.
            return Numbers.LONG_NULL;
        }
        final long ownMaxBaseTs = readBaseMaxTimestamp(engine, def);
        return computeFrozenBoundaryBucketFloor(engine, def, state, sampler, ownMaxBaseTs);
    }

    /**
     * Overload that reuses both a caller-managed sampler AND a caller-supplied
     * {@code max(base_ts)} snapshot, so the caller can open the base reader once and
     * memoize the result across many views sharing the same base table (the
     * {@code materialized_views()} cursor). {@code ownMaxBaseTs} must be
     * {@link Long#MIN_VALUE} when the base table is empty or unreadable, matching
     * {@link #readBaseMaxTimestamp}.
     */
    public static long computeFrozenBoundaryBucketFloor(
            CairoEngine engine,
            MatViewDefinition def,
            @Nullable MatViewState state,
            TimestampSampler sampler,
            long ownMaxBaseTs
    ) {
        if (def.getRefreshLimitHoursOrMonths() == 0) {
            return Numbers.LONG_NULL;
        }
        if (engine.getConfiguration().isMatViewRefreshLimitWallClockEnabled()) {
            // Escape-hatch on: entire frozen-zone feature is meant to be off.
            // Surface no cutoff so the gate and the metadata stay consistent.
            return Numbers.LONG_NULL;
        }
        // sampler is pre-configured by createBucketSampler (offset/zone baked in); no setOffset here.
        return computeBoundaryBucketFloor(engine, def, sampler, state, ownMaxBaseTs);
    }

    /**
     * Build a {@link TimestampSampler} matching {@code def}'s sampling
     * interval and unit. Returns {@code null} if the stored sampler params
     * cannot be reconstructed (corruption).
     */
    public static @Nullable TimestampSampler createSampler(MatViewDefinition def) {
        try {
            return TimestampSamplerFactory.getInstance(
                    def.getBaseTableTimestampDriver(),
                    def.getSamplingInterval(),
                    def.getSamplingIntervalUnit(),
                    0
            );
        } catch (SqlException e) {
            // Stored sampler params are validated at create-time, so a failure
            // here is corruption.
            return null;
        }
    }

    /**
     * Build a sampler whose {@code round}/{@code nextTimestamp} reproduce the SAME bucket grid
     * the refresh REPLACE_RANGE uses for this view (see {@link MatViewRefreshJob}'s
     * {@code intervalIterator}), so the validator, the published frozen-boundary floor, the
     * {@code materialized_views()} catalogue, and the backfill-frontier reconstruction all agree
     * with refresh -- including for {@code ALIGN TO CALENDAR TIME ZONE} views. A tz-blind sampler
     * (fixed offset only) would bucket on a different grid than the tz-aware refresh and let the
     * validator accept a row the refresh then overwrites. Mirrors {@code timestamp_floor_utc} so
     * buckets stay stable across DST. Returns {@code null} when the stored sampler params are
     * unreadable (corruption).
     */
    public static @Nullable TimestampSampler createBucketSampler(MatViewDefinition def) {
        final TimestampSampler base = createSampler(def);
        if (base == null) {
            return null;
        }
        final long fixedOffset = def.getFixedOffset();
        final TimeZoneRules tzRules = def.getTzRules();
        if (tzRules == null) {
            base.setOffset(fixedOffset);
            return base;
        }
        // Fixed-offset zone (no DST): the whole grid is shifted by the constant zone offset.
        if (tzRules.hasFixedOffset()) {
            base.setOffset(fixedOffset - tzRules.getOffset(0));
            return base;
        }
        // Sub-day strides: timestamp_floor_utc uses the standard (non-DST) offset and bakes the
        // user offset into the anchor, leaving bucket widths uniform in UTC (matches the refresh's
        // FixedOffsetIterator branch).
        final char unit = def.getSamplingIntervalUnit();
        if (CommonUtils.isSubDayUnit(unit)) {
            base.setOffset(fixedOffset - CommonUtils.getFloorUtcTzOffset(tzRules, 0, unit));
            return base;
        }
        // Super-day strides under a DST zone: bucket widths vary in UTC AND the refresh's
        // TimeZoneIntervalIterator collapses DST shift intervals (the ambiguous fall-back hour / the
        // spring-forward gap) into a single bucket via adjustLoBoundary -- pulling REPLACE_RANGE.lo a
        // full bucket below a plain local floor. A plain-floor sampler (TimezoneFloorTimestampSampler)
        // does NOT collapse, so its floor can sit a bucket above the refresh lo and the validator
        // would accept a row the refresh then wipes (e.g. Africa/Cairo, which falls back at local
        // midnight -- the day-bucket boundary itself). Bucket through the iterator so the grid is
        // identical to refresh, collapse included.
        return new RefreshGridSampler(def.getBaseTableTimestampDriver(), base, tzRules, fixedOffset);
    }

    /**
     * A {@link TimestampSampler} whose {@code round}/{@code nextTimestamp} delegate to the refresh's
     * own {@link TimeZoneIntervalIterator}, so the validator, published floor, catalogue, and
     * frontier reconstruction bucket EXACTLY on the grid the refresh REPLACE_RANGE uses for a
     * super-day stride under a DST zone -- including the iterator's DST shift-interval collapse, which
     * a plain local-floor sampler omits. Only {@code round} and the 1-step {@code nextTimestamp} are
     * exercised by the frozen-zone callers; the rest delegate to the wrapped local sampler or are
     * unused. The iterator sets the sampler offset on every {@code of()}, so no pre-configuration is
     * needed.
     * <p>
     * Consistency contract: {@code round}/{@code nextTimestamp} are exact at bucket-boundary inputs
     * (the boundary anchor and a bucket floor), which is all the frozen-zone callers use. They are
     * NOT a faithful general per-row bucketizer: for a mid-bucket row in the bucket immediately after
     * a DST fall-back collapse, {@code round} can snap to the collapsed bucket's floor (a bucket low).
     * That is safe for the validator because the boundary floor snaps the SAME way, so the accept
     * comparison ({@code rowBucketEnd <= boundaryFloor}) stays consistent and never accepts a row the
     * refresh REPLACE_RANGE then wipes. Do not reuse {@code round} as a "which bucket is this row in"
     * helper outside the boundary-comparison context.
     */
    private static final class RefreshGridSampler implements TimestampSampler {
        private final TimestampSampler base;
        private final TimestampDriver driver;
        private final long fixedOffset;
        private final TimeZoneIntervalIterator iterator = new TimeZoneIntervalIterator();
        private final TimeZoneRules tzRules;

        private RefreshGridSampler(TimestampDriver driver, TimestampSampler base, TimeZoneRules tzRules, long fixedOffset) {
            this.driver = driver;
            this.base = base;
            this.tzRules = tzRules;
            this.fixedOffset = fixedOffset;
        }

        @Override
        public long getApproxBucketSize() {
            return base.getApproxBucketSize();
        }

        @Override
        public long getBucketSize() {
            return base.getBucketSize();
        }

        @Override
        public int getTimestampType() {
            return base.getTimestampType();
        }

        @Override
        public long nextTimestamp(long timestamp, long numSteps) {
            if (numSteps != 1) {
                throw new UnsupportedOperationException();
            }
            return bucket(timestamp).getMaxTimestamp();
        }

        @Override
        public long nextTimestamp(long timestamp) {
            return bucket(timestamp).getMaxTimestamp();
        }

        @Override
        public long previousTimestamp(long timestamp) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long round(long timestamp) {
            return bucket(timestamp).getMinTimestamp();
        }

        @Override
        public void setOffset(long offset) {
            base.setOffset(offset);
        }

        @Override
        public void setStart(long timestamp) {
            base.setStart(timestamp);
        }

        @Override
        public void toSink(@NotNull CharSink<?> sink) {
            sink.putAscii("RefreshGrid(");
            base.toSink(sink);
            sink.putAscii(')');
        }

        // Snap a one-bucket window around timestamp. getMin/getMaxTimestamp are computed in the
        // iterator's ofCommon (with adjustLoBoundary/adjustHiBoundary) independent of the step.
        private TimeZoneIntervalIterator bucket(long timestamp) {
            return iterator.of(driver, base, tzRules, fixedOffset, null, timestamp, timestamp, 1);
        }
    }

    /**
     * Compute {@code anchor - LIMIT} with saturating arithmetic. A {@code REFRESH LIMIT}
     * only ever moves the boundary back from the anchor; a result at-or-after the anchor
     * means the duration arithmetic overflowed (an absurd multi-century limit on the
     * nanosecond driver), so saturate to {@link Long#MIN_VALUE} -- the whole view is
     * treated as frozen, the conservative direction -- instead of using a wrapped
     * boundary. This replaces the previous {@code assert}: an AssertionError thrown from
     * the validator would have been a non-CairoException and permanently distressed the
     * WAL writer on a user commit (see {@link io.questdb.cairo.wal.WalPreCommitValidator}),
     * and in a release build (assertions off) the wrapped boundary slipped through
     * silently.
     */
    public static long boundaryFromAnchor(TimestampDriver driver, long anchor, int limitHoursOrMonths) {
        final long boundary = limitHoursOrMonths > 0
                ? anchor - driver.fromHours(limitHoursOrMonths)
                : driver.addMonths(anchor, limitHoursOrMonths);
        return boundary > anchor ? Long.MIN_VALUE : boundary;
    }

    @Override
    public void validate(byte txnType, byte dedupMode, long txnMinTs, long txnMaxTs) {
        // Refresh-job writes carry MAT_VIEW_DATA OR DATA+REPLACE_RANGE and are
        // exempt from the bucket-whole rule by definition (the refresh job owns
        // the managed zone). Only the user-INSERT flavour -- DATA + default dedup
        // -- gets validated here.
        if (txnType != WalTxnType.DATA || dedupMode != WalUtils.WAL_DEDUP_MODE_DEFAULT) {
            return;
        }
        // Empty txn -- nothing to validate.
        if (txnMaxTs < 0) {
            return;
        }

        final MatViewState state = engine.getMatViewStateStore().getViewState(matViewToken);
        if (state == null) {
            // View is being dropped or never finished initialising. The
            // entry-point gate is the authoritative contract; let the txn
            // through and rely on the gate to have caught real backfills.
            return;
        }
        final MatViewDefinition def = state.getViewDefinition();
        if (def == null) {
            return;
        }
        // Without REFRESH LIMIT, or with the wall-clock escape hatch on, the view has no frozen
        // zone and accepts no backfill. A write handle passed the entry-point gate when it was
        // created and can outlive ALTER ... SET REFRESH LIMIT 0, so this check, which reads the
        // definition the commit lands under, refuses its rows with the gate's message.
        if (def.getRefreshLimitHoursOrMonths() == 0 || engine.getConfiguration().isMatViewRefreshLimitWallClockEnabled()) {
            throw CairoException.schemaMismatch()
                    .put("cannot modify ").put(matViewToken.getType().keyword())
                    .put(" [view=").put(matViewToken.getTableName()).put(']');
        }

        // Sampler is cached on the instance and reused across commits; sample
        // interval/unit/time-zone cannot change without DROP + recreate, and the
        // tz-aware grid (createBucketSampler) bakes the offset/zone in once, so it
        // needs no per-commit reconfiguration. A null result means the stored
        // sampler params are unreadable (corruption); let the txn through (refresh
        // would skip it on the same grounds).
        if (cachedSampler == null) {
            cachedSampler = createBucketSampler(def);
            if (cachedSampler == null) {
                return;
            }
        }

        final long ownMaxBaseTs = readBaseMaxTimestampCached(def);
        final long boundaryBucketFloor = computeBoundaryBucketFloor(engine, def, cachedSampler, state, ownMaxBaseTs);
        if (boundaryBucketFloor == Numbers.LONG_NULL) {
            return;
        }

        final TimestampDriver driver = def.getBaseTableTimestampDriver();
        final long maxRowBucketFloor = cachedSampler.round(txnMaxTs);
        final long maxRowBucketEnd = cachedSampler.nextTimestamp(maxRowBucketFloor);

        if (maxRowBucketEnd > boundaryBucketFloor) {
            throw CairoException.schemaMismatch()
                    .put("backfill row falls in or past the managed zone of materialized view [view=")
                    .put(matViewToken.getTableName())
                    .put(", maxRowTs=").ts(driver, txnMaxTs)
                    .put(", rowBucket=[").ts(driver, maxRowBucketFloor)
                    .put(", ").ts(driver, maxRowBucketEnd)
                    .put("), boundaryBucketFloor=").ts(driver, boundaryBucketFloor)
                    .put("]; backfill bucket end must be at-or-before the boundary bucket floor");
        }

        checkReadOnlyPartitions(txnMinTs, txnMaxTs);

        // Accepted: this backfill sits in the frozen zone. The backfill-frontier high-water
        // mark that pins the refresh boundary at-or-above this row is NOT advanced here:
        // this is a pre-commit hook (see WalPreCommitValidator), so the txn is not yet
        // durably sealed. Advancing a monotonic, no-rollback CAS-max before the seal would
        // leave the frontier (and the refresh boundary it pins) permanently over-advanced if
        // the commit later fails or is never applied. The frontier is instead advanced on the
        // WAL apply path (ApplyWal2TableJob.reconstructBackfillFrontier), after the data is
        // committed -- the single, durability-ordered advance point that also covers crash
        // replay and replicas (the validator does not run on either).
    }

    /**
     * Snap the effective boundary floor -- the smaller of the validator's own
     * snapshot floor and the floor the last refresh tick published -- through
     * the sampler. Coordinating with refresh's published floor is what makes
     * the validator safe under an in-flight refresh and under ALTER SET REFRESH
     * LIMIT: refresh's REPLACE_RANGE.lo is the published floor itself, so
     * accepted buckets sitting strictly below it are never overlapped, no
     * matter what LIMIT the validator subsequently sees.
     */
    private static long computeBoundaryBucketFloor(
            CairoEngine engine,
            MatViewDefinition def,
            TimestampSampler sampler,
            @Nullable MatViewState state,
            long ownMaxBaseTs
    ) {
        final int limitHoursOrMonths = def.getRefreshLimitHoursOrMonths();
        if (limitHoursOrMonths == 0) {
            return Numbers.LONG_NULL;
        }
        if (engine.getConfiguration().isMatViewRefreshLimitWallClockEnabled()) {
            return Numbers.LONG_NULL;
        }
        final TimestampDriver driver = def.getBaseTableTimestampDriver();
        final long now = driver.getTicks();
        final long ownAnchor = ownMaxBaseTs == Long.MIN_VALUE ? now : Math.min(ownMaxBaseTs, now);
        final long ownRawBoundary = boundaryFromAnchor(driver, ownAnchor, limitHoursOrMonths);
        final long ownFloor = sampler.round(ownRawBoundary);
        if (state != null) {
            final long publishedFloor = state.getLastRefreshFrozenBoundaryFloor();
            if (publishedFloor != Numbers.LONG_NULL) {
                return Math.min(ownFloor, publishedFloor);
            }
        }
        return ownFloor;
    }

    /**
     * Open the base reader and read max(base_ts). Returns {@link Long#MIN_VALUE}
     * when the base table is gone or the reader cannot be acquired; the caller
     * then falls back to wall clock. Reader pool failures are logged at advisory
     * level so operators can spot persistent fallbacks.
     */
    private static long readBaseMaxTimestamp(CairoEngine engine, MatViewDefinition def) {
        final TableToken baseTableToken = engine.getTableTokenIfExists(def.getBaseTableName());
        if (baseTableToken == null) {
            return Long.MIN_VALUE;
        }
        try (TableReader reader = engine.getReader(baseTableToken)) {
            return reader.getMaxTimestamp();
        } catch (CairoException | TableReferenceOutOfDateException e) {
            logBaseReaderFallback(def.getMatViewToken(), baseTableToken, e);
            return Long.MIN_VALUE;
        }
    }

    /**
     * Validator-instance variant of {@link #readBaseMaxTimestamp} that skips the
     * reader open when the base table's writer txn has not advanced since the
     * last validated commit on this writer. Cache resets when the base token
     * differs (drop + recreate) or when the writer txn moves.
     */
    private long readBaseMaxTimestampCached(MatViewDefinition def) {
        final TableToken baseTableToken = engine.getTableTokenIfExists(def.getBaseTableName());
        if (baseTableToken == null) {
            invalidateBaseCache();
            return Long.MIN_VALUE;
        }
        final long currentBaseTxn = engine.getTableSequencerAPI().getTxnTracker(baseTableToken).getWriterTxn();
        if (isBaseCacheValid && baseTableToken == cachedBaseToken && currentBaseTxn == cachedBaseTxn) {
            return cachedMaxBaseTs;
        }
        try (TableReader reader = engine.getReader(baseTableToken)) {
            final long maxBaseTs = reader.getMaxTimestamp();
            cachedBaseToken = baseTableToken;
            cachedBaseTxn = currentBaseTxn;
            cachedMaxBaseTs = maxBaseTs;
            isBaseCacheValid = true;
            return maxBaseTs;
        } catch (CairoException | TableReferenceOutOfDateException e) {
            logBaseReaderFallback(matViewToken, baseTableToken, e);
            invalidateBaseCache();
            return Long.MIN_VALUE;
        }
    }

    /**
     * Refuses a backfill whose rows can fall into a read-only partition of the view, such as one that a storage
     * policy sealed. The WAL apply skips the rows of a read-only partition, so the commit would report rows that the
     * view never takes. Only the transaction's timestamp range is known here, so a range that spans a read-only
     * partition is refused even when no row falls into it. The check reads the view's applied {@code _txn}: a seal
     * that the view's WAL holds but has not applied yet, or that it sequences after this commit, still drops the
     * rows at apply.
     */
    private void checkReadOnlyPartitions(long txnMinTs, long txnMaxTs) {
        try (TableReader viewReader = engine.getReader(matViewToken)) {
            final TxReader txFile = viewReader.getTxFile();
            final int timestampType = viewReader.getMetadata().getTimestampType();
            final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
            final TimestampDriver.TimestampCeilMethod partitionCeilMethod = driver.getPartitionCeilMethod(viewReader.getPartitionedBy());
            // A view is a WAL table, which is always partitioned by time.
            assert partitionCeilMethod != null;
            // The partition with the greatest start at or before txnMinTs, or the first one when txnMinTs lies
            // before it, then each partition, or part of a split partition, that starts at or before txnMaxTs.
            for (int i = Math.max(0, viewReader.getPartitionIndexByTimestamp(txnMinTs)), n = txFile.getPartitionCount(); i < n; i++) {
                final long partitionTs = txFile.getPartitionTimestampByIndex(i);
                if (partitionTs > txnMaxTs) {
                    break;
                }
                if (!txFile.isPartitionReadOnly(i)) {
                    continue;
                }
                long partitionHi = partitionCeilMethod.ceil(partitionTs);
                if (i + 1 < n) {
                    partitionHi = Math.min(partitionHi, txFile.getPartitionTimestampByIndex(i + 1));
                }
                if (partitionHi > txnMinTs) {
                    throw CairoException.schemaMismatch()
                            .put("backfill rows fall into a read-only partition of materialized view [view=")
                            .put(matViewToken.getTableName())
                            .put(", minRowTs=").ts(driver, txnMinTs)
                            .put(", maxRowTs=").ts(driver, txnMaxTs)
                            .put(", partitionTs=").ts(driver, partitionTs)
                            .put(']');
                }
            }
        }
    }

    private void invalidateBaseCache() {
        cachedBaseToken = null;
        cachedBaseTxn = -1;
        cachedMaxBaseTs = Long.MIN_VALUE;
        isBaseCacheValid = false;
    }

    private static void logBaseReaderFallback(TableToken viewToken, TableToken baseToken, Throwable cause) {
        LOG.advisory().$("mat view backfill boundary falling back to wall clock; base reader unavailable [view=")
                .$(viewToken)
                .$(", base=").$(baseToken)
                .$(", reason=").$safe(cause.getMessage())
                .I$();
    }
}
