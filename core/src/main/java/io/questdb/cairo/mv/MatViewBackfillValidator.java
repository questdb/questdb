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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.WalPreCommitValidator;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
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
import org.jetbrains.annotations.TestOnly;

/**
 * Enforces the bucket-whole rule on direct user writes into a materialized view.
 * <p>
 * A backfill txn is accepted only if the bucket containing its max-row timestamp
 * ends at-or-before the effective frozen-zone boundary's bucket floor. The
 * effective floor is the minimum of: (1) what this commit's own snapshot of
 * {@code min(max(base_ts), wallClock) - LIMIT}, snapped through the sampler,
 * produces, (2) the snapped REPLACE_RANGE.lo the most recent refresh tick
 * published via {@link MatViewState#setLastRefreshFrozenBoundaryFloor(long, int)},
 * which holds even when ALTER SET REFRESH LIMIT changes LIMIT between that refresh
 * and the user commit, because it is the floor refresh actually wipes -- not the
 * anchor it derived it from, (3) the floor of the refresh that holds the view's
 * latch, which it publishes via
 * {@link MatViewState#setRunningRefreshFrozenBoundaryFloor(long)} before it reads the
 * accepted backfills; a refresh that read a definition without REFRESH LIMIT, which an
 * ALTER can add while it runs, publishes one at or below every row it may still delete
 * and then reads the definition again, and (4) for a view with a {@code PERIOD}, the
 * bucket floor of the earlier of {@link MatViewState#getLastPeriodHi()} and the start of
 * the period that is not complete yet: the period timer's refresh computes each period
 * whole from lastPeriodHi, whatever the limit, and a manual refresh computes a period
 * only once it completes, so the frozen zone ends below every period that no refresh
 * computed.
 * <p>
 * {@link #validate} records an accepted backfill in the view's accepted-backfill
 * frontier ({@link MatViewState#advanceAcceptedBackfillFrontier(long)}) before the
 * commit is sequenced, and refreshes fold that frontier into their boundary. A
 * refresh publishes its floor before it reads the frontier, and the check reads the
 * floor again after it records the frontier: either the refresh folds the backfill
 * and keeps its bucket frozen, or the check sees the refresh's floor and refuses a row
 * above it. Neither side depends on where the anchor moves, so neither a base
 * partition drop, a TRUNCATE, a clock step back or a base reader failure before the
 * backfill applies, nor base rows that arrive while a refresh runs, lets a refresh
 * replace an accepted backfill. The boot load and a promote seed the frontier from the
 * view's unapplied WAL; once the backfill applies, the persisted backfill frontier covers
 * it, on a replica too, which keeps it in the view's state file.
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
 * The refusal of a view without a frozen zone repeats until a DDL or a config
 * change gives the view one, so it carries the {@link CairoException#schemaMismatch()}
 * marker, which tells the ingestion protocols to answer it as a client error that
 * the client must not retry. While an ALTER MATERIALIZED VIEW ... SET REFRESH LIMIT
 * to a non-zero limit waits in the view's WAL, see
 * {@link CairoEngine#isMatViewBackfillOpening(TableToken)}, the WAL apply gives the
 * view a frozen zone without user action, so the refusal is
 * {@link #refreshLimitPendingRefusal(TableToken)} instead, which a later write of the
 * same rows can pass. The refusal of rows past the boundary can pass a later
 * write of the same rows, since refreshes, base rows, the clock and the unlock of a
 * running refresh move the boundary without user action, so it carries the
 * {@link CairoException#managedZoneRefusal()} marker, which the protocols answer as
 * an error the client retries. Rows without a designated timestamp take the server's
 * time, past the boundary at every write; they never reach this check over QWP or
 * ILP, whose appenders refuse them first. The refusal of rows in a read-only
 * partition repeats until a DDL makes the partition writable, so it carries the
 * {@link CairoException#schemaMismatch()} marker as well.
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
    // Period grid sampler of a view with a PERIOD, rebuilt when an ALTER changes the LENGTH. The view definition's
    // own period sampler belongs to the holder of the view latch, which moves its start, so the check keeps its own.
    private int cachedPeriodLength;
    private char cachedPeriodLengthUnit;
    private TimestampSampler cachedPeriodSampler;
    // Sampler is lazily allocated on first validated commit and reused across
    // subsequent commits on this writer. Sample interval and unit are fixed at
    // mat-view creation (changing either requires DROP + recreate), so the
    // cached sampler stays valid for the writer's lifetime.
    private TimestampSampler cachedSampler;
    // The writable interval that the last look at the view's partitions found, see cacheWritableInterval(): its last
    // and its first timestamp, and the seqTxn of the _txn that the look read. Empty before the first look.
    private long cachedWritableHi = Long.MIN_VALUE;
    private long cachedWritableLo = Long.MAX_VALUE;
    private long cachedWritableSeqTxn;
    private boolean isBaseCacheValid;
    @TestOnly
    private volatile Runnable onBackfillCheckedForTesting;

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
     * the smallest of {@code min(max(base_ts), now) - LIMIT} snapped to the
     * sampler's bucket floor, the floor the last refresh committed, the floor
     * of the refresh that holds the latch and, for a view with a PERIOD, the bucket
     * floor of the earlier of lastPeriodHi and the start of the incomplete period.
     * {@code state} carries the refresh floors and lastPeriodHi
     * when the engine has the view in memory; when {@code state} is null (transient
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
        return computeFrozenBoundaryBucketFloor(engine, def, state, sampler, createPeriodSampler(def), ownMaxBaseTs);
    }

    /**
     * Overload that also reuses a caller-managed period sampler, built with
     * {@link #createPeriodSampler(MatViewDefinition)} for the view's PERIOD LENGTH, or null for a view
     * without a PERIOD. The {@code materialized_views()} cursor caches one per LENGTH.
     */
    public static long computeFrozenBoundaryBucketFloor(
            CairoEngine engine,
            MatViewDefinition def,
            @Nullable MatViewState state,
            TimestampSampler sampler,
            @Nullable TimestampSampler periodSampler,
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
        return computeBoundaryBucketFloor(engine, def, sampler, periodSampler, state, ownMaxBaseTs);
    }

    /**
     * Builds a sampler of the period grid of {@code def} for the frozen-zone cutoff of a view with a
     * {@code PERIOD}, or returns null for a view without one. The sampler is the caller's own: the view
     * definition's period sampler belongs to the holder of the view latch.
     */
    public static @Nullable TimestampSampler createPeriodSampler(MatViewDefinition def) {
        if (def.getPeriodLength() <= 0) {
            return null;
        }
        try {
            return MatViewRefreshJob.createPeriodSampler(def);
        } catch (SqlException e) {
            // Every statement that sets a PERIOD builds this sampler first, so only a damaged definition gets here.
            // Refusing is the safe side: without the period the check could accept rows that the period refresh
            // replaces.
            throw CairoException.critical(0).put("invalid materialized view period length and/or unit [view=")
                    .put(def.getMatViewToken().getTableName())
                    .put(", length=").put(def.getPeriodLength())
                    .put(", unit=").put(def.getPeriodLengthUnit())
                    .put(']');
        }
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
        // Fixed-offset zone (no DST): the grid follows the local time, a constant zone offset away from UTC.
        if (tzRules.hasFixedOffset()) {
            base.setOffset(fixedOffset, tzRules.getOffset(0));
            return base;
        }
        // Sub-day strides: timestamp_floor_utc uses the standard (non-DST) offset and bakes the
        // user offset into the anchor, leaving bucket widths uniform in UTC (matches the refresh's
        // FixedOffsetIterator branch).
        final char unit = def.getSamplingIntervalUnit();
        if (CommonUtils.isSubDayUnit(unit)) {
            base.setOffset(fixedOffset, tzRules.getStandardOffset());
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
        if (anchor == Long.MIN_VALUE) {
            return Long.MIN_VALUE;
        }
        if (limitHoursOrMonths > 0) {
            final long oneHour = driver.fromHours(1);
            if (limitHoursOrMonths > Long.MAX_VALUE / oneHour) {
                return Long.MIN_VALUE;
            }
            final long boundary = anchor - driver.fromHours(limitHoursOrMonths);
            return boundary > anchor ? Long.MIN_VALUE : boundary;
        }
        if (limitHoursOrMonths == 0) {
            return anchor;
        }
        final long absMonths = -(long) limitHoursOrMonths;
        final long oneDay = driver.fromHours(24);
        final long maxTotalMonths = (Long.MAX_VALUE / (28L * oneDay)) * 2L;
        if (absMonths > maxTotalMonths) {
            return Long.MIN_VALUE;
        }
        final int maxStepMonths = (int) (Long.MAX_VALUE / (31L * oneDay));
        long boundary = anchor;
        long remaining = absMonths;
        while (remaining > 0) {
            final int step = (int) Math.min(remaining, maxStepMonths);
            final long minDelta = step * 28L * oneDay;
            if (boundary < Long.MIN_VALUE + minDelta) {
                return Long.MIN_VALUE;
            }
            final long expectedYear = Math.floorDiv(
                    driver.getYear(boundary) * 12L + (driver.getMonthOfYear(boundary) - 1) - step,
                    12L
            );
            final long next = driver.addMonths(boundary, -step);
            // yearNanos()/yearMicros() clamp underflowing years to Long.MIN_VALUE and addMonths() then
            // adds month/day/time offsets on top, which moves the year away from expectedYear and/or
            // shifts the sub-day remainder (Long.MIN_VALUE is not day-aligned).
            if (driver.getYear(next) != expectedYear
                    || Math.floorMod(next, oneDay) != Math.floorMod(boundary, oneDay)) {
                return Long.MIN_VALUE;
            }
            boundary = next;
            remaining -= step;
        }
        return boundary;
    }

    /**
     * Rounds {@code rawBoundary} down to a bucket start on {@code sampler}'s grid without overflowing
     * 64-bit signed arithmetic or returning {@link Numbers#LONG_NULL} ({@link Long#MIN_VALUE}). When
     * {@code rawBoundary} is saturated at {@link Long#MIN_VALUE} (or rounding a negative boundary
     * underflows past {@link Long#MIN_VALUE} and wraps positive), returns {@code Long.MIN_VALUE + 1},
     * the smallest non-NULL timestamp, so callers treat every timestamp {@code >= 0} as managed rather
     * than skipping validation or wrapping into the far future.
     */
    public static long safeRoundBoundary(TimestampSampler sampler, long rawBoundary) {
        if (rawBoundary <= Long.MIN_VALUE + 1) {
            return Long.MIN_VALUE + 1;
        }
        final long rounded = sampler.round(rawBoundary);
        if (rounded == Long.MIN_VALUE || (rawBoundary < 0 && rounded > rawBoundary)) {
            return Long.MIN_VALUE + 1;
        }
        return rounded;
    }

    /**
     * Minimal backfill-frontier anchor that keeps a backfill whose sample-by bucket ends at
     * {@code bucketEnd} frozen: the smallest {@code A} for which
     * {@code boundaryFromAnchor(driver, A, limit) >= bucketEnd}. The refresh job folds the frontiers
     * into its boundary anchor, so recording this guarantees the refresh boundary floor stays
     * at-or-above {@code bucketEnd} and the bucket is never recomputed. Saturates to
     * {@link Long#MAX_VALUE} on overflow (an absurd multi-century limit), which the refresh job's own
     * {@code boundaryFromAnchor} then treats as the whole view frozen -- the conservative direction.
     * <p>
     * For an hours limit the inverse is exact ({@code fromHours} is linear). For a MONTHS limit it is
     * not: {@code addMonths} clamps day-of-month, so {@code addMonths(addMonths(bucketEnd,+L),-L)} can
     * land strictly below {@code bucketEnd} at a month-end bucket (e.g. Jul-31 +2 -> Sep-30, then -2
     * -> Jul-30). A naive anchor would let the refresh boundary retreat below the frozen bucket and a
     * REPLACE_RANGE would wipe the backfill. We therefore advance the months anchor by whole days
     * until its inverse no longer underflows; the clamp deficit is under one month so it converges in
     * a few steps, and the small overshoot only freezes a little extra (the conservative direction).
     */
    public static long safeBackfillAnchor(TimestampDriver driver, long bucketEnd, int limitHoursOrMonths) {
        if (bucketEnd == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        if (limitHoursOrMonths > 0) {
            final long oneHour = driver.fromHours(1);
            if (limitHoursOrMonths > Long.MAX_VALUE / oneHour) {
                return Long.MAX_VALUE;
            }
            final long anchor = bucketEnd + driver.fromHours(limitHoursOrMonths);
            // anchor must be >= bucketEnd (we add a positive limit); a smaller value means the
            // arithmetic overflowed -- saturate so we never record a wrapped (too-low) frontier.
            return anchor < bucketEnd ? Long.MAX_VALUE : anchor;
        }
        if (limitHoursOrMonths == 0) {
            return bucketEnd;
        }
        final long absMonths = -(long) limitHoursOrMonths;
        final long oneDay = driver.fromHours(24);
        final long maxTotalMonths = (Long.MAX_VALUE / (28L * oneDay)) * 2L;
        if (absMonths > maxTotalMonths) {
            return Long.MAX_VALUE;
        }
        final int maxStepMonths = (int) (Long.MAX_VALUE / (31L * oneDay));
        long anchor = bucketEnd;
        long remaining = absMonths;
        while (remaining > 0) {
            final int step = (int) Math.min(remaining, maxStepMonths);
            final long minDelta = step * 28L * oneDay;
            if (anchor > Long.MAX_VALUE - minDelta) {
                return Long.MAX_VALUE;
            }
            final long next = driver.addMonths(anchor, step);
            if (next < anchor || next - anchor < minDelta) {
                return Long.MAX_VALUE; // overflow (absurd multi-century limit) -> whole view frozen
            }
            anchor = next;
            remaining -= step;
        }
        // 62 days bounds any single-month day-of-month clamp deficit with margin. Fail safe: never
        // return an anchor whose boundary still underflows bucketEnd (that would under-protect the
        // accepted bucket) and never overflow the day-bump -- saturate to Long.MAX_VALUE (whole view
        // frozen, conservative) instead. In practice the deficit is resolved in a single step and the
        // anchor is far from overflow; this is defence-in-depth against a future change to the loop.
        // Neither fail-safe below runs: a clamp puts the anchor on its month's last day, one day on is the next month's
        // first day, whose inverse lies past bucketEnd, so the loop returns by its second pass; and no month's last day
        // lies within a day of Long.MAX_VALUE, where addMonths() would overflow first. The asserts guard that proof.
        for (int i = 0; i < 62; i++) {
            if (boundaryFromAnchor(driver, anchor, limitHoursOrMonths) >= bucketEnd) {
                return anchor;
            }
            if (Long.MAX_VALUE - anchor < oneDay) {
                assert false : "months anchor saturated [bucketEnd=" + bucketEnd + ", limit=" + limitHoursOrMonths + ']';
                return Long.MAX_VALUE;
            }
            anchor += oneDay;
        }
        assert false : "months anchor did not converge [bucketEnd=" + bucketEnd + ", limit=" + limitHoursOrMonths + ']';
        return boundaryFromAnchor(driver, anchor, limitHoursOrMonths) >= bucketEnd ? anchor : Long.MAX_VALUE;
    }

    /**
     * The refusal of a write into a materialized view without REFRESH LIMIT while an ALTER MATERIALIZED VIEW ... SET
     * REFRESH LIMIT to a non-zero limit waits in the view's WAL, see
     * {@link CairoEngine#isMatViewBackfillOpening(TableToken)}: the WAL apply gives the view its limit without user
     * action, so a later write of the same rows can pass, and the refusal carries the
     * {@link CairoException#managedZoneRefusal()} marker, which the ingestion protocols answer as one the client
     * retries.
     */
    public static CairoException refreshLimitPendingRefusal(TableToken matViewToken) {
        return CairoException.managedZoneRefusal()
                .put("cannot modify materialized view until its REFRESH LIMIT applies [view=")
                .put(matViewToken.getTableName())
                .put(']');
    }

    /**
     * Snap the effective boundary floor -- the smallest of the validator's own
     * snapshot floor, the floor the last refresh tick committed, the floor of
     * the refresh that holds the latch and, for a view with a PERIOD, the floor of
     * the bucket that holds the next period refresh's lower bound -- through the
     * sampler. A refresh replaces nothing below its floor, and the floor does not
     * move with ALTER SET REFRESH LIMIT, so accepted buckets at or below the refresh
     * floors are never overlapped by those refreshes, no matter what LIMIT the
     * validator sees.
     */
    private static long computeBoundaryBucketFloor(
            CairoEngine engine,
            MatViewDefinition def,
            TimestampSampler sampler,
            @Nullable TimestampSampler periodSampler,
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
        long floor = safeRoundBoundary(sampler, ownRawBoundary);
        if (state != null) {
            final long publishedFloor = state.getLastRefreshFrozenBoundaryFloor();
            if (publishedFloor != Numbers.LONG_NULL) {
                floor = Math.min(floor, publishedFloor);
            }
            final long runningRefreshFloor = state.getRunningRefreshFrozenBoundaryFloor();
            if (runningRefreshFloor != Numbers.LONG_NULL) {
                floor = Math.min(floor, runningRefreshFloor);
            }
        }
        if (periodSampler != null) {
            // The period timer's refresh computes each complete period whole, from lastPeriodHi, or from the base
            // table's first row when unset, whatever the limit; a manual refresh of a period view computes a period
            // only once it completes. Rows above the earlier of lastPeriodHi and the start of the incomplete period
            // would lie in a period that no refresh computed yet, which the period refresh then replaces, or which
            // a refresh after it would leave out around the row. lastPeriodHi covers a period refresh that lags
            // behind the clock; the incomplete period's start covers a view that is not built, a FULL refresh in
            // flight and an ALTER that moved the period end earlier. The cap rounds down to the bucket that holds
            // the bound, which the refresh replaces whole.
            long periodRefreshLo = MatViewRefreshJob.getCompletePeriodHi(def, periodSampler, now) + 1;
            if (state != null) {
                final long lastPeriodHi = state.getLastPeriodHi();
                if (lastPeriodHi != Numbers.LONG_NULL) {
                    periodRefreshLo = Math.min(periodRefreshLo, lastPeriodHi);
                }
            }
            floor = Math.min(floor, safeRoundBoundary(sampler, periodRefreshLo));
        }
        return floor;
    }

    private static void logBaseReaderFallback(TableToken viewToken, TableToken baseToken, Throwable cause) {
        LOG.advisory().$("mat view backfill boundary falling back to wall clock; base reader unavailable [view=")
                .$(viewToken)
                .$(", base=").$(baseToken)
                .$(", reason=").$safe(cause.getMessage())
                .I$();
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
     * Checks user rows as {@link #validate} does, against the own, the committed and the running
     * refresh floors, and records nothing: an ingestion protocol checks a request's rows before any
     * table of the request commits, and the rows that commit then pass {@link #validate}, which
     * records them. A request refused after this check leaves no accepted-backfill frontier behind.
     */
    @Override
    public void precheck(byte txnType, byte dedupMode, long txnMinTs, long txnMaxTs) {
        checkBackfill(txnType, dedupMode, txnMinTs, txnMaxTs, false);
    }

    /**
     * Test seam: runs once in {@link #validate}, after the backfill passed the check against the
     * floors and before the check records it. One-shot: the seam clears itself before firing.
     */
    @TestOnly
    public void setOnBackfillCheckedForTesting(Runnable onBackfillCheckedForTesting) {
        this.onBackfillCheckedForTesting = onBackfillCheckedForTesting;
    }

    @Override
    public void validate(byte txnType, byte dedupMode, long txnMinTs, long txnMaxTs) {
        checkBackfill(txnType, dedupMode, txnMinTs, txnMaxTs, true);
    }

    private void checkBackfill(byte txnType, byte dedupMode, long txnMinTs, long txnMaxTs, boolean isRecordingAcceptance) {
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
        final MatViewDefinition def = engine.syncMatViewDefinition(matViewToken, state);
        if (def == null) {
            return;
        }
        // Without REFRESH LIMIT, or with the wall-clock escape hatch on, the view has no frozen
        // zone and accepts no backfill. A write handle passed the entry-point gate when it was
        // created and can outlive ALTER ... SET REFRESH LIMIT 0, so this check, which reads the
        // definition the commit lands under, refuses its rows with the gate's message, or, while a
        // new limit waits in the view's WAL, with the refusal a later write of the rows can pass.
        if (def.getRefreshLimitHoursOrMonths() == 0 || engine.getConfiguration().isMatViewRefreshLimitWallClockEnabled()) {
            if (engine.isMatViewBackfillOpening(matViewToken)) {
                throw refreshLimitPendingRefusal(matViewToken);
            }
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
        final long boundaryBucketFloor = computeBoundaryBucketFloor(engine, def, cachedSampler, periodSampler(def), state, ownMaxBaseTs);
        if (boundaryBucketFloor == Numbers.LONG_NULL) {
            return;
        }

        final TimestampDriver driver = def.getBaseTableTimestampDriver();
        final long maxRowBucketFloor = cachedSampler.round(txnMaxTs);
        final long maxRowBucketEnd = cachedSampler.nextTimestamp(maxRowBucketFloor);

        if (maxRowBucketEnd > boundaryBucketFloor) {
            throw managedZoneRefusal(driver, txnMaxTs, maxRowBucketFloor, maxRowBucketEnd, boundaryBucketFloor);
        }
        checkReadOnlyPartitions(txnMinTs, txnMaxTs);
        if (!isRecordingAcceptance) {
            return;
        }

        final Runnable onBackfillChecked = onBackfillCheckedForTesting;
        if (onBackfillChecked != null) {
            onBackfillCheckedForTesting = null;
            onBackfillChecked.run();
        }

        // Accepted: this backfill sits in the frozen zone. Record it in the accepted-backfill frontier before the
        // commit is sequenced, then read the running refresh floor again. A refresh under REFRESH LIMIT publishes its
        // floor before it reads this frontier (MatViewRefreshJob.findRefreshIntervals), so either the refresh reads the
        // record and keeps this row's bucket frozen, or this read sees its floor and refuses a row above it. A refresh
        // that read no limit publishes its floor before it reads the definition again, so either it finds the limit
        // that this check read and plans again under it, which folds the record, or this read sees its floor. A read
        // before the record would let a refresh publish and read the frontier in between, and replace the row. The
        // frontier is in memory only and never lowered: a commit that fails after this keeps the view frozen up to this
        // row's bucket end until a restart. The persisted backfill frontier still advances only on the WAL apply path
        // (ApplyWal2TableJob.reconstructBackfillFrontier), after the data is committed, so a failed commit never pins
        // it, and that path also covers crash replay and replicas (the validator does not run on either).
        state.advanceAcceptedBackfillFrontier(safeBackfillAnchor(driver, maxRowBucketEnd, def.getRefreshLimitHoursOrMonths()));
        // The period timer's refresh folds the bucket end itself: it starts at lastPeriodHi, a position, which the
        // anchor above converts back to only under the LIMIT it was recorded with.
        state.advanceAcceptedBackfillBucketEnd(maxRowBucketEnd);
        final long runningRefreshFloor = state.getRunningRefreshFrozenBoundaryFloor();
        if (runningRefreshFloor != Numbers.LONG_NULL && maxRowBucketEnd > runningRefreshFloor) {
            throw managedZoneRefusal(driver, txnMaxTs, maxRowBucketFloor, maxRowBucketEnd, runningRefreshFloor);
        }
    }

    // Keeps the interval between the nearest read-only partition below partition index next and the nearest one from it
    // on. Its edges are those of logical partitions: the merge of a split partition's parts, which is no event, makes
    // all of it read-only when one part is.
    private void cacheWritableInterval(TxReader viewTxReader, int next) {
        final int n = viewTxReader.getPartitionCount();
        int lo = next - 1;
        while (lo > -1 && !viewTxReader.isPartitionReadOnly(lo)) {
            lo--;
        }
        int hi = next;
        while (hi < n && !viewTxReader.isPartitionReadOnly(hi)) {
            hi++;
        }
        cachedWritableLo = lo > -1
                ? viewTxReader.getNextLogicalPartitionTimestamp(viewTxReader.getPartitionTimestampByIndex(lo))
                : Long.MIN_VALUE;
        cachedWritableHi = hi < n
                ? viewTxReader.getLogicalPartitionTimestamp(viewTxReader.getPartitionTimestampByIndex(hi)) - 1
                : Long.MAX_VALUE;
        cachedWritableSeqTxn = viewTxReader.getSeqTxn();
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
     * <p>
     * The check looks at the view's partitions only when one of the rows' own can be read-only. Only the apply of an
     * event of the view's WAL makes a partition read-only, so a view that has none takes any rows until the next event,
     * see {@link SeqTxnTracker#isReadOnlyPartitionPossible()}. For a view that has one, a look keeps the interval
     * between the read-only partitions around the rows, and later rows in it pass until the next event.
     * <p>
     * Queries can hold every pooled reader of the view. That says nothing about the rows, and the pool's
     * {@link EntryUnavailableException} must not leave the check: the writer would discard the batch, and the HTTP
     * processors, which take the exception for a request that has written nothing yet, would run a load again whose
     * earlier batches have committed. The check then reads the view's {@code _meta} and {@code _txn} files itself,
     * which needs no pool.
     */
    private void checkReadOnlyPartitions(long txnMinTs, long txnMaxTs) {
        final SeqTxnTracker viewSeqTracker = engine.getTableSequencerAPI().getTxnTracker(matViewToken);
        if (!viewSeqTracker.isReadOnlyPartitionPossible()
                || (txnMinTs >= cachedWritableLo && txnMaxTs <= cachedWritableHi
                && viewSeqTracker.getDownstreamEventSeqTxn() <= cachedWritableSeqTxn)) {
            // getReader() below does the same first: the rows of a writer whose view was replaced cannot reach the view
            engine.verifyTableToken(matViewToken);
            return;
        }
        try (TableReader viewReader = engine.getReader(matViewToken)) {
            checkReadOnlyPartitions(viewReader.getTxFile(), txnMinTs, txnMaxTs);
        } catch (EntryUnavailableException ignore) {
            final CairoConfiguration configuration = engine.getConfiguration();
            try (
                    TableReaderMetadata viewMetadata = new TableReaderMetadata(configuration, matViewToken);
                    TxReader viewTxReader = new TxReader(configuration.getFilesFacade())
            ) {
                viewMetadata.loadMetadata();
                MatViewRefreshJob.loadViewTxn(
                        configuration,
                        viewTxReader,
                        matViewToken,
                        viewMetadata.getTimestampType(),
                        viewMetadata.getPartitionBy()
                );
                checkReadOnlyPartitions(viewTxReader, txnMinTs, txnMaxTs);
            }
        }
    }

    private void checkReadOnlyPartitions(TxReader viewTxReader, long txnMinTs, long txnMaxTs) {
        // The partition with the greatest start at or before txnMinTs, or the first one when txnMinTs lies
        // before it, then each partition, or part of a split partition, that starts at or before txnMaxTs.
        int i = viewTxReader.findAttachedPartitionIndexByLoTimestamp(txnMinTs);
        if (i < 0) {
            i = Math.max(0, -i - 2);
        }
        for (int n = viewTxReader.getPartitionCount(); i < n; i++) {
            final long partitionTs = viewTxReader.getPartitionTimestampByIndex(i);
            if (partitionTs > txnMaxTs) {
                break;
            }
            // Only the partition the walk starts at can end at or before txnMinTs, and the next one starts after
            // txnMinTs, so the end of its logical partition decides.
            if (viewTxReader.isPartitionReadOnly(i) && viewTxReader.getNextLogicalPartitionTimestamp(partitionTs) > txnMinTs) {
                final TimestampDriver driver = ColumnType.getTimestampDriver(viewTxReader.getTimestampType());
                throw CairoException.schemaMismatch()
                        .put("backfill rows fall into a read-only partition of materialized view [view=")
                        .put(matViewToken.getTableName())
                        .put(", minRowTs=").ts(driver, txnMinTs)
                        .put(", maxRowTs=").ts(driver, txnMaxTs)
                        .put(", partitionTs=").ts(driver, partitionTs)
                        .put(']');
            }
        }
        cacheWritableInterval(viewTxReader, i);
    }

    private void invalidateBaseCache() {
        cachedBaseToken = null;
        cachedBaseTxn = -1;
        cachedMaxBaseTs = Long.MIN_VALUE;
        isBaseCacheValid = false;
    }

    private CairoException managedZoneRefusal(
            TimestampDriver driver,
            long maxRowTs,
            long maxRowBucketFloor,
            long maxRowBucketEnd,
            long boundaryBucketFloor
    ) {
        return CairoException.managedZoneRefusal()
                .put("backfill row falls in or past the managed zone of materialized view [view=")
                .put(matViewToken.getTableName())
                .put(", maxRowTs=").ts(driver, maxRowTs)
                .put(", rowBucket=[").ts(driver, maxRowBucketFloor)
                .put(", ").ts(driver, maxRowBucketEnd)
                .put("), boundaryBucketFloor=").ts(driver, boundaryBucketFloor)
                .put("]; backfill bucket end must be at-or-before the boundary bucket floor");
    }

    // Returns the period grid sampler for the check of a view with a PERIOD, or null for a view without one. Rebuilt
    // when an ALTER changed the LENGTH; the check sets the sampler's start from the definition each time.
    private @Nullable TimestampSampler periodSampler(MatViewDefinition def) {
        final int periodLength = def.getPeriodLength();
        if (periodLength <= 0) {
            return null;
        }
        final char periodLengthUnit = def.getPeriodLengthUnit();
        if (cachedPeriodSampler == null || cachedPeriodLength != periodLength || cachedPeriodLengthUnit != periodLengthUnit) {
            cachedPeriodSampler = createPeriodSampler(def);
            cachedPeriodLength = periodLength;
            cachedPeriodLengthUnit = periodLengthUnit;
        }
        return cachedPeriodSampler;
    }
}
