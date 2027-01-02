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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.Dates;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * The bucket grid a SAMPLE BY fill steps over: FROM/TO bounds, OFFSET and TIME ZONE
 * resolved per query, and the first bucket anchored the way timestamp_floor_utc floors.
 */
public final class SampleByFillGrid {
    // Unwrapped uniform-UTC sampler. timestampSampler may point here or at
    // tzWrap; held separately so the wrap can be rebuilt per of().
    private final TimestampSampler baseSampler;
    private final Function fromFunc;
    private final Function offsetFunc;
    private final int offsetFuncPos;
    // FILL stride unit ('d','w','M','y'), forwarded to the TZ wrap so the
    // local-grid floor uses the right calendar resolution.
    private final char samplingIntervalUnit;
    private final TimestampDriver timestampDriver;
    private final Function toFunc;
    private final int toFuncPos;
    // Runtime-constant TIME ZONE Function (null when no TZ clause). Re-read
    // per of() so a bind variable picks up its current value -- pre-resolving
    // at compile time would silently bake the first-execute value.
    private final Function tzFunc;
    private final int tzFuncPos;
    private long calendarOffset;
    private long fromTs;
    private boolean hasExplicitTo;
    private long maxTimestamp;
    // Active sampler. Points at baseSampler or tzWrap; re-bound per of()
    // so a runtime-constant TIME ZONE picks up its current value.
    private TimestampSampler timestampSampler;
    // Lazily-allocated TZ wrap around baseSampler. Reused across of() calls
    // via setTzRules; held even after a fixed-offset of() for the next bind.
    private TimezoneFloorTimestampSampler tzWrap;
    // Rules of the TIME ZONE resolved by of(), null when the grid is not zoned.
    private TimeZoneRules tzRules;

    public SampleByFillGrid(
            TimestampSampler timestampSampler,
            int timestampType,
            @NotNull Function fromFunc,
            @NotNull Function toFunc,
            int toFuncPos,
            Function offsetFunc,
            int offsetFuncPos,
            Function tzFunc,
            int tzFuncPos,
            char samplingIntervalUnit
    ) {
        this.baseSampler = timestampSampler;
        this.timestampSampler = timestampSampler;
        this.timestampDriver = ColumnType.getTimestampDriver(timestampType);
        this.fromFunc = fromFunc;
        this.toFunc = toFunc;
        this.toFuncPos = toFuncPos;
        this.offsetFunc = offsetFunc;
        this.offsetFuncPos = offsetFuncPos;
        this.tzFunc = tzFunc;
        this.tzFuncPos = tzFuncPos;
        this.samplingIntervalUnit = samplingIntervalUnit;
    }

    // Data row before the current bucket boundary -- upstream contract
    // violation or bucket-grid drift (DST, FROM/offset misalignment). Fail
    // visibly rather than silently corrupting output.
    public static CairoException dataRowBeforeBucket(long dataTs, long bucketTimestamp) {
        return CairoException.critical(0)
                .put("sample by fill: data row timestamp ")
                .put(dataTs)
                .put(" precedes next bucket ")
                .put(bucketTimestamp);
    }

    Throwable cursorClosed(@Nullable Throwable failure) {
        failure = Function.cursorClosedBestEffort(failure, fromFunc);
        if (toFunc != fromFunc) {
            failure = Function.cursorClosedBestEffort(failure, toFunc);
        }
        if (offsetFunc != fromFunc && offsetFunc != toFunc) {
            failure = Function.cursorClosedBestEffort(failure, offsetFunc);
        }
        if (tzFunc != fromFunc && tzFunc != toFunc && tzFunc != offsetFunc) {
            failure = Function.cursorClosedBestEffort(failure, tzFunc);
        }
        return failure;
    }

    /**
     * Anchors the grid at the first data row and returns its bucket; without TO the
     * grid is unbounded.
     */
    public long firstBucket(long firstTs) {
        long bucket;
        if (fromTs == Numbers.LONG_NULL) {
            if (!CommonUtils.isSubDayUnit(samplingIntervalUnit) && (calendarOffset != 0 || tzRules != null)) {
                // No FROM on a calendar stride with an offset or time zone: align grid to
                // the offset so round() matches timestamp_floor_utc buckets. Anchoring at
                // firstTs would break negative month/year offsets (startDay) and zoned
                // grids whose first bucket sits at a DST transition.
                timestampSampler.setOffset(calendarOffset);
                bucket = timestampSampler.round(firstTs);
            } else {
                // Sub-day strides use a uniform UTC sampler and firstTs already sits on the
                // upstream (offset - tzOffset) grid; day+ strides without offset or time
                // zone (including ALIGN TO FIRST OBSERVATION) anchor directly at firstTs.
                timestampSampler.setStart(firstTs);
                bucket = firstTs;
            }
        } else if (firstTs < fromTs) {
            bucket = firstTs;
            if (calendarOffset != 0) {
                // firstTs already sits on the floor grid (anchored at
                // fromTs+calendarOffset). setLocalAnchor forwards untranslated
                // because fromTs+calendarOffset is local-grid space (matches
                // timestamp_floor_utc's raw-modulus treatment).
                timestampSampler.setLocalAnchor(fromTs + calendarOffset);
            } else {
                // firstTs is a GROUP BY bucket label on the local grid;
                // setStart applies UTC->local conversion.
                timestampSampler.setStart(firstTs);
                bucket = timestampSampler.roundFromAnchor(firstTs, firstTs);
            }
        } else {
            // fromTs path (any offset): fromTs is a raw user FROM in local-grid
            // space, so anchorAtLocal forwards it untranslated.
            // Using setStart on the fromTs path would shift the grid by
            // tzOffset and trip the grid-drift guard on super-day strides.
            final long anchor = timestampSampler.anchorAtLocal(fromTs + calendarOffset);
            bucket = timestampSampler.roundFromAnchor(anchor, fromTs);
        }
        if (maxTimestamp == Numbers.LONG_NULL) {
            maxTimestamp = Long.MAX_VALUE;
        }
        return bucket;
    }

    /**
     * Returns the first bucket of an input without rows: FROM when both FROM and TO
     * bound the grid, otherwise Long.MAX_VALUE with an empty grid.
     */
    public long firstBucketWithoutRows() {
        if (fromTs != Numbers.LONG_NULL && maxTimestamp != Numbers.LONG_NULL) {
            return timestampSampler.roundFromAnchor(timestampSampler.anchorAtLocal(fromTs + calendarOffset), fromTs);
        }
        maxTimestamp = Long.MIN_VALUE;
        return Long.MAX_VALUE;
    }

    /**
     * The start of a bucket in the local time of the grid that {@link #firstBucket} anchored for {@code firstTs}, or
     * {@link Numbers#LONG_NULL} where the calendar has the buckets start.
     */
    public long getLocalOrigin(long firstTs) {
        if (fromTs != Numbers.LONG_NULL) {
            return fromTs + calendarOffset;
        }
        if (!CommonUtils.isSubDayUnit(samplingIntervalUnit) && (calendarOffset != 0 || tzRules != null)) {
            return CommonUtils.originFromOffset(calendarOffset);
        }
        return firstTs;
    }

    /**
     * Where the grid that starts at {@code bucket} may start for a reader of its last {@code count} buckets, one of which
     * is that of {@code timestamp}, or a later one: at least {@code count} buckets before it, and about twice as many at
     * most.
     */
    public long getLateStart(long bucket, long timestamp, long count) {
        // no bucket of a calendar is twice as long as the average one
        final long approx = timestampSampler.getApproxBucketSize();
        if (approx <= 0 || approx > Long.MAX_VALUE / 2 || count < 0 || timestamp <= bucket) {
            return bucket;
        }
        final long length = 2 * approx;
        final long span = timestamp - bucket;
        if (span <= 0 || span / length <= count) {
            return bucket;
        }
        return Math.max(bucket, timestampSampler.round(timestamp - count * length));
    }

    public long getMaxTimestamp() {
        return maxTimestamp;
    }

    /**
     * The TIME ZONE whose local time the grid follows, or null for UTC.
     */
    public @Nullable CharSequence getTimezone() {
        return tzRules != null ? tzFunc.getStrA(null) : null;
    }

    public boolean hasExplicitTo() {
        return hasExplicitTo;
    }

    public long nextBucket(long bucketTimestamp) {
        return timestampSampler.nextTimestamp(bucketTimestamp);
    }

    public void of(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        of(symbolTableSource, executionContext, null);
    }

    public void of(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext, @Nullable ObjList<Function> started) throws SqlException {
        Function.initTracked(started, fromFunc, symbolTableSource, executionContext);
        Function.initTracked(started, toFunc, symbolTableSource, executionContext);
        // Reject FROM > TO at the same point as HORIZON JOIN RANGE
        // (SqlCodeGenerator.java) and MAT VIEW REFRESH RANGE
        // (SqlCompilerImpl.java). Both surface a clear SQL-level error
        // pointing at the offending TO expression. Without this guard
        // SAMPLE BY silently returns zero rows, masking what is almost
        // always a query-construction bug. FROM == TO is allowed (a
        // single-point range) -- only strict inversion is rejected.
        // LONG_NULL on either side means the clause is absent / null /
        // unbound and the bound is not in effect; only check when both
        // are concrete timestamps.
        final TimestampDriver driver = timestampDriver;
        if (fromFunc != driver.getTimestampConstantNull() && toFunc != driver.getTimestampConstantNull()) {
            final long from = driver.from(fromFunc.getTimestamp(null), ColumnType.getTimestampType(fromFunc.getType()));
            final long to = driver.from(toFunc.getTimestamp(null), ColumnType.getTimestampType(toFunc.getType()));
            if (to != Numbers.LONG_NULL && from > to) {
                throw SqlException.$(toFuncPos, "TO timestamp must not be earlier than FROM timestamp");
            }
        }
        Function.initTracked(started, offsetFunc, symbolTableSource, executionContext);
        // Evaluate runtime-constant OFFSET into native units. Mirrors
        // AbstractSampleByCursor.parseParams. Null/absent leaves
        // calendarOffset == 0, which the firstBucket() branches no-op.
        final CharSequence offsetStr = offsetFunc.getStrA(null);
        if (offsetStr != null) {
            final long parsed = Dates.parseOffset(offsetStr);
            if (parsed == Numbers.LONG_NULL) {
                throw SqlException.$(offsetFuncPos, "invalid offset: ").put(offsetStr);
            }
            calendarOffset = timestampDriver.fromMinutes(Numbers.decodeLowInt(parsed));
        } else {
            calendarOffset = 0;
        }
        // Re-resolve TIME ZONE per of() so bind variables pick up their
        // current value. The wrap is needed whenever a TZ resolves
        // (named zone or offset literal): only setLocalAnchor /
        // localAnchorAsUtc can fold tzOffset into the anchor for
        // super-day strides. tzFunc != null already implies the wrap
        // is required (binding only sets it for day-or-larger
        // SAMPLE BY + non-trivial FILL). getTimezoneRules unifies
        // offset literals (FixedTimeZoneRule) and DST zones uniformly.
        if (tzFunc != null) {
            Function.initTracked(started, tzFunc, symbolTableSource, executionContext);
            final CharSequence tz = tzFunc.getStrA(null);
            if (tz != null) {
                try {
                    tzRules = timestampDriver.getTimezoneRules(DateLocaleFactory.EN_LOCALE, tz);
                } catch (CairoException e) {
                    throw SqlException.$(tzFuncPos, "invalid timezone: ").put(tz);
                }
                if (tzWrap == null) {
                    tzWrap = new TimezoneFloorTimestampSampler(baseSampler, tzRules, samplingIntervalUnit);
                } else {
                    tzWrap.setTzRules(tzRules);
                }
                timestampSampler = tzWrap;
            } else {
                timestampSampler = baseSampler;
                tzRules = null;
            }
        }
    }

    /**
     * Resolves FROM and TO for a run of the fill.
     */
    public void resolveBounds() {
        final TimestampDriver driver = timestampDriver;
        fromTs = fromFunc == driver.getTimestampConstantNull() ? Numbers.LONG_NULL
                : driver.from(fromFunc.getTimestamp(null), ColumnType.getTimestampType(fromFunc.getType()));
        hasExplicitTo = toFunc != driver.getTimestampConstantNull();
        maxTimestamp = hasExplicitTo
                ? driver.from(toFunc.getTimestamp(null), ColumnType.getTimestampType(toFunc.getType()))
                : Numbers.LONG_NULL;
        // Demote hasExplicitTo when TO evaluates to LONG_NULL at runtime
        // (bind variable, null::timestamp, or function returning null).
        // The toFunc identity check above only catches the constant-null
        // singleton. Long.MIN_VALUE folds into the same path: LONG_NULL ==
        // Long.MIN_VALUE is QuestDB's universal timestamp null sentinel.
        if (maxTimestamp == Numbers.LONG_NULL) {
            hasExplicitTo = false;
        } else if (tzRules != null) {
            // TO is local time, and the range filter bounds the rows at its UTC instant.
            maxTimestamp = driver.toUTC(maxTimestamp, tzRules);
        }
    }
}
