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

package io.questdb;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SynchronizedJob;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.LongSupplier;

/**
 * Runs the server-side telemetry cycle on the dedicated telemetry-send worker: reads the
 * instance row and usage rows through {@link TelemetryReader}, and hands them to
 * {@link TelemetryUploader}. Owns both and frees them on close.
 */
public class TelemetrySendJob extends SynchronizedJob implements QuietCloseable {
    private static final int MAX_BACKOFF_SHIFT = 30;
    private static Log LOG = LogFactory.getLog(TelemetrySendJob.class);
    private final MicrosecondClock clock;
    private final TelemetryConfiguration configuration;
    private final ConsoleActivity consoleActivity;
    private final TelemetryReader.InstanceRow currentInstanceRow = new TelemetryReader.InstanceRow();
    private final CairoEngine engine;
    private final TelemetryReader.InstanceRow lastSentInstanceRow = new TelemetryReader.InstanceRow();
    private final LongSupplier monotonicNanos;
    private final TelemetryReader reader;
    private final String releaseType;
    private final Rnd rnd;
    private final TelemetryUploader uploader;
    private int consecutiveFailures;
    private long cursorMicros = Long.MIN_VALUE;
    private boolean hasCursor;
    private boolean hasPreviousCycleFailed;
    private boolean hasSentAddEnt;
    private boolean isClosed;
    private long lastAddEntSentNanos;
    private long lastDeliveryAtLastSync = Long.MIN_VALUE;
    private long nextRunNanos;

    public TelemetrySendJob(
            @NotNull CairoEngine engine,
            @NotNull String releaseType,
            @NotNull TelemetryUploader uploader
    ) {
        this(engine, releaseType, uploader, newSeededRnd(engine.getConfiguration()), null, System::nanoTime);
    }

    @TestOnly
    public TelemetrySendJob(
            @NotNull CairoEngine engine,
            @NotNull String releaseType,
            @NotNull TelemetryUploader uploader,
            @NotNull Rnd rnd,
            @Nullable MillisecondClock circuitBreakerClock,
            @NotNull LongSupplier monotonicNanos
    ) {
        this.engine = engine;
        this.releaseType = releaseType;
        this.uploader = uploader;
        this.rnd = rnd;
        this.configuration = engine.getConfiguration().getTelemetryConfiguration();
        this.clock = engine.getConfiguration().getMicrosecondClock();
        this.consoleActivity = engine.getConsoleActivity();
        this.monotonicNanos = monotonicNanos;
        // the caller keeps ownership of the uploader until this constructor returns
        final long queryTimeoutMillis = configuration.getSendQueryTimeoutMillis();
        this.reader = circuitBreakerClock != null
                ? new TelemetryReader(engine, queryTimeoutMillis, circuitBreakerClock)
                : new TelemetryReader(engine, queryTimeoutMillis);
        this.nextRunNanos = monotonicNanos.getAsLong() + microsToNanos(nextFirstDelayMicros());
    }

    @Override
    public void close() {
        if (isClosed) {
            return;
        }
        isClosed = true;
        Throwable err = Misc.freeBestEffort(null, reader);
        err = Misc.freeBestEffort(err, uploader);
        CairoException.rethrowCleanupFailure(err);
    }

    @Override
    protected boolean runSerially() {
        if (isClosed || engine.isClosing()) {
            return false;
        }
        final long nowNanos = monotonicNanos.getAsLong();
        if (nowNanos - nextRunNanos < 0) {
            return false;
        }
        try {
            runCycle(nowNanos);
        } catch (AssertionError e) {
            throw e;
        } catch (Throwable th) {
            LOG.error().$("unexpected error in telemetry send cycle ").$(th).$();
            failCycle(-1L);
        }
        return true;
    }

    private static long microsToNanos(long micros) {
        if (micros <= 0) {
            return 0L;
        }
        return micros > Long.MAX_VALUE / 1_000L ? Long.MAX_VALUE : micros * 1_000L;
    }

    private static Rnd newSeededRnd(CairoConfiguration configuration) {
        return new Rnd(configuration.getNanosecondClock().getTicks(), configuration.getMicrosecondClock().getTicks());
    }

    private static long nextHourBoundary(long micros) {
        return Micros.floorHH(micros) + Micros.HOUR_MICROS;
    }

    // ends the cycle unless the read succeeded; EMPTY is handled by the caller where it differs
    private boolean endCycleUnlessOk(TelemetryReader.ReadStatus status) {
        switch (status) {
            case OK -> {
                return true;
            }
            case EMPTY, TABLE_UNAVAILABLE -> skipCycle();
            case TIMED_OUT -> failCycle(-1L);
            case CLOSING -> {
                // shutdown, nothing to schedule
            }
        }
        return false;
    }

    private void failCycle(long retryAfterMillis) {
        hasPreviousCycleFailed = true;
        final int shift = Math.min(consecutiveFailures, MAX_BACKOFF_SHIFT);
        consecutiveFailures = Math.min(consecutiveFailures + 1, MAX_BACKOFF_SHIFT);
        final long initialBackoff = configuration.getSendInitialBackoffMicros();
        final long maxBackoff = configuration.getSendMaxBackoffMicros();
        // compares against the shifted cap so that the doubling never overflows
        final long backoffMicros = initialBackoff > (maxBackoff >>> shift) ? maxBackoff : initialBackoff << shift;
        long waitMicros = backoffMicros;
        if (retryAfterMillis >= 0) {
            final long retryAfterMicros = retryAfterMillis > Long.MAX_VALUE / 1_000L ? Long.MAX_VALUE : retryAfterMillis * 1_000L;
            waitMicros = Math.min(maxBackoff, Math.max(backoffMicros, retryAfterMicros));
        }
        nextRunNanos = monotonicNanos.getAsLong() + microsToNanos(waitMicros);
        LOG.debug().$("telemetry send cycle failed [failures=").$(consecutiveFailures).$(", waitMicros=").$(waitMicros).I$();
    }

    private long nextFirstDelayMicros() {
        final long min = configuration.getSendFirstDelayMinMicros();
        return min + rnd.nextLong(configuration.getSendFirstDelayMaxMicros() - min + 1);
    }

    private long nextNormalIntervalMicros() {
        final long jitter = configuration.getSendIntervalJitterMicros();
        return configuration.getSendIntervalMicros() + rnd.nextLong(2 * jitter + 1) - jitter;
    }

    private void runCycle(long nowNanos) {
        try {
            final long nowMicros = clock.getTicks();
            final long deliveryAtCycleStart = consoleActivity.getLastDeliveryMicros();
            if (ConsoleActivity.isWithinWindow(deliveryAtCycleStart, nowMicros, configuration.getSendConsoleWindowMicros())) {
                LOG.debug().$("telemetry send skipped, the web console delivers telemetry").$();
                skipCycle();
                return;
            }

            if (!endCycleUnlessOk(reader.readInstanceConfig(currentInstanceRow))) {
                return;
            }

            final boolean isAddEntDue = !hasSentAddEnt
                    || !currentInstanceRow.equalsRow(lastSentInstanceRow)
                    || nowNanos - lastAddEntSentNanos >= microsToNanos(configuration.getSendHeartbeatIntervalMicros());
            if (isAddEntDue) {
                if (uploader.sendAddEnt(currentInstanceRow, releaseType) != TelemetryUploader.SendResult.OK) {
                    failCycle(uploader.getLastRetryAfterMillis());
                    return;
                }
                // kept even when a later step of this cycle fails
                hasSentAddEnt = true;
                lastSentInstanceRow.copyFrom(currentInstanceRow);
                lastAddEntSentNanos = nowNanos;
            }

            if (!configuration.getEnabled()) {
                succeedCycle();
                return;
            }

            boolean cycleHasCursor = hasCursor;
            long cycleCursorMicros = cursorMicros;
            if (!hasCursor || deliveryAtCycleStart != lastDeliveryAtLastSync || hasPreviousCycleFailed) {
                if (uploader.sendConfig(currentInstanceRow) != TelemetryUploader.SendResult.OK) {
                    failCycle(uploader.getLastRetryAfterMillis());
                    return;
                }
                cycleHasCursor = uploader.hasParsedCursor();
                cycleCursorMicros = cycleHasCursor ? nextHourBoundary(uploader.getParsedCursorMicros()) : Long.MIN_VALUE;
            }

            final long upperBoundMicros = Micros.floorHH(nowMicros);
            uploader.beginAddBody(currentInstanceRow);
            final long bindCursor = cycleHasCursor ? cycleCursorMicros : Long.MIN_VALUE + 1L;
            final TelemetryReader.ReadStatus usageStatus = reader.readUsageRows(bindCursor, upperBoundMicros, uploader.getUsageRowSink());
            if (usageStatus == TelemetryReader.ReadStatus.EMPTY) {
                hasCursor = cycleHasCursor;
                cursorMicros = cycleCursorMicros;
                lastDeliveryAtLastSync = deliveryAtCycleStart;
                succeedCycle();
                return;
            }
            if (!endCycleUnlessOk(usageStatus)) {
                return;
            }

            final long oversizedHour = uploader.getOversizedHourMicros();
            if (oversizedHour != Long.MIN_VALUE) {
                // The lookahead contains the oldest rows. Reread only this hour from the end,
                // reserving space for its WAL summaries. Never trim a multi-hour backlog.
                final int rawLimit = uploader.getRawRowBudget();
                uploader.beginAddBody(currentInstanceRow);
                if (!endCycleUnlessOk(reader.readUsageRows(oversizedHour, oversizedHour + Micros.HOUR_MICROS, -rawLimit, uploader.getUsageRowSink()))) {
                    return;
                }
                if (!uploader.isFullBatch()) {
                    // The source changed between reads. Do not advance on a short or oversized reread.
                    failCycle(-1L);
                    return;
                }
                LOG.debug().$("capped oversized telemetry hour [hour=").$(oversizedHour).$(", rawRows=").$(rawLimit).I$();
            }
            if (!uploader.finishAddBody(currentInstanceRow)) {
                LOG.debug().$("oldest telemetry hour exceeds the request body cap").$();
                failCycle(-1L);
                return;
            }
            if (uploader.sendPreparedAdd() != TelemetryUploader.SendResult.OK) {
                failCycle(uploader.getLastRetryAfterMillis());
                return;
            }
            hasCursor = true;
            cursorMicros = uploader.getBatchEndMicros();
            lastDeliveryAtLastSync = deliveryAtCycleStart;
            // A capped read cannot see beyond that hour. Check for later closed hours on the next tick.
            final boolean checkBacklog = uploader.hasMoreUsage() || (oversizedHour != Long.MIN_VALUE && cursorMicros < upperBoundMicros);
            succeedCycle(checkBacklog ? Micros.MINUTE_MICROS : nextNormalIntervalMicros());
        } finally {
            reader.closeCursors();
            uploader.disconnect();
        }
    }

    private void skipCycle() {
        nextRunNanos = monotonicNanos.getAsLong() + microsToNanos(nextNormalIntervalMicros());
    }

    private void succeedCycle() {
        succeedCycle(nextNormalIntervalMicros());
    }

    private void succeedCycle(long delayMicros) {
        consecutiveFailures = 0;
        hasPreviousCycleFailed = false;
        nextRunNanos = monotonicNanos.getAsLong() + microsToNanos(delayMicros);
    }
}
