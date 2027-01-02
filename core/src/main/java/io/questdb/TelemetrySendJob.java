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
import io.questdb.mp.Job;
import io.questdb.network.Net;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import org.jetbrains.annotations.NotNull;

import java.util.function.BooleanSupplier;

public class TelemetrySendJob implements Job, QuietCloseable {
    protected static final long DNS_PENDING = TelemetryDnsHelper.PENDING;
    protected static final long DNS_UNRESOLVED = TelemetryDnsHelper.UNRESOLVED;

    private static final long DEFAULT_DNS_TIMEOUT_NANOS = 10_000L * 1_000_000L;
    private static final Log LOG = LogFactory.getLog(TelemetrySendJob.class);
    private static final int MAX_BACKOFF_SHIFT = 30;

    private final MicrosecondClock clock;
    private final TelemetryCodec codec;
    private final TelemetryConfiguration configuration;
    private final ConsoleActivity consoleActivity;
    private final TelemetryReader.InstanceRow currentInstanceRow = new TelemetryReader.InstanceRow();
    private final TelemetryDnsHelper dns;
    private final TelemetryEndpoint endpoint;
    private final CairoEngine engine;
    private final TelemetryReader.InstanceRow lastSentInstanceRow = new TelemetryReader.InstanceRow();
    private final NanosecondClock nanoClock;
    private final TelemetryReader reader;
    private final String releaseType;
    private final Rnd rnd;
    private final BooleanSupplier stopCheck = this::isStopping;
    private final TelemetryUploader uploader;
    private @NotNull WorkerContext activeWorkerContext = Job.RUNNING_STATUS;
    private int consecutiveFailures;
    private long cursorMicros = Long.MIN_VALUE;
    private boolean hasCursor;
    private boolean hasPreviousCycleFailed;
    private boolean hasSentAddEnt;
    private boolean isFirstDelayScheduled;
    private long lastAddEntSentNanos;
    private long lastDeliveryAtLastSync = Long.MIN_VALUE;
    private long nextRunNanos;

    public TelemetrySendJob(
            @NotNull CairoEngine engine,
            @NotNull TelemetryEndpoint endpoint,
            @NotNull String releaseType
    ) {
        this(engine, endpoint, releaseType, engine.getConfiguration().getTelemetryConfiguration());
    }

    public TelemetrySendJob(
            @NotNull CairoEngine engine,
            @NotNull TelemetryEndpoint endpoint,
            @NotNull String releaseType,
            @NotNull TelemetryConfiguration configuration
    ) {
        this.engine = engine;
        this.endpoint = endpoint;
        this.releaseType = releaseType;
        this.configuration = configuration;
        final CairoConfiguration cairoConfig = engine.getConfiguration();
        this.clock = cairoConfig.getMicrosecondClock();
        this.nanoClock = cairoConfig.getNanosecondClock();
        this.consoleActivity = engine.getConsoleActivity();
        this.rnd = new Rnd(nanoClock.getTicks(), clock.getTicks());
        final CharSequence swVersion = cairoConfig.getBuildInformation().getSwVersion();
        TelemetryDnsHelper dns = null;
        TelemetryReader reader = null;
        TelemetryCodec codec = null;
        TelemetryUploader uploader = null;
        try {
            dns = new TelemetryDnsHelper(endpoint.getHost(), endpoint.getPort());
            reader = new TelemetryReader(engine, configuration.getSendQueryTimeoutMillis());
            codec = new TelemetryCodec(configuration.getSendMaxRequestBodyBytes());
            uploader = new TelemetryUploader(endpoint, configuration, swVersion != null ? swVersion : "", stopCheck);
        } catch (Throwable th) {
            Throwable cleanup = Misc.freeBestEffort(th, uploader);
            cleanup = Misc.freeBestEffort(cleanup, codec);
            cleanup = Misc.freeBestEffort(cleanup, reader);
            Misc.freeBestEffort(cleanup, dns);
            throw th;
        }
        this.dns = dns;
        this.reader = reader;
        this.codec = codec;
        this.uploader = uploader;
    }

    @Override
    public void close() {
        if (isFirstDelayScheduled) {
            LOG.info().$("telemetry sender stopped").$();
        }
        Throwable failure = Misc.freeBestEffort(null, uploader);
        failure = Misc.freeBestEffort(failure, reader);
        failure = Misc.freeBestEffort(failure, codec);
        failure = Misc.freeBestEffort(failure, dns);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public boolean run(@NotNull WorkerContext workerContext) {
        if (isStopping(workerContext)) {
            return false;
        }
        final long nowNanos = nanoClock.getTicks();
        if (!isFirstDelayScheduled) {
            isFirstDelayScheduled = true;
            final long firstDelayMicros = nextFirstDelayMicros();
            nextRunNanos = nowNanos + microsToNanos(firstDelayMicros);
            final String host = endpoint.getHost();
            final boolean isHeartbeatOnly = !configuration.getEnabled();
            LOG.info().$("telemetry sender started [host=").$safe(host)
                    .$(", heartbeatOnly=").$(isHeartbeatOnly)
                    .$(", firstRunInSec=").$(firstDelayMicros / Micros.SECOND_MICROS)
                    .I$();
        }
        if (nowNanos - nextRunNanos < 0L) {
            return false;
        }
        try {
            final long nowMicros = clock.getTicks();
            final long deliveryAtCycleStart = consoleActivity.getLastDeliveryMicros();
            if (ConsoleActivity.isWithinWindow(deliveryAtCycleStart, nowMicros, configuration.getSendConsoleWindowMicros())) {
                skipCycle();
                return false;
            }
            runCycle(nowNanos, nowMicros, deliveryAtCycleStart, workerContext);
        } catch (AssertionError e) {
            throw e;
        } catch (Throwable th) {
            if (!isStopping(workerContext)) {
                LOG.debug().$("telemetry send cycle failed [error=").$(th).I$();
                failCycle(-1L);
            }
        }
        return false;
    }

    private static long microsToNanos(long micros) {
        if (micros <= 0L) {
            return 0L;
        }
        return micros > Long.MAX_VALUE / 1_000L ? Long.MAX_VALUE : micros * 1_000L;
    }

    private static long nextHourBoundary(long micros) {
        return Micros.floorHH(micros) + Micros.HOUR_MICROS;
    }

    private long dnsTimeoutNanos() {
        final int millis = configuration.getSendConnectTimeoutMillis();
        return millis < 0 ? DEFAULT_DNS_TIMEOUT_NANOS : millis * 1_000_000L;
    }

    private boolean endCycleUnlessOk(TelemetryReader.ReadStatus status) {
        switch (status) {
            case OK -> {
                return true;
            }
            case EMPTY, TABLE_UNAVAILABLE -> skipCycle();
            case TIMED_OUT -> failCycle(-1L);
            case CLOSING -> {
            }
        }
        return false;
    }

    private void failCycle(long retryAfterMillis) {
        hasPreviousCycleFailed = true;
        final int shift = Math.min(consecutiveFailures, MAX_BACKOFF_SHIFT);
        consecutiveFailures = Math.min(consecutiveFailures + 1, MAX_BACKOFF_SHIFT);
        final long initialBackoff = Math.max(0L, configuration.getSendInitialBackoffMicros());
        final long maxBackoff = Math.max(initialBackoff, configuration.getSendMaxBackoffMicros());
        final long backoffMicros = initialBackoff > (maxBackoff >>> shift) ? maxBackoff : initialBackoff << shift;
        long waitMicros = backoffMicros;
        if (retryAfterMillis >= 0L) {
            final long retryAfterMicros = retryAfterMillis > Long.MAX_VALUE / 1_000L ? Long.MAX_VALUE : retryAfterMillis * 1_000L;
            waitMicros = Math.min(maxBackoff, Math.max(backoffMicros, retryAfterMicros));
        }
        nextRunNanos = nanoClock.getTicks() + microsToNanos(waitMicros);
        LOG.debug().$("telemetry send failed, backing off [consecutiveFailures=").$(consecutiveFailures)
                .$(", waitSec=").$(waitMicros / Micros.SECOND_MICROS)
                .I$();
    }

    private boolean isConfigSyncNeeded(long deliveryAtCycleStart) {
        return !hasCursor || deliveryAtCycleStart != lastDeliveryAtLastSync || hasPreviousCycleFailed;
    }

    private boolean isHeartbeatDue(long nowNanos, boolean isInstanceChanged) {
        return !hasSentAddEnt
                || isInstanceChanged
                || nowNanos - lastAddEntSentNanos >= microsToNanos(configuration.getSendHeartbeatIntervalMicros());
    }

    private boolean isStopping() {
        return isStopping(activeWorkerContext);
    }

    private boolean isStopping(@NotNull WorkerContext workerContext) {
        return workerContext.isTerminating() || engine.isClosing();
    }

    private long nextFirstDelayMicros() {
        final long min = Math.max(0L, configuration.getSendFirstDelayMinMicros());
        final long max = Math.max(min, configuration.getSendFirstDelayMaxMicros());
        final long span = max - min;
        if (span <= 0L) {
            return min;
        }
        final long bound = span == Long.MAX_VALUE ? Long.MAX_VALUE : span + 1L;
        return min + rnd.nextLong(bound);
    }

    private long nextNormalIntervalMicros() {
        final long base = Math.max(0L, configuration.getSendIntervalMicros());
        final long jitter = Math.max(0L, configuration.getSendIntervalJitterMicros());
        if (jitter == 0L) {
            return base;
        }
        final long halfMax = (Long.MAX_VALUE - 1L) / 2L;
        final long safeJitter = Math.min(jitter, halfMax);
        final long delta = rnd.nextLong(2L * safeJitter + 1L) - safeJitter;
        final long interval = base + delta;
        return interval < 0L ? 0L : interval;
    }

    private long resolveCycleAddress(long currentAddrInfo, @NotNull WorkerContext workerContext) {
        if (currentAddrInfo != 0L) {
            return currentAddrInfo;
        }
        final long resolved = resolveHost(dnsTimeoutNanos(), workerContext);
        if (resolved == DNS_PENDING) {
            if (!isStopping(workerContext)) {
                failCycle(-1L);
            }
            return 0L;
        }
        if (resolved == DNS_UNRESOLVED || resolved == 0L) {
            failCycle(-1L);
            return 0L;
        }
        return resolved;
    }

    private void skipCycle() {
        nextRunNanos = nanoClock.getTicks() + microsToNanos(nextNormalIntervalMicros());
    }

    private void succeedCycle() {
        consecutiveFailures = 0;
        hasPreviousCycleFailed = false;
        nextRunNanos = nanoClock.getTicks() + microsToNanos(nextNormalIntervalMicros());
    }

    private void updateSyncCursor(boolean hasCursor, long cursorMicros, long deliveryAtCycleStart) {
        this.hasCursor = hasCursor;
        this.cursorMicros = cursorMicros;
        this.lastDeliveryAtLastSync = deliveryAtCycleStart;
    }

    protected long resolveHost(long timeoutNanos, @NotNull WorkerContext workerContext) {
        final WorkerContext prev = activeWorkerContext;
        activeWorkerContext = workerContext;
        try {
            return dns.resolve(timeoutNanos, stopCheck);
        } finally {
            activeWorkerContext = prev;
        }
    }

    protected void runCycle(
            long nowNanos,
            long nowMicros,
            long deliveryAtCycleStart,
            @NotNull WorkerContext workerContext
    ) {
        if (!endCycleUnlessOk(reader.readInstanceConfig(currentInstanceRow, workerContext))) {
            return;
        }
        final WorkerContext prevWorkerContext = activeWorkerContext;
        activeWorkerContext = workerContext;
        long addrInfo = 0L;
        try {
            if (isHeartbeatDue(nowNanos, !currentInstanceRow.equalsRow(lastSentInstanceRow))) {
                if (!codec.encodeAddEnt(currentInstanceRow, releaseType)) {
                    failCycle(-1L);
                    return;
                }
                addrInfo = resolveCycleAddress(addrInfo, workerContext);
                if (addrInfo == 0L) {
                    return;
                }
                final TelemetryUploader.SendResult addEntResult = uploader.sendAddEnt(addrInfo, codec.getBody());
                if (addEntResult != TelemetryUploader.SendResult.OK) {
                    if (addEntResult == TelemetryUploader.SendResult.FAILED) {
                        failCycle(uploader.getLastRetryAfterMillis());
                    }
                    return;
                }
                lastSentInstanceRow.copyFrom(currentInstanceRow);
                hasSentAddEnt = true;
                lastAddEntSentNanos = nowNanos;
                if (isStopping(workerContext)) {
                    return;
                }
            }

            if (!configuration.getEnabled()) {
                succeedCycle();
                return;
            }

            boolean hasCycleCursor = hasCursor;
            long cycleCursorMicros = cursorMicros;
            if (isConfigSyncNeeded(deliveryAtCycleStart)) {
                if (!codec.encodeConfig(currentInstanceRow)) {
                    failCycle(-1L);
                    return;
                }
                addrInfo = resolveCycleAddress(addrInfo, workerContext);
                if (addrInfo == 0L) {
                    return;
                }
                final TelemetryUploader.SendResult configResult = uploader.sendConfig(addrInfo, codec.getBody());
                if (configResult != TelemetryUploader.SendResult.OK) {
                    if (configResult == TelemetryUploader.SendResult.FAILED) {
                        failCycle(uploader.getLastRetryAfterMillis());
                    }
                    return;
                }
                if (!codec.parseConfigReply(uploader.getReplyBody())) {
                    failCycle(-1L);
                    return;
                }
                hasCycleCursor = codec.hasParsedCursor();
                cycleCursorMicros = hasCycleCursor ? nextHourBoundary(codec.getParsedCursorMicros()) : Long.MIN_VALUE;
                if (isStopping(workerContext)) {
                    return;
                }
            }

            final long upperBoundMicros = Micros.floorHH(nowMicros);
            final long bindCursor = hasCycleCursor ? cycleCursorMicros : Long.MIN_VALUE + 1L;
            codec.beginAddBody();
            final TelemetryReader.ReadStatus usageStatus = reader.readUsageRows(
                    bindCursor,
                    upperBoundMicros,
                    codec.getUsageRowSink(),
                    workerContext
            );
            if (usageStatus == TelemetryReader.ReadStatus.EMPTY) {
                updateSyncCursor(hasCycleCursor, cycleCursorMicros, deliveryAtCycleStart);
                succeedCycle();
                return;
            }
            if (!endCycleUnlessOk(usageStatus)) {
                return;
            }
            if (!codec.finishAddBody(currentInstanceRow)) {
                failCycle(-1L);
                return;
            }
            if (isStopping(workerContext)) {
                return;
            }
            addrInfo = resolveCycleAddress(addrInfo, workerContext);
            if (addrInfo == 0L) {
                return;
            }
            final TelemetryUploader.SendResult addResult = uploader.sendAdd(addrInfo, codec.getBody());
            if (addResult != TelemetryUploader.SendResult.OK) {
                if (addResult == TelemetryUploader.SendResult.FAILED) {
                    failCycle(uploader.getLastRetryAfterMillis());
                }
                return;
            }
            updateSyncCursor(true, upperBoundMicros, deliveryAtCycleStart);
            succeedCycle();
        } finally {
            activeWorkerContext = prevWorkerContext;
            try {
                uploader.disconnect();
            } finally {
                try {
                    codec.resetCapacity();
                } finally {
                    if (addrInfo != 0L) {
                        Net.freeAddrInfo(addrInfo);
                    }
                }
            }
        }
    }
}
