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

package io.questdb.cairo.sql;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.network.NetworkFacade;
import io.questdb.std.Mutable;
import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicBoolean;

public class NetworkSqlExecutionCircuitBreaker implements SqlExecutionCircuitBreaker, Closeable, Mutable {
    private final CancellationBinding cancellationBinding = new CancellationBinding();
    private final MillisecondClock clock;
    private final SqlExecutionCircuitBreakerConfiguration configuration;
    private final long connectionCheckThrottle;
    private final @Nullable CooperativePoller cooperativePoller;
    private final long defaultMaxTime;
    private final CairoEngine engine;
    private final NetworkFacade nf;
    private final int throttle;
    private long fd = -1;
    private boolean isClosed;
    // Wall-clock time (millis) of the last heavy connection probe; gates the throttled probes in
    // statefulThrowExceptionIfTrippedTimeThrottled(), checkIfTripped() and getState(long, long).
    // Written without synchronization: consults of a shared instance must never be concurrent - the
    // thread currently driving the connection owns it (dispatcher handoffs between requests are
    // sequential); worker threads operate on per-worker wrapper copies.
    private long lastConnectionCheckTime;
    private volatile long powerUpTime = Long.MAX_VALUE;
    private int secret;
    private int testCount;
    private long timeout;
    // the breaker whose timer, timeout and clock the timeout checks read: this one, or the one a copy follows, see
    // followTimer()
    private NetworkSqlExecutionCircuitBreaker timer = this;

    public NetworkSqlExecutionCircuitBreaker(CairoEngine engine, @NotNull SqlExecutionCircuitBreakerConfiguration configuration) {
        this.configuration = configuration;
        this.nf = configuration.getNetworkFacade();
        this.throttle = configuration.getCircuitBreakerThrottle();
        this.connectionCheckThrottle = configuration.getCircuitBreakerConnectionCheckThrottle();
        this.clock = configuration.getClock();
        this.cooperativePoller = CooperativePoller.newInstance(engine);
        long timeout = configuration.getQueryTimeout();
        if (timeout > 0) {
            this.timeout = timeout;
        } else if (timeout == TIMEOUT_FAIL_ON_FIRST_CHECK) {
            this.timeout = -100;
        } else {
            this.timeout = Long.MAX_VALUE;
        }
        this.defaultMaxTime = this.timeout;
        this.engine = engine;
    }

    @Override
    public synchronized void cancel() {
        powerUpTime = Long.MIN_VALUE;
        cancellationBinding.cancel();
    }

    @Override
    public synchronized void clearCancelledFlag(AtomicBoolean expected) {
        cancellationBinding.clear(expected);
    }

    @Override
    public synchronized void clearCancelledFlag(AtomicBoolean expected, long expectedGeneration) {
        cancellationBinding.clear(expected, expectedGeneration);
    }

    @Override
    public void copyCancelledFlagTo(CancellationBinding target) {
        cancellationBinding.copyTo(target);
    }

    @Override
    public boolean checkIfTripped() {
        final NetworkSqlExecutionCircuitBreaker active = activeTimer();
        final long now = active.clock.getTicks();
        if (isTimedOut(now, active.powerUpTime, active.timeout)) {
            return true;
        }
        if (isCancelled() || isSourceCancelled() || cancellationBinding.isCancelled() || engine.isClosing()) {
            return true;
        }
        return testConnectionTimeThrottled(now, fd);
    }

    @Override
    public boolean checkIfTrippedNoThrottle() {
        final NetworkSqlExecutionCircuitBreaker active = activeTimer();
        final long now = active.clock.getTicks();
        if (isTimedOut(now, active.powerUpTime, active.timeout)) {
            return true;
        }
        if (isCancelled() || isSourceCancelled() || cancellationBinding.isCancelled() || engine.isClosing()) {
            return true;
        }
        lastConnectionCheckTime = now;
        return testConnection(fd);
    }

    @Override
    public boolean checkIfTrippedOrYield() {
        final boolean isTripped = checkIfTripped();
        if (!isTripped) {
            cooperativePoll();
        }
        return isTripped;
    }

    public void clear() {
        timer = this;
        secret = -1;
        powerUpTime = Long.MAX_VALUE;
        testCount = 0;
        lastConnectionCheckTime = 0;
        fd = -1;
        timeout = defaultMaxTime;
        resetCooperativePoll();
    }

    public void clearCancelSentinel() {
        // Drop a cancel left by a prior, finished query so it cannot trip the next one on this reused
        // breaker. Guarded per-query resets cannot clear it (isTimerSet() reports MIN_VALUE as "set").
        if (isCancelled()) {
            unsetTimer();
        }
    }

    @Override
    public void close() {
        isClosed = true;
        fd = -1;
    }

    /**
     * Has the timeout checks of this breaker read the timer of {@code source}, as its protocol resets it, with the
     * timeout and the clock of {@code source}, in place of its own, while this breaker keeps its own cancellation and
     * connection checks: a copy that checks a query under the query's own cancellation, on behalf of the connection
     * whose breaker {@code source} is, times out when the connection's checks of the query would. A null
     * {@code source} returns the checks to this breaker's own timer.
     */
    public void followTimer(@Nullable NetworkSqlExecutionCircuitBreaker source) {
        timer = source != null ? source.timer : this;
    }

    @Override
    public AtomicBoolean getCancelledFlag() {
        return cancellationBinding.getFlag();
    }

    public long getDefaultMaxTime() {
        return defaultMaxTime;
    }

    @Override
    public long getFd() {
        return fd;
    }

    @Override
    public long getRemainingTimeoutMillis() {
        final NetworkSqlExecutionCircuitBreaker active = activeTimer();
        final long start = active.powerUpTime;
        if (active.timeout == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        if (isCancelled() || isSourceCancelled() || active.timeout == TIMEOUT_FAIL_ON_FIRST_CHECK || active.timeout < 0) {
            return 0;
        }
        if (start == Long.MIN_VALUE || start == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        final long elapsed = Math.max(0, active.clock.getTicks() - start);
        return Math.max(0, active.timeout - elapsed);
    }

    public int getSecret() {
        return secret;
    }

    @Override
    public int getState() {
        final NetworkSqlExecutionCircuitBreaker active = activeTimer();
        return getState(active.powerUpTime, fd, active);
    }

    @Override
    public int getState(long millis, long fd) {
        return getState(millis, fd, activeTimer());
    }

    private int getState(long millis, long fd, NetworkSqlExecutionCircuitBreaker active) {
        // A cancelled breaker carries the powerUpTime == MIN_VALUE sentinel, which the overflow-safe
        // timeout predicate below would otherwise report as STATE_TIMEOUT. Classify it as cancelled so
        // callers reading getState() see an honest reason.
        if (isCancelled() || isSourceCancelled()) {
            return STATE_CANCELLED;
        }
        final long now = active.clock.getTicks();
        if (isTimedOut(now, millis, active.timeout)) {
            return STATE_TIMEOUT;
        }
        if (cancellationBinding.isCancelled() || engine.isClosing()) {
            return STATE_CANCELLED;
        }
        if (testConnectionTimeThrottled(now, fd)) {
            return STATE_BROKEN_CONNECTION;
        }
        return STATE_OK;
    }

    @Override
    public int getStateOrYield() {
        final int state = getState();
        if (state == STATE_OK) {
            cooperativePoll();
        }
        return state;
    }

    @Override
    public int getStateOrYield(long millis, long fd) {
        final int state = getState(millis, fd);
        if (state == STATE_OK) {
            cooperativePoll();
        }
        return state;
    }

    @Override
    public long getTimeout() {
        return timer.timeout;
    }

    public boolean isCancelled() {
        return powerUpTime == Long.MIN_VALUE;
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public boolean isTimerSet() {
        final long start = activeTimer().powerUpTime;
        return isCancelled() || isSourceCancelled() || (start != Long.MIN_VALUE && start < Long.MAX_VALUE);
    }

    public NetworkSqlExecutionCircuitBreaker of(long fd) {
        assert !isClosed;
        testCount = 0;
        if (this.fd != fd) {
            lastConnectionCheckTime = 0;
        }
        this.fd = fd;
        return this;
    }

    // Re-arms the timeout timer without zeroing the connection-check window. Used by
    // SqlExecutionCircuitBreakerWrapper.init(), which runs once per reduce task: the full
    // resetTimer() would let the first probe after every task bypass the throttle.
    public void rearmTimer() {
        powerUpTime = clock.getTicks();
        testCount = 0;
    }

    public void resetMaxTimeToDefault() {
        this.timeout = defaultMaxTime;
    }

    @Override
    public void resetTimer() {
        powerUpTime = clock.getTicks();
        // Start a fresh throttle window for the new query, so the next breaker consultation performs a
        // real check. Without this, a single-shot check (open/build/pre-dispatch over an empty base)
        // could fall in the middle of a throttle window and never test cancellation/timeout.
        testCount = 0;
        // Force a prompt connection probe at the start of the new query (lastConnectionCheckTime=0 makes
        // the first time-throttled check fall outside any window for a real wall-clock).
        lastConnectionCheckTime = 0;
        resetCooperativePoll();
    }

    @Override
    public synchronized void setCancelledFlag(AtomicBoolean cancelledFlag) {
        cancellationBinding.set(cancelledFlag);
    }

    @Override
    public synchronized void setCancelledFlag(CancellationBinding source) {
        source.copyTo(cancellationBinding);
    }

    @Override
    public synchronized void setCancelledFlag(AtomicBoolean cancelledFlag, long generation) {
        cancellationBinding.set(cancelledFlag, generation);
    }

    public void setSecret(int secret) {
        this.secret = secret;
    }

    public void setTimeout(long timeout) {
        this.timeout = timeout;
    }

    @Override
    public void statefulThrowExceptionIfTripped() {
        // Always perform a real check on the first call after a reset (testCount == 0), so empty/instant
        // queries that consult the breaker only a handful of times (single-shot open/build/pre-dispatch
        // checks over an empty base) still observe a tripped breaker. Otherwise test once per throttle
        // window to keep hot per-row/per-frame loops cheap.
        if (testCount == 0 || testCount >= throttle) {
            statefulThrowExceptionIfTrippedNoThrottle(); // performs the real test and resets testCount to 0
        }
        testCount++;
    }

    @Override
    public void statefulThrowExceptionIfTrippedNoThrottleOrYield() {
        statefulThrowExceptionIfTrippedNoThrottle();
        cooperativePoll();
    }

    @Override
    public void statefulThrowExceptionIfTrippedOrYield() {
        final int count = testCount;
        statefulThrowExceptionIfTripped();
        if (cooperativePoller != null) {
            cooperativePoller.pollStateful(count, throttle);
        }
    }

    @Override
    public void statefulThrowExceptionIfTrippedNoThrottle() {
        final NetworkSqlExecutionCircuitBreaker active = activeTimer();
        final long now = active.clock.getTicks();
        testCount = 0;
        testTimeout(now, active);
        testCancelled();
        lastConnectionCheckTime = now;
        if (testConnection(fd)) {
            throw CairoException.queryDisconnected(fd);
        }
    }

    @Override
    public void statefulThrowExceptionIfTrippedTimeThrottled() {
        final NetworkSqlExecutionCircuitBreaker active = activeTimer();
        final long now = active.clock.getTicks();
        // Cancellation and timeout are cheap (no syscall) and must run every call so the query stays
        // promptly cancellable even at a per-frame, nested-loop-re-scanned call site.
        testTimeout(now, active);
        testCancelled();
        // Throttle only the heavy connection probe (a hangup-poll syscall) by elapsed wall-clock time.
        // The state lives on this breaker, which the execution context shares across every cursor in the
        // query, so the probe fires at most once per window for the whole query - a big CROSS JOIN small
        // that re-scans the slave once per master row can no longer turn into one syscall per master row.
        if (testConnectionTimeThrottled(now, fd)) {
            throw CairoException.queryDisconnected(fd);
        }
    }

    @Override
    public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
        statefulThrowExceptionIfTrippedTimeThrottled();
        cooperativePoll();
    }

    @Override
    public void unsetTimer() {
        powerUpTime = Long.MAX_VALUE;
    }

    private void cooperativePoll() {
        if (cooperativePoller != null) {
            cooperativePoller.poll();
        }
    }

    private void resetCooperativePoll() {
        if (cooperativePoller != null) {
            cooperativePoller.reset();
        }
    }

    private void testCancelled() {
        // isCancelled() (the powerUpTime == MIN_VALUE sentinel) must come first: cancel() sets the
        // sentinel unconditionally but only flips cancelledFlag when it is already attached. A cancel
        // that races QueryRegistry.register() before it binds the per-query flag leaves only the
        // sentinel, and testTimeout()'s now - MIN_VALUE arithmetic overflows without tripping, so this
        // is the single place that reliably turns such a cancel into a thrown queryCancelled().
        if (isCancelled() || isSourceCancelled() || cancellationBinding.isCancelled() || engine.isClosing()) {
            throw CairoException.queryCancelled(fd);
        }
    }

    // Falls back to this follower's own armed timer when the followed source has no timer set
    // (powerUpTime == Long.MAX_VALUE), while still following the source for cancellation sentinels
    // and once the source arms its timer.
    private NetworkSqlExecutionCircuitBreaker activeTimer() {
        return timer.powerUpTime == Long.MAX_VALUE ? this : timer;
    }

    // A follower without its own per-query cancellation binding (such as a compile-time PIVOT IN
    // subquery running before QueryRegistry registration) shares the connection breaker's cancel
    // sentinel; a follower with an explicit binding ignores the connection's sentinel.
    private boolean isSourceCancelled() {
        return timer != this && cancellationBinding.getFlag() == null && timer.powerUpTime == Long.MIN_VALUE;
    }

    private boolean testConnectionTimeThrottled(long now, long fd) {
        if (now - lastConnectionCheckTime >= connectionCheckThrottle) {
            lastConnectionCheckTime = now;
            return testConnection(fd);
        }
        return false;
    }

    private static boolean isTimedOut(long now, long start, long timeout) {
        if (start == Long.MIN_VALUE || start == Long.MAX_VALUE || timeout == Long.MAX_VALUE) {
            return false;
        }
        if (timeout == TIMEOUT_FAIL_ON_FIRST_CHECK) {
            return true;
        }
        if (now >= start) {
            final long elapsed = now - start;
            // Negative elapsed means signed overflow (true elapsed > Long.MAX_VALUE > timeout).
            return elapsed < 0 || elapsed > timeout;
        }
        if (timeout >= 0) {
            return false;
        }
        // now < start and Long.MIN_VALUE < timeout < 0: true elapsed -(start - now) > timeout iff (start - now) < -timeout.
        final long skew = start - now;
        return skew > 0 && skew < -timeout;
    }

    private void testTimeout(long now, NetworkSqlExecutionCircuitBreaker active) {
        final long start = active.powerUpTime;
        if (isTimedOut(now, start, active.timeout)) {
            if (isCancelled()) {
                throw CairoException.queryCancelled(fd);
            } else {
                throw CairoException.queryTimedOut(fd, now - start, active.timeout);
            }
        }
    }

    protected boolean testConnection(long fd) {
        if (fd == -1 || !configuration.checkConnection()) {
            return false;
        }
        return nf.testConnection(fd, 0, 0);
    }
}
