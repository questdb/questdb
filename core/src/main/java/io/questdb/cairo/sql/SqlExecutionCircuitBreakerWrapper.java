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
import io.questdb.mp.continuation.CancellationBinding;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicBoolean;

// This wrapper itself does not provide thread-safety, and that is ok because worker threads own the
// jobs/contexts which hold SqlExecutionCircuitBreakerWrapper objects.
// However, the `delegate` circuit breaker instance referenced by the wrapper has to be thread-safe
// if it is used by multiple threads (i.e. set as a delegate in multiple wrappers at the same time).
public class SqlExecutionCircuitBreakerWrapper implements SqlExecutionCircuitBreaker, Closeable {
    private final @Nullable AtomicBooleanCircuitBreaker atomicBooleanCircuitBreaker;
    private final CancellationBinding cancellationBinding = new CancellationBinding();
    private SqlExecutionCircuitBreaker delegate;
    private NetworkSqlExecutionCircuitBreaker networkSqlExecutionCircuitBreaker;

    public SqlExecutionCircuitBreakerWrapper(CairoEngine engine, @NotNull SqlExecutionCircuitBreakerConfiguration configuration) {
        atomicBooleanCircuitBreaker = engine.isSqlExecutionCooperativePollingEnabled()
                ? new AtomicBooleanCircuitBreaker(engine, configuration.getCircuitBreakerThrottle())
                : null;
        networkSqlExecutionCircuitBreaker = new NetworkSqlExecutionCircuitBreaker(engine, configuration);
    }

    @Override
    public void cancel() {
        delegate.cancel();
    }

    @Override
    public boolean checkIfTripped() {
        return delegate.checkIfTripped();
    }

    @Override
    public boolean checkIfTrippedNoThrottle() {
        return delegate.checkIfTrippedNoThrottle();
    }

    @Override
    public boolean checkIfTrippedOrYield() {
        return delegate.checkIfTrippedOrYield();
    }

    public void clear() {
        if (atomicBooleanCircuitBreaker != null && delegate == atomicBooleanCircuitBreaker) {
            atomicBooleanCircuitBreaker.setCancelledFlag((AtomicBoolean) null);
        }
        networkSqlExecutionCircuitBreaker.followTimer(null);
        networkSqlExecutionCircuitBreaker.setCancelledFlag((AtomicBoolean) null);
        delegate = networkSqlExecutionCircuitBreaker;
    }

    @Override
    public void clearCancelledFlag(AtomicBoolean expected) {
        delegate.clearCancelledFlag(expected);
    }

    @Override
    public void clearCancelledFlag(AtomicBoolean expected, long expectedGeneration) {
        delegate.clearCancelledFlag(expected, expectedGeneration);
    }

    @Override
    public void close() {
        networkSqlExecutionCircuitBreaker = Misc.free(networkSqlExecutionCircuitBreaker);
        delegate = null;
    }

    @Override
    public void copyCancelledFlagTo(CancellationBinding target) {
        delegate.copyCancelledFlagTo(target);
    }

    @Override
    public AtomicBoolean getCancelledFlag() {
        return delegate.getCancelledFlag();
    }

    @TestOnly
    public SqlExecutionCircuitBreaker getDelegate() {
        return delegate;
    }

    @Override
    public long getFd() {
        return delegate.getFd();
    }

    @Override
    public long getRemainingTimeoutMillis() {
        return delegate.getRemainingTimeoutMillis();
    }

    @Override
    public int getState() {
        return delegate.getState();
    }

    @Override
    public int getState(long millis, long fd) {
        return delegate.getState(millis, fd);
    }

    @Override
    public int getStateOrYield() {
        return delegate.getStateOrYield();
    }

    @Override
    public int getStateOrYield(long millis, long fd) {
        return delegate.getStateOrYield(millis, fd);
    }

    @Override
    public long getTimeout() {
        return delegate.getTimeout();
    }

    @TestOnly
    public boolean hasLocalAtomicCircuitBreaker() {
        return atomicBooleanCircuitBreaker != null;
    }

    public void init(SqlExecutionCircuitBreakerWrapper wrapper) {
        init(wrapper.delegate);
    }

    public void init(SqlExecutionCircuitBreaker executionContextCircuitBreaker) {
        while (executionContextCircuitBreaker instanceof SqlExecutionCircuitBreakerWrapper wrapper) {
            executionContextCircuitBreaker = wrapper.delegate;
        }
        if (atomicBooleanCircuitBreaker != null
                && executionContextCircuitBreaker.getClass() == AtomicBooleanCircuitBreaker.class) {
            networkSqlExecutionCircuitBreaker.followTimer(null);
            atomicBooleanCircuitBreaker.of((AtomicBooleanCircuitBreaker) executionContextCircuitBreaker);
            delegate = atomicBooleanCircuitBreaker;
        } else if (executionContextCircuitBreaker.isThreadSafe()) {
            networkSqlExecutionCircuitBreaker.followTimer(null);
            delegate = executionContextCircuitBreaker;
        } else {
            networkSqlExecutionCircuitBreaker.of(executionContextCircuitBreaker.getFd());
            networkSqlExecutionCircuitBreaker.setTimeout(executionContextCircuitBreaker.getTimeout());
            networkSqlExecutionCircuitBreaker.rearmTimer();
            executionContextCircuitBreaker.copyCancelledFlagTo(cancellationBinding);
            networkSqlExecutionCircuitBreaker.setCancelledFlag(cancellationBinding);
            if (executionContextCircuitBreaker instanceof NetworkSqlExecutionCircuitBreaker source) {
                networkSqlExecutionCircuitBreaker.followTimer(source);
            } else {
                networkSqlExecutionCircuitBreaker.followTimer(null);
            }
            delegate = networkSqlExecutionCircuitBreaker;
        }
    }

    @Override
    public boolean isThreadSafe() {
        return delegate.isThreadSafe();
    }

    @Override
    public boolean isTimerSet() {
        return delegate.isTimerSet();
    }

    @Override
    public void resetTimer() {
        delegate.resetTimer();
    }

    @Override
    public void setCancelledFlag(AtomicBoolean cancelled) {
        delegate.setCancelledFlag(cancelled);
    }

    @Override
    public void setCancelledFlag(CancellationBinding source) {
        delegate.setCancelledFlag(source);
    }

    @Override
    public void setCancelledFlag(AtomicBoolean cancelled, long generation) {
        delegate.setCancelledFlag(cancelled, generation);
    }

    @Override
    public void statefulThrowExceptionIfTripped() {
        delegate.statefulThrowExceptionIfTripped();
    }

    @Override
    public void statefulThrowExceptionIfTrippedNoThrottle() {
        delegate.statefulThrowExceptionIfTrippedNoThrottle();
    }

    @Override
    public void statefulThrowExceptionIfTrippedNoThrottleOrYield() {
        delegate.statefulThrowExceptionIfTrippedNoThrottleOrYield();
    }

    @Override
    public void statefulThrowExceptionIfTrippedOrYield() {
        delegate.statefulThrowExceptionIfTrippedOrYield();
    }

    @Override
    public void statefulThrowExceptionIfTrippedTimeThrottled() {
        delegate.statefulThrowExceptionIfTrippedTimeThrottled();
    }

    @Override
    public void statefulThrowExceptionIfTrippedTimeThrottledOrYield() {
        delegate.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
    }

    @Override
    public void unsetTimer() {
        delegate.unsetTimer();
    }
}
