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

package io.questdb.test.tools;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;

/**
 * A {@link CountingSqlExecutionCircuitBreaker} that cancels the query at the counted check {@code tripAt} and at every
 * check after it: from then on the stateful checks throw a cancellation, {@link #checkIfTripped()} returns true and
 * {@link #getState()} returns {@link SqlExecutionCircuitBreaker#STATE_CANCELLED}. Before that it answers as its
 * delegate does.
 */
public class TripAtCheckCircuitBreaker extends CountingSqlExecutionCircuitBreaker {
    private long tripAt;

    public TripAtCheckCircuitBreaker(SqlExecutionCircuitBreaker delegate, long tripAt) {
        super(delegate);
        this.tripAt = tripAt;
    }

    /**
     * Resets the check count and trips at the counted check {@code tripAt} from now on.
     */
    public void arm(long tripAt) {
        resetCheckCount();
        this.tripAt = tripAt;
    }

    @Override
    public boolean checkIfTripped() {
        return super.checkIfTripped() || isTripped();
    }

    @Override
    public boolean checkIfTrippedNoThrottle() {
        return super.checkIfTrippedNoThrottle() || isTripped();
    }

    @Override
    public int getState() {
        final int state = super.getState();
        return isTripped() ? STATE_CANCELLED : state;
    }

    @Override
    public int getState(long millis, long fd) {
        final int state = super.getState(millis, fd);
        return isTripped() ? STATE_CANCELLED : state;
    }

    @Override
    public void statefulThrowExceptionIfTripped() {
        super.statefulThrowExceptionIfTripped();
        throwIfTripped();
    }

    @Override
    public void statefulThrowExceptionIfTrippedNoThrottle() {
        super.statefulThrowExceptionIfTrippedNoThrottle();
        throwIfTripped();
    }

    @Override
    public void statefulThrowExceptionIfTrippedTimeThrottled() {
        super.statefulThrowExceptionIfTrippedTimeThrottled();
        throwIfTripped();
    }

    private boolean isTripped() {
        return getCheckCount() >= tripAt;
    }

    private void throwIfTripped() {
        if (isTripped()) {
            throw CairoException.queryCancelled();
        }
    }
}
