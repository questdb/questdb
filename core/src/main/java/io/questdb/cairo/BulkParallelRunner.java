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

package io.questdb.cairo;

import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import org.jetbrains.annotations.Nullable;

/**
 * Unidirectional Java-scheduled parallel fan-out for bounded work-stealing batches.
 * <p>
 * Contract:
 * <ol>
 *   <li>Runs {@code work.run(itemIndex)} for every {@code itemIndex in [0, itemCount)}
 *       (unless cancelled or a task throws).</li>
 *   <li>Calling thread ALWAYS participates as worker 0 (zero deadlock with 0 background workers).</li>
 *   <li>Teardown barrier invariant: {@code run(...)} NEVER returns until every launched helper
 *       thread has exited {@code work.run(...)} (even on cancellation, OOM, or Throwable),
 *       guaranteeing zero use-after-free of native pointers freed in the caller's finally block.</li>
 *   <li>Exception propagation: first non-cancellation Throwable wins; if all failures are
 *       cancellation/circuit-breaker trips, rethrows the circuit-breaker exception.</li>
 * </ol>
 */
public interface BulkParallelRunner {

    /**
     * Effective parallelism ({@code >= 1}, including the caller thread).
     */
    int getMaxWorkers();

    /**
     * Executes {@code [0, itemCount)} across up to {@code Math.min(maxWorkers, itemCount)}
     * workers (including the caller). If {@code cancelFlagAddr != 0}, sets the native volatile byte
     * to {@code 1} immediately upon circuit-breaker trip or first worker failure.
     */
    void run(
            int itemCount,
            int maxWorkers,
            IndexedWork work,
            @Nullable ExecutionCircuitBreaker breaker,
            long cancelFlagAddr
    );

    @FunctionalInterface
    interface IndexedWork {
        void run(int itemIndex);
    }
}
