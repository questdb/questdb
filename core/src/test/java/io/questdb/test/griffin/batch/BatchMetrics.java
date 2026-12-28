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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import org.jetbrains.annotations.Nullable;

/**
 * Test scope that binds a lightweight {@link PlanAnalysis#forMetrics()} collector on the current thread
 * via {@link BatchTestHooks#setMetrics(PlanAnalysis)} and restores any previous collector on {@link #close()}.
 */
public final class BatchMetrics implements AutoCloseable {
    private final PlanAnalysis analysis;
    private boolean isAttached;
    private @Nullable PlanAnalysis previous;

    private BatchMetrics(PlanAnalysis analysis) {
        this.analysis = analysis;
    }

    /**
     * Allocates a detached collector for reuse across zero-GC measurement loops via {@link #attach()}/{@link #detach()}.
     */
    public static BatchMetrics create() {
        return new BatchMetrics(PlanAnalysis.forMetrics());
    }

    /**
     * Opens a new collector bound on the current thread. Pair with try-with-resources before opening the cursor so
     * {@link RecordCursor#close()} flushes release-time metrics before the collector detaches.
     */
    public static BatchMetrics open() {
        return new BatchMetrics(PlanAnalysis.forMetrics()).attach();
    }

    /**
     * Resets and binds an existing {@link PlanAnalysis} metrics collector on the current thread, restoring any
     * previous collector on {@link #close()}.
     */
    public static BatchMetrics open(PlanAnalysis analysis) {
        return new BatchMetrics(analysis).attach();
    }

    /**
     * Runs {@code factory} to completion under a fresh metrics collector and returns the recorded {@link PlanAnalysis}.
     */
    public static PlanAnalysis run(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (BatchMetrics scope = open(); RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                // drain
            }
            return scope.metrics();
        }
    }

    public BatchMetrics attach() {
        assert !isAttached : "BatchMetrics already attached";
        analysis.resetMetrics();
        previous = BatchTestHooks.setMetrics(analysis);
        isAttached = true;
        return this;
    }

    @Override
    public void close() {
        detach();
    }

    public void detach() {
        if (isAttached) {
            BatchTestHooks.setMetrics(previous);
            previous = null;
            isAttached = false;
        }
    }

    public long get(PlanAnalysis.Metric metric) {
        return analysis.getMetric(metric);
    }

    public PlanAnalysis metrics() {
        return analysis;
    }
}
