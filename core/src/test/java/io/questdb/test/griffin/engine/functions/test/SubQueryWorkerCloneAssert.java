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

package io.questdb.test.griffin.engine.functions.test;

import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.test.TestWorkerCloneFunctionFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Asserts how a parallel filter shares the result of a sub-query predicate with its worker clones. The query wraps
 * the predicate in {@code test_worker_clone(predicate, value)}, which compares each clone's answer with
 * {@code value > threshold}, and the sub-query counts its runs in {@code subQueryRuns}, a counter of a dev-mode
 * test function such as {@code test_timestamp_counter()}.
 */
public final class SubQueryWorkerCloneAssert {
    // rows the last of several executions reads before it rewinds its cursor
    private static final int REWIND_AFTER_ROWS = 10;

    private SubQueryWorkerCloneAssert() {
    }

    /**
     * Compiles the query under an armed {@code test_worker_clone()} run and asserts that it compiled
     * {@code expectedInstances} instances of the predicate, that one execution returns {@code expected}, that the
     * sub-query moved its counter by {@code expectedSubQueryRuns}, that every clone answered as the threshold says,
     * that a worker thread evaluated a clone, and that the instances together evaluated each of the {@code rowCount}
     * rows once. A parallel filter compiles five instances on four workers, the owner and a clone per worker; a
     * parallel GROUP BY that takes the filter over compiles four more clones of its own and frees the filter's, nine.
     */
    public static void assertClonesShareSubQueryResult(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            String query,
            int expectedInstances,
            double threshold,
            int rowCount,
            AtomicLong subQueryRuns,
            long expectedSubQueryRuns,
            String expected
    ) throws SqlException {
        TestWorkerCloneFunctionFactory.arm(threshold);
        try {
            try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                Assert.assertEquals("the owner and the worker clones: " + query, expectedInstances, TestWorkerCloneFunctionFactory.created());
                // a JIT attempt at compile time may read a page frame, so count the runs of the execution only
                subQueryRuns.set(0);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                }
            }
            Assert.assertEquals("the sub-query runs once per execution: " + query, expectedSubQueryRuns, subQueryRuns.get());
            Assert.assertEquals("worker clones read the donated result: " + query, 0, TestWorkerCloneFunctionFactory.mismatches());
            Assert.assertTrue("a worker thread evaluates a clone: " + query, TestWorkerCloneFunctionFactory.workerEvaluations() > 0);
            int totalEvaluations = 0;
            for (int i = 0, n = TestWorkerCloneFunctionFactory.created(); i < n; i++) {
                totalEvaluations += TestWorkerCloneFunctionFactory.evaluations(i);
            }
            Assert.assertEquals("every row is evaluated once: " + query, rowCount, totalEvaluations);
        } finally {
            // unblocks only this run, whatever failed
            TestWorkerCloneFunctionFactory.disarm();
        }
    }

    /**
     * Compiles the query under an armed {@code test_worker_clone()} run, asserts that it compiled
     * {@code expectedInstances} instances of the predicate, and executes the factory {@code executionCount} times.
     * Before each execution, {@code binder} binds its values and returns the rows it must return. Each execution
     * moves {@code subQueryRuns} by one, and the last of several reads part of its rows, rewinds and returns all of
     * them without running the sub-query again. A clone that inherited a result never runs its sub-query, so its
     * parent must hand it the result of every execution: every clone answers as the threshold of that execution
     * says, the instances together evaluate each row once per execution that does not rewind, and a worker thread
     * evaluates a clone.
     */
    public static void assertClonesShareSubQueryResultOnEachExecution(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            String query,
            int expectedInstances,
            double threshold,
            int rowCount,
            AtomicLong subQueryRuns,
            int executionCount,
            ExecutionBinder binder
    ) throws SqlException {
        TestWorkerCloneFunctionFactory.arm(threshold);
        try {
            try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
                Assert.assertEquals("the owner and the worker clones: " + query, expectedInstances, TestWorkerCloneFunctionFactory.created());
                // a JIT attempt at compile time may read a page frame, so count the runs of the executions only
                subQueryRuns.set(0);
                final StringSink sink = new StringSink();
                for (int execution = 0; execution < executionCount; execution++) {
                    final String expected = binder.bind(execution);
                    final boolean isRewound = execution > 0 && execution == executionCount - 1;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        if (isRewound) {
                            int rowsRead = 0;
                            while (rowsRead < REWIND_AFTER_ROWS && cursor.hasNext()) {
                                rowsRead++;
                            }
                            cursor.toTop();
                        }
                        TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                    }
                    Assert.assertEquals("execution " + execution + " runs the sub-query once: " + query, execution + 1, subQueryRuns.get());
                    if (!isRewound) {
                        Assert.assertEquals(
                                "every row is evaluated once per execution: " + query,
                                (long) rowCount * (execution + 1),
                                totalEvaluations()
                        );
                    }
                }
            }
            Assert.assertEquals("worker clones read the donated result of each execution: " + query, 0, TestWorkerCloneFunctionFactory.mismatches());
            Assert.assertTrue("a worker thread evaluates a clone: " + query, TestWorkerCloneFunctionFactory.workerEvaluations() > 0);
        } finally {
            // unblocks only this run, whatever failed
            TestWorkerCloneFunctionFactory.disarm();
        }
    }

    private static long totalEvaluations() {
        long totalEvaluations = 0;
        for (int i = 0, n = TestWorkerCloneFunctionFactory.created(); i < n; i++) {
            totalEvaluations += TestWorkerCloneFunctionFactory.evaluations(i);
        }
        return totalEvaluations;
    }

    /**
     * Binds the values of one execution and returns the rows that execution must return.
     */
    @FunctionalInterface
    public interface ExecutionBinder {
        String bind(int execution) throws SqlException;
    }
}
