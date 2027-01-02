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

package io.questdb.griffin.engine.functions.date;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionSuspension;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchSourceProvider;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.table.TableFunctionArguments;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.mp.continuation.TimerShards;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.datetime.millitime.MillisecondClock;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

/**
 * {@code sleep(seconds)} is a table function that parks the current SQL
 * evaluation for {@code seconds} of wall-clock time and emits a single row
 * containing the server's current timestamp on wake. The cursor form lets
 * callers run {@code sleep(1)} as a top-level query, instead of wrapping it
 * in {@code SELECT sleep(1)}.
 *
 * <p>A Fiber waits in place for the deadline's timer, see
 * {@link TaskWait#awaitInPlace}. Synchronous callers use {@link Os#sleep(long)}.
 *
 * <p>The sleep is paced by {@code griffin.query.continuation.wake.interval}:
 * the body wakes on each tick to probe timeout and connection state, while
 * query cancellation signals the wait directly. The body re-arms a fresh
 * control check until its deadline timer completes.
 *
 * <p>The batch source registers the deadline as a task wait of its open, which
 * the cursor's consumer parks on, see {@link BatchOpen}.
 */
public class SleepFunctionFactory implements FunctionFactory {
    private static final long MAX_SLEEP_MILLIS = 24L * 60 * 60 * 1_000;
    private static final RecordMetadata METADATA;
    private static final String SIGNATURE = "sleep(D)";

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.CURSOR;
    }

    /**
     * The row it returns holds the time the sleep ends, which differs from one call to the next.
     */
    @Override
    public boolean isNonDeterministic() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        return new SleepCursorFunction(newSleepCursorFactory(args.getQuick(0), argPositions.getQuick(0)));
    }

    /**
     * Builds the cursor of {@code sleep()}, which parks a fiber for the given seconds. TestFiberSleepFunctionFactory
     * reuses it for a deterministic variant.
     */
    protected static RecordCursorFactory newSleepCursorFactory(Function seconds, int secondsPosition) {
        return new SleepRecordCursorFactory(seconds, secondsPosition);
    }

    private static class SleepCursorFunction extends CursorFunction {

        private SleepCursorFunction(RecordCursorFactory factory) {
            super(factory);
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }
    }

    private static class SleepRecord implements Record {
        private long timestamp;

        @Override
        public long getTimestamp(int col) {
            assert col == 0;
            return timestamp;
        }
    }

    private static class SleepRecordCursor implements NoRandomAccessRecordCursor {
        private final SleepRecord record = new SleepRecord();
        private boolean hasRow;

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            if (hasRow) {
                hasRow = false;
                return true;
            }
            return false;
        }

        public void of(long wakeTimestamp) {
            record.timestamp = wakeTimestamp;
            hasRow = true;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return 1;
        }

        @Override
        public void toTop() {
            hasRow = true;
        }
    }

    private static class SleepRecordCursorFactory extends AbstractRecordCursorFactory implements BatchSourceProvider {
        private final Function arg;
        private final int argPosition;
        private final TableFunctionArguments arguments;
        private final SleepRecordCursor cursor = new SleepRecordCursor();
        // the wait of the cursor or of the batch source, which owns the factory, for the deadline's timer
        private final TaskWaitRegistration timer = new TaskWaitRegistration(this::registerTimer);
        private MillisecondClock clock;
        private long deadlineMillis;
        private TimerShards shards;

        public SleepRecordCursorFactory(Function arg, int argPosition) {
            super(METADATA);
            this.arg = arg;
            this.argPosition = argPosition;
            this.arguments = new TableFunctionArguments(arg);
        }

        @Override
        public ExplainNode explain(ObjList<CharSequence> arguments) {
            return new ExplainNode("Function Scan").table("sleep").detail("duration", arguments.getQuick(0));
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            final long millis = readDurationMillis(executionContext);
            if (millis > 0) {
                startDeadline(executionContext, millis);
                awaitDeadline(executionContext);
            }
            cursor.of(executionContext.getMicrosecondTimestamp());
            return cursor;
        }

        @Override
        public BatchSource newBatchSource(IntList columnIndexes) {
            final BatchView batch = new BatchView(columnIndexes.size(), 1);
            return new BatchSource() {
                private boolean hasRow;

                /**
                 * Evaluates the duration, then waits for its deadline, each in a step of the open that can suspend.
                 */
                @Override
                public void beginOpen(BatchOpen open) throws SqlException {
                    batch.open(open.getExecutionContext().getMemoryTracker());
                    open.await(this::openDuration);
                    open.then(this::publish);
                }

                @Override
                public void close() {
                    CairoException.rethrowCleanupFailure(release(null));
                    Misc.free(batch);
                    Misc.free(SleepRecordCursorFactory.this);
                }

                @Override
                public @Nullable BatchView next() {
                    if (!hasRow) {
                        return null;
                    }
                    hasRow = false;
                    return batch;
                }

                @Override
                public @Nullable Throwable release(@Nullable Throwable failure) {
                    failure = Misc.freeBestEffort(failure, timer);
                    failure = arguments.release(failure);
                    hasRow = false;
                    return batch.release(failure);
                }

                @Override
                public long reportedSize() {
                    return 1;
                }

                /**
                 * Registers the timer of the deadline with the open's task-wait sink until it passes; a wake before the
                 * deadline keeps it.
                 */
                private void awaitDeadline(BatchOpen open) {
                    final SqlExecutionContext executionContext = open.getExecutionContext();
                    final int reason = timer.getReason();
                    timer.close();
                    if (reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                        throw CairoException.nonCritical().put("sleep aborted, connection closing");
                    }
                    executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottle();
                    if (reason == FiberWaitCoordinator.REASON_CANCEL || timer.isCancelled()) {
                        throw CairoException.queryCancelled();
                    }
                    if (clock.getTicks() >= deadlineMillis) {
                        return;
                    }
                    executionContext.bindTaskWait(timer);
                    Objects.requireNonNull(TaskWait.current()).accept(timer);
                    throw QueryPendingException.INSTANCE;
                }

                private void openDuration(BatchOpen open) throws SqlException {
                    final SqlExecutionContext executionContext = open.getExecutionContext();
                    final long millis = readDurationMillis(executionContext);
                    arguments.close();
                    if (millis > 0) {
                        startDeadline(executionContext, millis);
                        open.await(this::awaitDeadline);
                    }
                }

                private void publish(BatchOpen open) {
                    final long timestamp = open.getExecutionContext().getMicrosecondTimestamp();
                    for (int i = 0, n = batch.getColumnCount(); i < n; i++) {
                        final ColumnBuffer column = batch.getBuffer(i, ColumnType.TIMESTAMP_MICRO);
                        column.clear();
                        column.appendLong(timestamp);
                        column.publish(batch.getColumn(i), null);
                    }
                    batch.setRowCount(1);
                    hasRow = true;
                }
            };
        }

        private long readDurationMillis(SqlExecutionContext executionContext) throws SqlException {
            try (var ignored = arguments.open(executionContext)) {
                final double seconds = arg.getDouble(null);
                if (Double.isNaN(seconds) || Double.isInfinite(seconds) || seconds < 0) {
                    throw CairoException.nonCritical().position(argPosition)
                            .put("sleep duration must be a finite non-negative number of seconds [value=").put(seconds).put(']');
                }
                final double millisD = seconds * 1_000d;
                if (millisD > MAX_SLEEP_MILLIS) {
                    throw CairoException.nonCritical().position(argPosition)
                            .put("sleep duration exceeds 24 hour maximum [value=").put(seconds).put(']');
                }
                return (long) millisD;
            }
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("sleep(").val(arg).val(')');
        }

        @Override
        protected void _close() {
            Misc.free(arg);
        }

        /**
         * Waits for the deadline: a fiber keeps its stack, see {@link TaskWait#awaitInPlace}, until the deadline's timer,
         * the query's cancellation or the periodic control check fires each wait, and a thread polls.
         */
        private void awaitDeadline(SqlExecutionContext executionContext) {
            if (SqlExecutionSuspension.currentFiber() != null) {
                while (clock.getTicks() < deadlineMillis) {
                    executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottleOrYield();
                    executionContext.bindTaskWait(timer);
                    final int reason;
                    try {
                        reason = TaskWait.awaitInPlace(timer);
                    } finally {
                        timer.close();
                    }
                    if (reason == FiberWaitCoordinator.REASON_SHUTDOWN) {
                        throw CairoException.nonCritical().put("sleep aborted, connection closing");
                    }
                    if (reason == FiberWaitCoordinator.REASON_CANCEL || timer.isCancelled()) {
                        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedNoThrottleOrYield();
                        throw CairoException.queryCancelled();
                    }
                }
                return;
            }

            // Legacy polling fallback.
            while (clock.getTicks() < deadlineMillis) {
                executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
                Os.sleep(1);
            }
        }

        private boolean registerTimer(FiberWaitCoordinator coordinator, long token) {
            return coordinator.armTimer(token, shards, clock, Math.max(0, deadlineMillis - clock.getTicks()));
        }

        private void startDeadline(SqlExecutionContext executionContext, long millis) {
            clock = executionContext.getCairoEngine().getConfiguration().getMillisecondClock();
            shards = executionContext.getCairoEngine().getTimerShards();
            deadlineMillis = clock.getTicks() + millis;
        }
    }

    static {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("sleep", ColumnType.TIMESTAMP_MICRO));
        METADATA = metadata;
    }
}
