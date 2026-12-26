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

package io.questdb.test.griffin;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
import io.questdb.griffin.engine.join.HashJoinPayloadSource;
import io.questdb.griffin.engine.table.AsyncHashJoinAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinBuildFrames;
import io.questdb.griffin.engine.table.HashJoinBuildStage;
import io.questdb.griffin.engine.table.HashJoinInput;
import io.questdb.log.Log;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/**
 * Differential checks of the parallel hash join against the ordinary plan, the plan that the same
 * SQL compiles to with the operator off. Each side compiles under its own setting of the context's
 * flag, and the two results compare in order, with their types, every SYMBOL column's symbol tables
 * and the B views of the var-size columns, since order parity is part of the operator's contract.
 */
public final class ParallelHashJoinTestUtils {
    // The operator's EXPLAIN node, "Async Hash Join" or, with a compiled probe filter, "Async JIT
    // Hash Join", both followed by their worker count, which the fused GROUP BY's node is not.
    private static final String OPERATOR = "Hash Join workers:";
    // How long assertShardFree() retries a query whose owner keeps reducing frames itself.
    private static final int SHARD_FREE_TIMEOUT_SECONDS = 30;

    private ParallelHashJoinTestUtils() {
    }

    public static void assertIntSetEquals(String label, int[] expected, IntHashSet actual) {
        Assert.assertEquals(label + " size: " + actual, expected.length, actual.size());
        for (int col : expected) {
            Assert.assertTrue(label + " missing col " + col + " in " + actual, actual.contains(col));
        }
    }

    /**
     * Reads the query's rows under query memory limits that double from 4 bytes until one admits the
     * query, and asserts that it then reads the expected rows: each lower limit fails the query with
     * an out-of-memory error, which {@code onFailure} sees, and {@code afterFailure} then checks what
     * the failure left behind. Lifts the limit and reads the rows once more.
     *
     * @param setLimit     sets {@code cairo.query.memory.limit.bytes}, 0 to lift it
     * @param rows         reads the query's rows
     * @param onFailure    sees each out-of-memory error; null when nothing does
     * @param afterFailure checks the state after each failure, such as the slots and the memory that
     *                     the execution released
     * @return the limits that failed the query
     */
    public static int assertMemoryLimitSweep(
            String expected,
            LongConsumer setLimit,
            RowsReader rows,
            @Nullable Consumer<CairoException> onFailure,
            Checker afterFailure
    ) throws Exception {
        int failures = 0;
        for (long limit = 4; ; limit *= 2) {
            setLimit.accept(limit);
            try {
                Assert.assertEquals(expected, rows.read());
                break;
            } catch (CairoException e) {
                Assert.assertTrue(e.getMessage(), e.isOutOfMemory());
                if (onFailure != null) {
                    onFailure.accept(e);
                }
                failures++;
            }
            afterFailure.check();
        }
        setLimit.accept(0);
        Assert.assertEquals(expected, rows.read());
        return failures;
    }

    /**
     * Compiles the query with the operator on, asserts that its plan runs the operator, and compares
     * two executions of that factory, in order, with the ordinary plan's result. Returns the
     * operator's plan.
     */
    public static String assertParallelHashJoin(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        try {
            final String expected = ordinary(sql, context);
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
                final String plan = plan(factory, context);
                Assert.assertTrue(sql + '\n' + plan, plan.contains(OPERATOR));
                final String actual = result(factory, context);
                Assert.assertEquals(sql, expected, actual);
                // A second execution of the same factory reads the same rows.
                Assert.assertEquals(sql, expected, result(factory, context));
                return plan;
            }
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    /**
     * Asserts that the query keeps the ordinary plan with the operator on: its plan names no
     * operator and equals the plan with the operator off, and so does its result.
     */
    public static void assertOrdinaryPlan(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        try {
            context.setParallelHashJoinEnabled(false);
            final String expectedPlan;
            final String expected;
            try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
                expectedPlan = plan(factory, context);
                expected = result(factory, context);
            }
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
                final String plan = plan(factory, context);
                Assert.assertFalse(sql + '\n' + plan, plan.contains(OPERATOR));
                Assert.assertEquals(sql, expectedPlan, plan);
                Assert.assertEquals(sql, expected, result(factory, context));
            }
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    /**
     * Asserts that the query's operator answers a parent's questions about its order, whether it
     * followed the order advice and its scan direction, as the factory under the outermost projection
     * of the ordinary plan, which stands in its place, answers them. Returns the scan direction.
     */
    public static int assertOrderAnswers(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        try {
            context.setParallelHashJoinEnabled(false);
            final boolean isAdviceFollowed;
            final int scanDirection;
            try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
                final RecordCursorFactory serial = factory.getBaseFactory().getBaseFactory();
                Assert.assertNotNull(sql, serial);
                isAdviceFollowed = serial.followedOrderByAdvice();
                scanDirection = serial.getScanDirection();
            }
            context.setParallelHashJoinEnabled(true);
            try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
                final AsyncHashJoinRecordCursorFactory join = find(factory);
                Assert.assertNotNull(sql, join);
                Assert.assertSame(sql, join, factory.getBaseFactory().getBaseFactory());
                Assert.assertEquals(sql, isAdviceFollowed, join.followedOrderByAdvice());
                Assert.assertEquals(sql, scanDirection, join.getScanDirection());
                return scanDirection;
            }
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    /**
     * Asserts that the readers through which the probes of the join's stage read its build's
     * payload, the owner's (slot -1) and each worker's, decode the named columns of the input that
     * the stage hashes, and no other, in the execution whose cursor is open: the left input for the
     * first stage of a swapped execution, the stage's build input otherwise. Fails when the stage has
     * no probe reader.
     */
    public static void assertProbeReaderProjection(
            String label,
            AsyncHashJoinRecordCursorFactory join,
            int stageIndex,
            int workerCount,
            String... columns
    ) {
        final HashJoinInput hashedInput = stageIndex == 0 && join.getAtom().isSwapped()
                ? join.getSpec().getLeftInput()
                : join.getSpec().getStage(stageIndex).getBuildInput();
        final RecordMetadata metadata = hashedInput.getFactory().getMetadata();
        final int[] expected = new int[columns.length];
        for (int i = 0; i < columns.length; i++) {
            expected[i] = metadata.getColumnIndex(columns[i]);
        }
        final HashJoinBuildStage stage = join.getAtom().getStage(stageIndex);
        int readerCount = 0;
        for (int slot = -1; slot < workerCount; slot++) {
            final HashJoinPayloadSource.Reader reader = stage.getPayloadReader(slot);
            if (reader != null) {
                readerCount++;
                assertIntSetEquals(label + " slot=" + slot + " projection", expected, HashJoinBuildFrames.getReaderProjection(reader));
            }
        }
        Assert.assertTrue(label + " expected non-null probe readers", readerCount > 0);
    }

    /**
     * Asserts that a query on a shard eventually reduces none of its frames on the owner thread: runs
     * {@code execution} until a run reports no such frame, and fails once runs keep reporting them
     * for {@link #SHARD_FREE_TIMEOUT_SECONDS} seconds.
     * <p>
     * An owner reduces a frame itself only when its shard's queue has no free slot. A paused query
     * that pins the shard keeps the queue full until it resumes, so every run reduces the frames
     * past the queue's capacity on the owner. With worker threads, a run may reduce a few frames on
     * the owner even though no query pins the shard: a slot frees only after the slots before it in
     * the ring, so a reducer that the OS deschedules while it holds a slot, such as one that has
     * marked its task reduced but not yet released the slot, keeps the queue full until it runs
     * again. A later run finds the queue free once that reducer releases its slot.
     *
     * @param label     names the query in the failure message
     * @param execution runs the query once, asserts its result and returns the frames that its owner
     *                  reduced itself
     */
    public static void assertShardFree(String label, ShardExecution execution) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SHARD_FREE_TIMEOUT_SECONDS);
        int runs = 0;
        while (true) {
            final int localFrames = execution.run();
            runs++;
            if (localFrames == 0) {
                return;
            }
            if (System.nanoTime() - deadline > 0) {
                Assert.fail(label + ": the owner reduced frames itself in each of " + runs
                        + " runs, " + localFrames + " in the last one");
            }
        }
    }

    /**
     * Asserts that the probe tasks and continuation chunks of the join's last execution, since its
     * cursor opened, ran the stages' hidden stepper copies alone, {@code isCopy}, or the shared
     * template alone, and that some ran. A factory runs its copies from the first task once
     * {@link AsyncHashJoinRecordCursorFactory#setStepperWarmUpRowsForTesting(long)} set no warm-up
     * before it compiled, and the template while copies are off.
     */
    public static void assertStepperRuns(AsyncHashJoinRecordCursorFactory join, boolean isCopy, String label) {
        Assert.assertEquals(label, isCopy, join.getStepperClass(0).isHidden());
        final AsyncHashJoinAtom atom = join.getAtom();
        long runs = 0;
        for (int kind : new int[]{AsyncHashJoinAtom.STEPPER_RUN_TASK, AsyncHashJoinAtom.STEPPER_RUN_CONTINUATION}) {
            runs += atom.getStepperRunCount(kind, isCopy);
            Assert.assertEquals(label, 0, atom.getStepperRunCount(kind, !isCopy));
        }
        Assert.assertTrue(label, runs > 0);
    }

    /**
     * Executes the query, which runs the operator, reads every row, and asserts which steppers its
     * tasks ran, see {@link #assertStepperRuns(AsyncHashJoinRecordCursorFactory, boolean, String)}.
     */
    public static void assertStepperRuns(String sql, SqlExecutionContext context, boolean isCopy) throws SqlException {
        try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertNotNull(sql, join);
            try (RecordCursor cursor = factory.getCursor(context)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
                assertStepperRuns(join, isCopy, sql);
            }
        }
    }

    /**
     * The error that reading the query's rows ends with, under the operator, {@code isParallel}, or
     * under the ordinary plan, as its position and message; asserts that the query compiles to the
     * plan asked for and that reading it fails.
     */
    public static String error(String sql, boolean isParallel, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(isParallel);
        try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
            Assert.assertEquals(sql, isParallel, find(factory) != null);
            try (RecordCursor cursor = factory.getCursor(context)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
                Assert.fail("expected the query to fail: " + sql);
            } catch (CairoException | ImplicitCastException e) {
                return e.getPosition() + ": " + e.getFlyweightMessage();
            }
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
        return null;
    }

    /**
     * Runs the code against an engine whose queries run on a pool of the given workers, with an
     * execution context that shares them; asserts that fiber workers run the reduce queue's tasks
     * through the fiber dispatcher, and thread workers on their own threads.
     *
     * @param bindVariableService the context's bind variables, null for none
     */
    public static void executeOnWorkers(
            WorkerPoolMode mode,
            int workerCount,
            @Nullable BindVariableService bindVariableService,
            CairoConfiguration configuration,
            Log log,
            WorkersCode code
    ) throws Exception {
        TestUtils.execute(new TestWorkerPool(workerCount, mode), (db, compiler, ignore) -> {
            Assert.assertEquals(mode == WorkerPoolMode.FIBER_HOST, db.getMessageBus().getPageFrameReduceDispatcher() != null);
            try (
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(db, workerCount)
                            .with(AllowAllSecurityContext.INSTANCE, bindVariableService, null, -1, null)
            ) {
                code.run(db, context);
            }
        }, configuration, log);
    }

    /**
     * The operator inside a compiled query, or null when the query does not run it.
     */
    @Nullable
    public static AsyncHashJoinRecordCursorFactory find(RecordCursorFactory factory) {
        for (RecordCursorFactory current = factory; current != null; current = current.getBaseFactory()) {
            if (current instanceof AsyncHashJoinRecordCursorFactory join) {
                return join;
            }
        }
        return null;
    }

    /**
     * Every parallel hash join inside a compiled query, in the order its plan lists them: those that
     * {@link #find} reaches through the base factories, and those under joins and set operations,
     * which no base factory names, such as the master of an ASOF join or a branch of a UNION ALL.
     */
    public static ObjList<AsyncHashJoinRecordCursorFactory> findAll(RecordCursorFactory factory, SqlExecutionContext context) {
        return findAll(factory, context, AsyncHashJoinRecordCursorFactory.class);
    }

    /**
     * Every factory of the given type inside a compiled query, the query's own included, in the
     * order its plan lists them, see {@link #findAll(RecordCursorFactory, SqlExecutionContext)}.
     */
    public static <T extends RecordCursorFactory> ObjList<T> findAll(RecordCursorFactory factory, SqlExecutionContext context, Class<T> type) {
        final ObjList<T> found = new ObjList<>();
        if (type.isInstance(factory)) {
            found.add(type.cast(factory));
        }
        // The plan prints every factory of the query as a child or as a value of its parent.
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                collect(p);
                return super.child(p);
            }

            @Override
            public PlanSink val(Plannable p) {
                collect(p);
                return super.val(p);
            }

            private void collect(Plannable p) {
                if (type.isInstance(p) && found.indexOf(p) < 0) {
                    found.add(type.cast(p));
                }
            }
        };
        sink.of(factory, context);
        return found;
    }

    /**
     * The columns 0 to {@code columnCount - 1}, in order.
     */
    public static IntList identity(int columnCount) {
        final IntList columns = new IntList();
        for (int i = 0; i < columnCount; i++) {
            columns.add(i);
        }
        return columns;
    }

    /**
     * The result of the query's ordinary plan, which runs no operator.
     */
    public static String ordinary(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(false);
        try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
            Assert.assertFalse(sql, plan(factory, context).contains(OPERATOR));
            return result(factory, context);
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    /**
     * The query's plan with the operator off as EXPLAIN prints it, a row per line, the text in which
     * the plan assertions of {@code assertQuery()} look for their fragments.
     */
    public static String ordinaryExplain(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(false);
        try (
                RecordCursorFactory factory = context.getCairoEngine().select("EXPLAIN " + sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink, false, false);
            return sink.toString();
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    /**
     * The query's plan with the operator off.
     */
    public static String ordinaryPlan(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(false);
        try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
            return plan(factory, context);
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    /**
     * The number of rows of the query's ordinary plan, which runs no operator, read one by one.
     */
    public static long ordinaryRowCount(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(false);
        try (
                RecordCursorFactory factory = context.getCairoEngine().select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            Assert.assertNull(sql, find(factory));
            long count = 0;
            while (cursor.hasNext()) {
                count++;
            }
            return count;
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    /**
     * The rows of the query's ordinary plan, which runs no operator, as {@code CursorPrinter} prints
     * them with their types, one line per row, without a header.
     */
    public static String ordinaryRows(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(false);
        try (
                RecordCursorFactory factory = context.getCairoEngine().select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            Assert.assertNull(sql, find(factory));
            final StringSink rows = new StringSink();
            final RecordMetadata metadata = factory.getMetadata();
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), metadata, rows, true);
            }
            return rows.toString();
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    public static String plan(RecordCursorFactory factory, SqlExecutionContext context) {
        final TextPlanSink sink = new TextPlanSink();
        sink.of(factory, context);
        return sink.getSink().toString();
    }

    /**
     * Restores the stepper copies and their warm-up to the defaults, see {@link #useSteppers}.
     */
    public static void restoreSteppers() {
        AsyncHashJoinRecordCursorFactory.setStepperCopiesEnabledForTesting(true);
        AsyncHashJoinRecordCursorFactory.setStepperWarmUpRowsForTesting(AsyncHashJoinAtom.STEPPER_WARM_UP_ROWS);
    }

    /**
     * Whether an execution of the ordinary plan of the query, whose one serial light hash join stands
     * for the parallel one, hashes the join's master, the left input; false for a LEFT join, which
     * hashes its slave through another factory.
     */
    public static boolean isMasterHashedSerially(String sql, SqlExecutionContext context) throws SqlException {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(false);
        try (RecordCursorFactory factory = context.getCairoEngine().select(sql, context)) {
            final ObjList<HashJoinLightRecordCursorFactory> joins = findAll(factory, context, HashJoinLightRecordCursorFactory.class);
            Assert.assertTrue(sql, joins.size() < 2);
            try (RecordCursor cursor = factory.getCursor(context)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                }
            }
            return joins.size() > 0 && joins.getQuick(0).isMasterHashed();
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    /**
     * The factory's metadata and rows: every value with its type, then, for every SYMBOL column,
     * the value that the cursor's shared and fresh symbol tables give the row's key, and the B view
     * of every STRING, VARCHAR and SYMBOL column, read after the A view.
     */
    public static String result(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        final RecordMetadata metadata = factory.getMetadata();
        sink.put("timestamp: ").put(metadata.getTimestampIndex()).put('\n');
        CursorPrinter.println(metadata, sink);
        final ObjList<SymbolTable> freshTables = new ObjList<>();
        try (RecordCursor cursor = factory.getCursor(context)) {
            final int columnCount = metadata.getColumnCount();
            final ObjList<SymbolTable> sharedTables = new ObjList<>();
            for (int c = 0; c < columnCount; c++) {
                if (ColumnType.isSymbol(metadata.getColumnType(c))) {
                    sharedTables.extendAndSet(c, cursor.getSymbolTable(c));
                    freshTables.extendAndSet(c, cursor.newSymbolTable(c));
                }
            }
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                CursorPrinter.println(record, metadata, sink, true);
                for (int c = 0; c < columnCount; c++) {
                    final int type = metadata.getColumnType(c);
                    if (ColumnType.isSymbol(type)) {
                        final CharSequence value = record.getSymA(c);
                        sink.put(" sym ").put(c).put(':');
                        if (value != null) {
                            final int key = record.getInt(c);
                            sink.put(sharedTables.getQuick(c).valueOf(key)).put('/').put(freshTables.getQuick(c).valueOf(key));
                        }
                        sink.put('/').put(record.getSymB(c));
                    } else if (ColumnType.isString(type)) {
                        sink.put(" strB ").put(c).put(':').put(record.getStrB(c)).put('/').put(record.getStrA(c));
                    } else if (ColumnType.isVarchar(type)) {
                        sink.put(" varcharB ").put(c).put(':').put(record.getVarcharB(c)).put('/').put(record.getVarcharA(c));
                    }
                }
                sink.put('\n');
            }
        } finally {
            Misc.freeObjListIfCloseable(freshTables);
        }
        return sink.toString();
    }

    /**
     * A result's rows, without its header: the metadata lines of {@link #result}, or the column
     * names of an {@code assertQuery()} expectation.
     */
    public static String rows(String result) {
        if (result.startsWith("timestamp: ")) {
            return result.substring(result.indexOf('\n', result.indexOf('\n') + 1) + 1);
        }
        return result.substring(result.indexOf('\n') + 1);
    }

    /**
     * The records of {@link #rows}' result of {@link #result}, two lines each, in sorted order, for
     * the rows of a join whose order no plan fixes.
     */
    public static String sortedRecords(String rows) {
        final String[] lines = rows.split("\n");
        Assert.assertEquals(rows, 0, lines.length % 2);
        final String[] records = new String[lines.length / 2];
        for (int i = 0; i < records.length; i++) {
            records[i] = lines[2 * i] + '\n' + lines[2 * i + 1] + '\n';
        }
        Arrays.sort(records);
        return String.join("", records);
    }

    /**
     * Makes the factories that compile from here on run the stages' hidden stepper copies from their
     * first task, {@code isCopy}, or the shared template, as a JVM without hidden classes runs it;
     * {@link #restoreSteppers()} undoes it.
     */
    public static void useSteppers(boolean isCopy) {
        AsyncHashJoinRecordCursorFactory.setStepperCopiesEnabledForTesting(isCopy);
        AsyncHashJoinRecordCursorFactory.setStepperWarmUpRowsForTesting(isCopy ? 0 : AsyncHashJoinAtom.STEPPER_WARM_UP_ROWS);
    }

    /**
     * Runs the check with the operator off, under which every query compiles to its ordinary plan, then
     * turns the operator back on or off as it was. The check asserts the ordinary plan through
     * {@code assertQuery()}, which compiles the query in the same context.
     */
    public static void withOrdinaryPlan(SqlExecutionContext context, Checker check) throws Exception {
        final boolean isEnabledBefore = context.isParallelHashJoinEnabled();
        context.setParallelHashJoinEnabled(false);
        try {
            check.check();
        } finally {
            context.setParallelHashJoinEnabled(isEnabledBefore);
        }
    }

    @FunctionalInterface
    public interface Checker {
        void check() throws Exception;
    }

    @FunctionalInterface
    public interface RowsReader {
        String read() throws Exception;
    }

    @FunctionalInterface
    public interface ShardExecution {
        // Runs the query once, asserts its result and returns the frames its owner reduced itself.
        int run() throws Exception;
    }

    @FunctionalInterface
    public interface WorkersCode {
        void run(CairoEngine db, SqlExecutionContextImpl context) throws Exception;
    }
}
