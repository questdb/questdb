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

package io.questdb.test.cairo.mv;

import io.questdb.std.BoolList;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * Pins the operations {@link MatViewFuzzOpGenerator} has to keep drawing for
 * {@link MatViewFuzzTest#testViewAndBaseOperations()}, as sequences of the length one fuzz round runs. A fuzzer finds
 * bugs only in what it generates, so each operation and each shape below must turn up in a corpus of rounds:
 * <ul>
 *     <li>every operation kind, among them the base partition operations, TRUNCATE, UPDATE and TTL, view ADD and DROP
 *     COLUMN, view DROP PARTITION in both forms, ALTER ... AS, and the restarts right after a base replacement followed
 *     by FULL or by RESUME;</li>
 *     <li>an ALTER ... AS that the same-position rule refuses and one it accepts, and one that moves ts and sym out of
 *     their place;</li>
 *     <li>an ALTER ... AS whose SQL copies by position: refused for a moved column, for a renamed one and for another
 *     column count, and accepted with the view's columns in their order, after which view ADD and DROP COLUMN are
 *     refused; none without a catalogue column, whose aggregate SAMPLE BY needs; and, only in the rounds of
 *     {@link MatViewFuzzOpGenerator#forPositionalAfterDropRound(int, boolean)}, one on a view that dropped a column,
 *     whose table keeps the column's slot: refused, and accepted with a view column in a slot past a dropped one's,
 *     with a dropped slot before the designated timestamp's and on a view that added a dropped column's name again,
 *     then a RESTART and an invalidation that the view check recovers while the SQL copies past a dropped slot;</li>
 *     <li>a view ADD COLUMN, DROP COLUMN and ALTER ... AS, accepted and refused, while the definition event of an
 *     earlier ALTER ... AS waits in the view's WAL, which the statement waits for;</li>
 *     <li>in the rounds of {@link MatViewFuzzOpGenerator#withColumnChangeForms()}, a view ADD and DROP COLUMN, accepted
 *     and refused, that only compiles, and one whose WAL writer fails to apply the change to itself after the view's
 *     sequencer took it;</li>
 *     <li>the refresh job while such an event waits: after the apply of the base's WAL alone, twice for one event, and
 *     while the view's WAL is suspended; an ALTER ... AS after such a refresh, and one refused while the view's WAL is
 *     suspended short of the event; RESUME WAL while the event waits, after which the WAL apply wakes the refresh, and
 *     RESUME WAL FROM TXN past the event; and a reset of the view's tracker after the event applied, then the refresh
 *     job;</li>
 *     <li>for a view without a period, a boot load of the view while such an event waits, also while the view's WAL is
 *     suspended short of it; a view ADD or DROP COLUMN, an ALTER ... AS or the refresh job right after it, the event
 *     still waiting; and RESUME WAL FROM TXN past an event that a boot load recorded;</li>
 *     <li>a view ADD COLUMN of a column the SQL produces under another type than the SQL's, which name mapping casts,
 *     and of a column no SQL produces;</li>
 *     <li>an ATTACH of a partition the same round detached, and a row into a day whose base partition the round
 *     dropped, which recreates it;</li>
 *     <li>a reload of the base: TRUNCATE, the ATTACH of a partition the round detached and an UPDATE of the attached
 *     day, applied in one WAL apply run whose range task the refresh job takes before the apply job moves the base's
 *     SeqTxnTracker; in a period view's round, of a day whose period ended;</li>
 *     <li>RESUME with and without SKIP BACKLOG;</li>
 *     <li>an invalidation that publishes its marker first, after the WAL apply that queues the range task of an UPDATE
 *     or ATTACH and before the refresh job runs it, so that the task meets the marker on a valid view: the forced
 *     marker, and the bare-name guard's marker, after a FULL refresh that covers it and with no FULL since the last
 *     restart; drawn as a VIEW_INVALIDATE, and as the invalidation that follows an UPDATE or ATTACH;</li>
 *     <li>a base replacement that leaves out the first day, so the view keeps the old base's rows there;</li>
 *     <li>a SET EXPIRE of each policy shape, one that reads two columns, and one over a column the view lacks, which
 *     the statement refuses;</li>
 *     <li>a view DROP COLUMN of a column the EXPIRE ROWS policy reads, which the statement refuses, and one of a
 *     column the policy does not read while the view has a policy;</li>
 *     <li>for a period view, the period timer's firings, which complete the days in order; gap days, which the
 *     initial rows and every later row keep off until their period ends; and the sequence that finds a period refresh
 *     with nothing to recompute while the view's cache holds a range that no WAL scan finds again: an UPDATE of a
 *     complete day with a base partition, or an ATTACH of a complete day, then the firing over a day without a base
 *     partition, before an incremental refresh recomputes the range. An EVERY view refreshes incrementally at a refresh
 *     job run, which stands for its EVERY firing, and at the view check after every sixth operation, and a FULL, a
 *     TRUNCATE and a base replacement drop the range too. A view without a period draws no firing. A firing, then the
 *     refresh job while a definition event waits in the view's WAL, which the firing's range refresh waits for, and
 *     RESUME WAL while such an event waits;</li>
 *     <li>in a sealing round, the seals of view partitions and the operations around them, see
 *     {@link #testSealShapes()}; a round that does not seal draws none, and draws as before seals.</li>
 * </ul>
 * The rounds start with the initial rows the generator draws, as the fuzz test's do. The generator draws without an
 * engine; the seed is fixed, so a failure reproduces.
 */
public class MatViewFuzzOpGeneratorCoverageTest {
    // MatViewFuzzTest checks the view after every sixth operation, and the check catches a period view up with an
    // incremental refresh
    private static final int CHECK_STEPS = 6;
    // each form of testColumnChangeForms(), accepted, and refused, in ROUNDS rounds, half of them of
    // withColumnChangeForms(): at most half the form's minimum count over 20 seeds, so a change of the draws keeps it
    private static final int COLUMN_CHANGE_FORM_ACCEPTED_MIN = 45;
    private static final int COLUMN_CHANGE_FORM_REFUSED_MIN = 3;
    private static final int DAY_COUNT = 6;
    // each outcome of a view column change and of an ALTER ... AS while a definition event waits in the view's WAL, in
    // SCALED_MIN_ROUNDS rounds
    private static final int DEFINITION_PENDING_MIN = 10;
    // a boot load while the view's WAL is suspended short of a definition event, in ROUNDS rounds: the boot load is one
    // of the few operations drawn there, in a window that needs both an accepted ALTER ... AS and a SUSPEND WAL before the
    // next view check
    private static final int BOOT_LOAD_WHILE_SUSPENDED_MIN = 5;
    // RESUME WAL FROM TXN past a definition event that a boot load recorded, in ROUNDS rounds: it needs a boot load, a
    // SUSPEND WAL and the RESUME WAL that skips the event, all while the event waits and before the next view check
    private static final int RESUME_WAL_PAST_BOOT_LOADED_DEFINITION_MIN = 1;
    // each shape of the refresh job and of the view's WAL suspension around a definition event that waits in the view's
    // WAL, in ROUNDS rounds
    private static final int DEFINITION_WINDOW_SHAPE_MIN = 10;
    // each shape of an invalidation that publishes its marker while a range task waits in the refresh queue, in
    // SCALED_MIN_ROUNDS rounds
    private static final int MARKER_FIRST_SHAPE_MIN = 20;
    // each shape of an ALTER ... AS that copies by position, and the column changes it refuses, in SCALED_MIN_ROUNDS
    // rounds
    private static final int POSITIONAL_ALTER_MIN = 20;
    // the restarts of testRestartShapesOverViewWal() above the purged txn-log parts, in RESTART_SHAPE_ROUNDS rounds
    private static final int PURGE_THEN_RESTART_MIN = 40;
    // each shape of testBareNameRoundShapes() that a racer creating mv2, or altering the view to the bare count, draws
    // while a raced base column change applies, in BARE_NAME_ROUNDS rounds
    private static final int RACED_VIEW_SHAPE_MIN = 50;
    // the rounds of testRestartShapesOverViewWal(), half of them of a period view: each of its restart shapes needs a few
    // given operations between two view checks, so the generator draws it only a few times in a thousand rounds
    private static final int RESTART_SHAPE_ROUNDS = 10_000;
    // the restarts of testRestartShapesOverViewWal() above a RESUME event and a view operation without view state, in
    // RESTART_SHAPE_ROUNDS rounds
    private static final int RESUME_THEN_RESTART_MIN = 8;
    // the restarts of testRestartShapesOverViewWal() above a view state event and a view operation without view state,
    // in RESTART_SHAPE_ROUNDS rounds
    private static final int STATE_OP_THEN_RESTART_MIN = 10;
    // the rounds of the bare-name round's shapes, which share their draws with the raced base column change; the
    // minimums of testBareNameRoundShapes() are for this many rounds
    private static final int BARE_NAME_ROUNDS = 1_000;
    private static final int ROUNDS = 1_000;
    // the rounds that the minimums scaledMin() scales to ROUNDS were set for
    private static final int SCALED_MIN_ROUNDS = 500;
    private static final int STEPS_PER_ROUND = 60;

    @Test
    public void testBaseRangeOpBatchFailureShapes() {
        // Rounds of MatViewFuzzOpGenerator.withBaseRangeOpBatchFailures() draw BASE_RANGE_OP_BATCH_FAILURE across
        // both non-period and period views, covering UPDATE and ATTACH PARTITION paired with both plain RESUME WAL
        // and parquet-partition RESUME WAL FROM TXN recovery. Default rounds draw none so existing coverage pins stay
        // exact.
        final Rnd rnd = new Rnd(42, 42);
        int updateResume = 0;
        int updateParquet = 0;
        int attachResume = 0;
        int attachParquet = 0;
        int periodCount = 0;
        final MatViewFuzzOpGenerator.Op op = new MatViewFuzzOpGenerator.Op();
        for (int round = 0; round < ROUNDS; round++) {
            final boolean isPeriodView = round % 2 == 1;
            final boolean isEnabled = round % 3 != 0;
            final MatViewFuzzOpGenerator generator = new MatViewFuzzOpGenerator(DAY_COUNT, isPeriodView);
            if (isEnabled) {
                generator.withBaseRangeOpBatchFailures();
            }
            generator.initView(rnd);
            for (int day = 0; day < DAY_COUNT; day++) {
                generator.initRows(rnd, day, op);
            }
            final boolean[] isDetached = new boolean[DAY_COUNT];
            for (int step = 0; step < STEPS_PER_ROUND; step++) {
                generator.next(rnd, op);
                if (!isEnabled) {
                    Assert.assertNotEquals(MatViewFuzzOpGenerator.Kind.BASE_RANGE_OP_BATCH_FAILURE, op.kind);
                }
                switch (op.kind) {
                    case BASE_DETACH_PARTITION -> isDetached[op.day] = true;
                    case BASE_ATTACH_PARTITION, BASE_TRUNCATE_ATTACH_UPDATE -> isDetached[op.day] = false;
                    case BASE_REPLACE, BASE_REPLACE_FULL_RESTART, BASE_REPLACE_RESUME_RESTART -> {
                        for (int d = 0; d < DAY_COUNT; d++) {
                            isDetached[d] = false;
                        }
                    }
                    case INSERT -> {
                        for (int i = 0, n = op.rowTs.size(); i < n; i++) {
                            isDetached[(int) (op.rowTs.getQuick(i) / Micros.DAY_MICROS)] = false;
                        }
                    }
                    case BASE_RANGE_OP_BATCH_FAILURE -> {
                        Assert.assertNotEquals("target day must differ from failing day", op.day, op.dayHi);
                        Assert.assertTrue("failing day must exist", generator.isBaseDay(op.dayHi));
                        if (isPeriodView) {
                            periodCount++;
                        }
                        if (op.isBatchFailureAttach) {
                            Assert.assertTrue("ATTACH of a partition that did not detach: " + op.day, isDetached[op.day]);
                            isDetached[op.day] = false;
                            if (op.isBatchFailureParquet) {
                                attachParquet++;
                            } else {
                                attachResume++;
                            }
                        } else {
                            Assert.assertTrue("UPDATE of a day without base partition: " + op.day, generator.isBaseDay(op.day));
                            if (op.isBatchFailureParquet) {
                                updateParquet++;
                            } else {
                                updateResume++;
                            }
                        }
                    }
                    default -> {
                    }
                }
            }
        }
        assertShare("batch failure UPDATE + plain RESUME WAL", updateResume, 200);
        assertShare("batch failure UPDATE + parquet RESUME WAL FROM TXN", updateParquet, 200);
        assertShare("batch failure ATTACH + plain RESUME WAL", attachResume, 15);
        assertShare("batch failure ATTACH + parquet RESUME WAL FROM TXN", attachParquet, 15);
        assertShare("batch failure in period view rounds", periodCount, 200);
    }

    @Test
    public void testColumnListShapes() {
        // The column lists of the views that MatViewFuzzTest#testViewAndBaseOperations() creates with one, see
        // MatViewFuzzOpGenerator.initViewWithColumnList(): a list column the SQL does not produce, a SQL column the list
        // lacks, the shared columns in another order than the SQL's, a catalogue column of another type than its
        // aggregate's, and the designated timestamp past the first column. Each list holds ts and sym, which the fuzz
        // keys the view's rows by, and gives a catalogue column only a type its aggregate converts to.
        final Rnd rnd = new Rnd(42, 42);
        int unmapped = 0;
        int ignored = 0;
        int reordered = 0;
        int retyped = 0;
        int timestampNotFirst = 0;
        for (int round = 0; round < 200; round++) {
            final MatViewFuzzOpGenerator generator = new MatViewFuzzOpGenerator(DAY_COUNT, false);
            final ObjList<String> sqlColumns = generator.initViewWithColumnList(rnd);
            Assert.assertTrue(generator.isCreatedWithColumnList());
            final ObjList<String> viewColumns = generator.getViewColumns();
            final ObjList<String> viewColumnTypes = generator.getViewColumnTypes();
            Assert.assertEquals(viewColumns.size(), viewColumnTypes.size());
            Assert.assertTrue(viewColumns.indexOf(MatViewFuzzOpGenerator.TS) > -1);
            Assert.assertTrue(viewColumns.indexOf(MatViewFuzzOpGenerator.SYM) > -1);
            boolean isUnmapped = false;
            boolean isRetyped = false;
            final ObjList<String> shared = new ObjList<>();
            for (int i = 0, n = viewColumns.size(); i < n; i++) {
                final String name = viewColumns.getQuick(i);
                final int catalogueIndex = MatViewFuzzOpGenerator.catalogueIndex(name);
                if (catalogueIndex > -1) {
                    final String[] types = MatViewFuzzOpGenerator.CATALOGUE_VIEW_TYPES[catalogueIndex];
                    boolean isConvertible = false;
                    for (String type : types) {
                        isConvertible |= type.equals(viewColumnTypes.getQuick(i));
                    }
                    Assert.assertTrue(name + ' ' + viewColumnTypes.getQuick(i), isConvertible);
                    isRetyped |= !types[0].equals(viewColumnTypes.getQuick(i));
                }
                if (sqlColumns.indexOf(name) < 0) {
                    isUnmapped = true;
                } else {
                    shared.add(name);
                }
            }
            boolean isIgnored = false;
            final ObjList<String> sharedInSqlOrder = new ObjList<>();
            for (int i = 0, n = sqlColumns.size(); i < n; i++) {
                final String name = sqlColumns.getQuick(i);
                if (viewColumns.indexOf(name) < 0) {
                    isIgnored = true;
                } else {
                    sharedInSqlOrder.add(name);
                }
            }
            unmapped += isUnmapped ? 1 : 0;
            ignored += isIgnored ? 1 : 0;
            retyped += isRetyped ? 1 : 0;
            reordered += !shared.equals(sharedInSqlOrder) ? 1 : 0;
            timestampNotFirst += viewColumns.indexOf(MatViewFuzzOpGenerator.TS) > 0 ? 1 : 0;
        }
        Assert.assertTrue("unmapped: " + unmapped, unmapped > 0);
        Assert.assertTrue("ignored: " + ignored, ignored > 0);
        Assert.assertTrue("reordered: " + reordered, reordered > 0);
        Assert.assertTrue("retyped: " + retyped, retyped > 0);
        Assert.assertTrue("timestamp not first: " + timestampNotFirst, timestampNotFirst > 0);
        // a view that initView() creates takes the SQL's columns
        final MatViewFuzzOpGenerator generator = new MatViewFuzzOpGenerator(DAY_COUNT, false);
        Assert.assertEquals(generator.initView(rnd), generator.getViewColumns());
        Assert.assertFalse(generator.isCreatedWithColumnList());
    }

    @Test
    public void testColumnChangeForms() {
        // The rounds of MatViewFuzzOpGenerator.withColumnChangeForms(), which half of the rounds of
        // MatViewFuzzTest#testViewAndBaseOperations() run, draw a view ADD and DROP COLUMN, accepted and refused, that
        // only compiles, which leaves the view's columns as they are, and one whose WAL writer fails to apply the change
        // to itself after the view's sequencer took it, which changes them as the executed form does. The other rounds
        // draw the executed form only, so their draws stay those the other tests of this class pin.
        final Rnd rnd = new Rnd(42, 42);
        final int[] addCompiledOnly = new int[2];
        final int[] dropCompiledOnly = new int[2];
        final int[] addWriterApplyFailing = new int[2];
        final int[] dropWriterApplyFailing = new int[2];
        final MatViewFuzzOpGenerator.Op op = new MatViewFuzzOpGenerator.Op();
        for (int round = 0; round < ROUNDS; round++) {
            final boolean isColumnChangeFormRound = round % 2 == 0;
            final MatViewFuzzOpGenerator generator = new MatViewFuzzOpGenerator(DAY_COUNT, false);
            if (isColumnChangeFormRound) {
                generator.withColumnChangeForms();
            }
            generator.initView(rnd);
            for (int day = 0; day < DAY_COUNT; day++) {
                generator.initRows(rnd, day, op);
            }
            boolean isViewColumnAdded = false;
            for (int step = 0; step < STEPS_PER_ROUND; step++) {
                final ObjList<String> viewColumnsBefore = new ObjList<>();
                viewColumnsBefore.addAll(generator.getViewColumns());
                final boolean wasDefinitionPending = generator.isDefinitionPending();
                final boolean wasViewWalSuspended = generator.isViewWalSuspended();
                generator.next(rnd, op);
                if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN || op.kind == MatViewFuzzOpGenerator.Kind.VIEW_DROP_COLUMN) {
                    // the view's columns change exactly when the statement is not refused and executes
                    final ObjList<String> viewColumns = new ObjList<>();
                    viewColumns.addAll(viewColumnsBefore);
                    if (!op.isRefused && op.columnChangeForm != MatViewFuzzOpGenerator.COLUMN_CHANGE_COMPILED_ONLY) {
                        if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN) {
                            viewColumns.add(op.column);
                        } else {
                            viewColumns.remove(viewColumns.indexOf(op.column));
                        }
                    }
                    Assert.assertEquals(op.kind + " in the form " + op.columnChangeForm, viewColumns, generator.getViewColumns());
                    final int outcome = op.isRefused ? 1 : 0;
                    final boolean isAdd = op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN;
                    switch (op.columnChangeForm) {
                        case MatViewFuzzOpGenerator.COLUMN_CHANGE_COMPILED_ONLY ->
                                (isAdd ? addCompiledOnly : dropCompiledOnly)[outcome]++;
                        case MatViewFuzzOpGenerator.COLUMN_CHANGE_WRITER_APPLY_FAILING ->
                                (isAdd ? addWriterApplyFailing : dropWriterApplyFailing)[outcome]++;
                        default ->
                                Assert.assertEquals(MatViewFuzzOpGenerator.COLUMN_CHANGE_EXECUTED, op.columnChangeForm);
                    }
                    if (!isColumnChangeFormRound) {
                        Assert.assertEquals(MatViewFuzzOpGenerator.COLUMN_CHANGE_EXECUTED, op.columnChangeForm);
                    }
                }
                if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_RESUME_WAL && op.isSkipDefinition) {
                    generator.onDefinitionSkipped();
                }
                trackDefinitionPending(rnd, generator, op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded, step);
                isViewColumnAdded |= op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN && op.isColumnChanged();
            }
        }
        assertShare("view ADD COLUMN accepted that only compiles", addCompiledOnly[0], COLUMN_CHANGE_FORM_ACCEPTED_MIN);
        assertShare("view ADD COLUMN refused that only compiles", addCompiledOnly[1], COLUMN_CHANGE_FORM_REFUSED_MIN);
        assertShare("view DROP COLUMN accepted that only compiles", dropCompiledOnly[0], COLUMN_CHANGE_FORM_ACCEPTED_MIN);
        assertShare("view DROP COLUMN refused that only compiles", dropCompiledOnly[1], COLUMN_CHANGE_FORM_REFUSED_MIN);
        assertShare("view ADD COLUMN accepted whose WAL writer fails to apply it", addWriterApplyFailing[0], COLUMN_CHANGE_FORM_ACCEPTED_MIN);
        assertShare("view ADD COLUMN refused in the form whose WAL writer fails to apply it", addWriterApplyFailing[1], COLUMN_CHANGE_FORM_REFUSED_MIN);
        assertShare("view DROP COLUMN accepted whose WAL writer fails to apply it", dropWriterApplyFailing[0], COLUMN_CHANGE_FORM_ACCEPTED_MIN);
        assertShare("view DROP COLUMN refused in the form whose WAL writer fails to apply it", dropWriterApplyFailing[1], COLUMN_CHANGE_FORM_REFUSED_MIN);
    }

    @Test
    public void testEveryOperationAndShape() {
        final Rnd rnd = new Rnd(42, 42);
        final int[] kindCounts = new int[MatViewFuzzOpGenerator.Kind.values().length];
        int alterRefused = 0;
        int alterAccepted = 0;
        int alterReordered = 0;
        int addCast = 0;
        int addUnproduced = 0;
        int attachAfterDetach = 0;
        int reloadAfterDetach = 0;
        int insertIntoDropped = 0;
        int resumeSkip = 0;
        int resumePlain = 0;
        // an invalidation that publishes its marker first while the range task of an UPDATE or ATTACH waits in the
        // refresh queue: the forced marker, and the bare-name guard's marker after a VIEW_FULL that a view check ran and
        // with no VIEW_FULL, since the last restart or base replacement; of them, the invalidations that follow an
        // UPDATE or ATTACH
        int markerFirstBehindRangeTask = 0;
        int guardMarkerBehindRangeTaskCovered = 0;
        int guardMarkerBehindRangeTaskUncovered = 0;
        int markerFirstAfterRangeOperation = 0;
        int replaceLeavesFirstDay = 0;
        int bulkInsert = 0;
        int setExpireRefused = 0;
        int setExpireTwoColumns = 0;
        int dropColumnRefused = 0;
        int dropColumnBesidePolicy = 0;
        int positionalAlterMoved = 0;
        int positionalAlterRenamed = 0;
        int positionalAlterCountDiffers = 0;
        int positionalAlterAccepted = 0;
        int addColumnRefusedPositional = 0;
        int dropColumnRefusedPositional = 0;
        // the view ADD COLUMN, DROP COLUMN and ALTER ... AS drawn while the definition event of an earlier ALTER ... AS
        // waits in the view's WAL, which they wait for, accepted and refused
        final int[] addWhileDefinitionPending = new int[2];
        final int[] dropWhileDefinitionPending = new int[2];
        final int[] alterWhileDefinitionPending = new int[2];
        // the refresh job, and the operations around it, while a definition event waits in the view's WAL
        int refreshJobAfterBaseOnlyApply = 0;
        int secondRefreshJobOnOneDefinition = 0;
        int refreshJobWhileSuspended = 0;
        int alterAfterDeferredRefresh = 0;
        int alterRefusedBySuspension = 0;
        int resumeWalWhileDefinitionPending = 0;
        int resumeWalPastDefinition = 0;
        int refreshJobAfterResetOfAppliedDefinition = 0;
        // the boot loads of the view while a definition event waits, the operations right after one, and RESUME WAL FROM
        // TXN past an event that a boot load recorded
        int bootLoadWhileDefinitionPending = 0;
        int bootLoadWhileSuspendedShortOfDefinition = 0;
        int viewChangeOrRefreshJobAfterBootLoad = 0;
        int resumeWalPastDefinitionRecordedByBootLoad = 0;
        final int[] policyShapes = new int[5];
        final MatViewFuzzOpGenerator.Op op = new MatViewFuzzOpGenerator.Op();
        for (int round = 0; round < ROUNDS; round++) {
            final MatViewFuzzOpGenerator generator = new MatViewFuzzOpGenerator(DAY_COUNT, false);
            generator.initView(rnd);
            for (int day = 0; day < DAY_COUNT; day++) {
                Assert.assertTrue("initial rows in every day of a view without a period", generator.initRows(rnd, day, op).rowTs.size() > 0);
                Assert.assertTrue(generator.isBaseDay(day));
            }
            final boolean[] isDetached = new boolean[DAY_COUNT];
            final boolean[] isDropped = new boolean[DAY_COUNT];
            boolean hasDroppedViewColumn = false;
            boolean isViewColumnAdded = false;
            // the range task of an UPDATE or ATTACH waits in the refresh queue: no refresh job run, restart, TRUNCATE,
            // base replacement or view check came since
            boolean isRangeTaskQueued = false;
            // a VIEW_FULL was drawn, and a view check ran it, with no restart or base replacement since
            boolean isFullIssued = false;
            boolean isFullCovering = false;
            // the refresh job runs and the base-only WAL applies since the definition event that waits, and an accepted
            // ALTER ... AS whose event applied, followed by a tracker reset
            int refreshJobsOnPendingDefinition = 0;
            boolean isBaseAppliedOnPendingDefinition = false;
            boolean isAlterApplied = false;
            boolean isTrackerResetAfterAppliedAlter = false;
            // the previous operation was a boot load while a definition event waited, and a boot load recorded the event
            // that waits
            boolean isBootLoadBefore = false;
            boolean isDefinitionRecordedByBootLoad = false;
            for (int step = 0; step < STEPS_PER_ROUND; step++) {
                final ObjList<String> sqlBefore = new ObjList<>();
                sqlBefore.addAll(generator.getSqlColumns());
                final boolean wasSqlPositional = generator.isSqlPositional();
                final boolean wasDefinitionPending = generator.isDefinitionPending();
                final boolean wasViewWalSuspended = generator.isViewWalSuspended();
                generator.next(rnd, op);
                kindCounts[op.kind.ordinal()]++;
                if (wasViewWalSuspended) {
                    Assert.assertTrue(op.kind + " drawn while the view's WAL is suspended", MatViewFuzzOpGenerator.isAllowedWhileViewWalSuspended(op.kind));
                    Assert.assertNotEquals(MatViewFuzzOpGenerator.Kind.VIEW_SUSPEND_WAL, op.kind);
                } else {
                    Assert.assertNotEquals("RESUME WAL drawn while the view's WAL applies", MatViewFuzzOpGenerator.Kind.VIEW_RESUME_WAL, op.kind);
                }
                switch (op.kind) {
                    case RUN_REFRESH_JOB -> {
                        if (wasDefinitionPending) {
                            refreshJobsOnPendingDefinition++;
                            if (refreshJobsOnPendingDefinition == 2) {
                                secondRefreshJobOnOneDefinition++;
                            }
                            if (isBaseAppliedOnPendingDefinition) {
                                refreshJobAfterBaseOnlyApply++;
                                isBaseAppliedOnPendingDefinition = false;
                            }
                            if (wasViewWalSuspended) {
                                refreshJobWhileSuspended++;
                            }
                        } else if (isTrackerResetAfterAppliedAlter) {
                            refreshJobAfterResetOfAppliedDefinition++;
                            isTrackerResetAfterAppliedAlter = false;
                        }
                    }
                    case APPLY_BASE_WAL -> isBaseAppliedOnPendingDefinition |= wasDefinitionPending;
                    case RESET_VIEW_TRACKER ->
                            isTrackerResetAfterAppliedAlter |= isAlterApplied && !wasDefinitionPending;
                    case VIEW_ALTER_AS -> {
                        Assert.assertEquals("ALTER ... AS refused by the suspension exactly while the view's WAL is suspended short of a definition event",
                                wasViewWalSuspended && wasDefinitionPending, op.isRefusedBySuspension);
                        if (op.isRefusedBySuspension) {
                            alterRefusedBySuspension++;
                        } else if (wasDefinitionPending && refreshJobsOnPendingDefinition > 0) {
                            alterAfterDeferredRefresh++;
                        }
                    }
                    case VIEW_RESUME_WAL -> {
                        Assert.assertTrue(wasViewWalSuspended);
                        Assert.assertFalse(generator.isViewWalSuspended());
                        Assert.assertTrue("RESUME WAL FROM TXN past a definition event drawn only while one waits", wasDefinitionPending || !op.isSkipDefinition);
                        if (op.isSkipDefinition) {
                            resumeWalPastDefinition++;
                            if (isDefinitionRecordedByBootLoad) {
                                resumeWalPastDefinitionRecordedByBootLoad++;
                            }
                        } else if (wasDefinitionPending) {
                            resumeWalWhileDefinitionPending++;
                        }
                    }
                    case VIEW_SUSPEND_WAL -> Assert.assertTrue(generator.isViewWalSuspended());
                    case BOOT_LOAD -> {
                        // the load applies nothing, so the generator's state stays
                        Assert.assertEquals(wasDefinitionPending, generator.isDefinitionPending());
                        Assert.assertEquals(wasViewWalSuspended, generator.isViewWalSuspended());
                        Assert.assertEquals(sqlBefore, generator.getSqlColumns());
                        if (wasDefinitionPending) {
                            bootLoadWhileDefinitionPending++;
                            isDefinitionRecordedByBootLoad = true;
                            if (wasViewWalSuspended) {
                                bootLoadWhileSuspendedShortOfDefinition++;
                            }
                        }
                    }
                    default -> {
                    }
                }
                switch (op.kind) {
                    case VIEW_ADD_COLUMN, VIEW_DROP_COLUMN, VIEW_ALTER_AS, RUN_REFRESH_JOB -> {
                        if (isBootLoadBefore && wasDefinitionPending) {
                            viewChangeOrRefreshJobAfterBootLoad++;
                        }
                    }
                    default -> {
                    }
                }
                isBootLoadBefore = op.kind == MatViewFuzzOpGenerator.Kind.BOOT_LOAD && wasDefinitionPending;
                if (wasDefinitionPending) {
                    final int outcome = op.isRefused ? 1 : 0;
                    switch (op.kind) {
                        case VIEW_ADD_COLUMN -> addWhileDefinitionPending[outcome]++;
                        case VIEW_DROP_COLUMN -> dropWhileDefinitionPending[outcome]++;
                        case VIEW_ALTER_AS -> alterWhileDefinitionPending[outcome]++;
                        default -> {
                        }
                    }
                }
                switch (op.kind) {
                    case VIEW_ALTER_AS -> {
                        if (op.isRefused) {
                            Assert.assertEquals("a refused ALTER ... AS must keep the SQL", sqlBefore, generator.getSqlColumns());
                            Assert.assertEquals(wasSqlPositional, generator.isSqlPositional());
                        } else {
                            Assert.assertEquals(op.sqlColumns, generator.getSqlColumns());
                            Assert.assertEquals(op.isPositional, generator.isSqlPositional());
                        }
                        if (op.isPositional) {
                            Assert.assertFalse(
                                    "a SQL that copies by position on a view that dropped a column, outside a round of forPositionalAfterDropRound()",
                                    hasDroppedViewColumn
                            );
                            Assert.assertTrue("a SQL that copies by position without an aggregate: " + op.sqlColumns, hasCatalogueColumn(op.sqlColumns));
                            final ObjList<String> viewColumns = generator.getViewColumns();
                            if (!op.isRefused) {
                                positionalAlterAccepted++;
                                Assert.assertEquals("an accepted SQL that copies by position has the view's columns", viewColumns, op.sqlColumns);
                            } else if (op.sqlColumns.size() != viewColumns.size()) {
                                positionalAlterCountDiffers++;
                            } else {
                                boolean isEveryColumnInView = true;
                                for (int i = 0, n = op.sqlColumns.size(); i < n; i++) {
                                    isEveryColumnInView &= viewColumns.indexOf(op.sqlColumns.getQuick(i)) > -1;
                                }
                                if (isEveryColumnInView) {
                                    positionalAlterMoved++;
                                } else {
                                    positionalAlterRenamed++;
                                }
                            }
                        } else {
                            if (op.isRefused) {
                                alterRefused++;
                            } else {
                                alterAccepted++;
                            }
                            if (!op.sqlColumns.getQuick(0).equals(MatViewFuzzOpGenerator.TS) || !op.sqlColumns.getQuick(1).equals(MatViewFuzzOpGenerator.SYM)) {
                                alterReordered++;
                            }
                        }
                    }
                    case VIEW_ADD_COLUMN -> {
                        Assert.assertEquals("view ADD COLUMN refused exactly while the SQL copies by position", generator.isSqlPositional(), op.isRefused);
                        if (op.isRefused) {
                            addColumnRefusedPositional++;
                            Assert.assertTrue("a refused ADD COLUMN keeps the view's columns", generator.getViewColumns().indexOf(op.column) < 0);
                        } else {
                            Assert.assertTrue(generator.getViewColumns().indexOf(op.column) > -1);
                        }
                        final int catalogueIndex = MatViewFuzzOpGenerator.catalogueIndex(op.column);
                        if (catalogueIndex < 0) {
                            addUnproduced++;
                        } else if (!MatViewFuzzOpGenerator.CATALOGUE_VIEW_TYPES[catalogueIndex][0].equals(op.columnType)) {
                            addCast++;
                        }
                    }
                    case BASE_DETACH_PARTITION -> isDetached[op.day] = true;
                    case BASE_ATTACH_PARTITION -> {
                        Assert.assertTrue("ATTACH of a partition that did not detach: " + op.day, isDetached[op.day]);
                        isDetached[op.day] = false;
                        attachAfterDetach++;
                    }
                    case BASE_TRUNCATE_ATTACH_UPDATE -> {
                        Assert.assertTrue("reload of a partition that did not detach: " + op.day, isDetached[op.day]);
                        isDetached[op.day] = false;
                        for (int d = 0; d < DAY_COUNT; d++) {
                            isDropped[d] = d != op.day;
                        }
                        Assert.assertTrue(generator.isBaseDay(op.day));
                        reloadAfterDetach++;
                    }
                    case BASE_DROP_PARTITION_LIST -> isDropped[op.day] = true;
                    case INSERT -> {
                        if (op.rowTs.size() >= 20) {
                            bulkInsert++;
                        }
                        for (int i = 0, n = op.rowTs.size(); i < n; i++) {
                            final int day = (int) (op.rowTs.getQuick(i) / Micros.DAY_MICROS);
                            if (isDropped[day]) {
                                insertIntoDropped++;
                                isDropped[day] = false;
                            }
                            // a row recreates the partition, so its detached copy no longer attaches
                            isDetached[day] = false;
                        }
                    }
                    case VIEW_SET_EXPIRE -> {
                        if (op.isRefused) {
                            setExpireRefused++;
                            Assert.assertTrue("a refused SET EXPIRE reads a column the view lacks: " + op.policy,
                                    generator.getViewColumns().indexOf(op.column) < 0);
                        } else {
                            for (int i = 0, n = op.policyColumns.size(); i < n; i++) {
                                Assert.assertTrue("a policy reads a column the view has: " + op.policy,
                                        generator.getViewColumns().indexOf(op.policyColumns.getQuick(i)) > -1);
                            }
                            Assert.assertEquals(op.policyColumns, generator.getPolicyColumns());
                            Assert.assertEquals(op.expireClause, generator.getExpireClause());
                        }
                        if (op.policyColumns.size() == 2) {
                            setExpireTwoColumns++;
                        }
                        if (op.policy.startsWith("WHEN ") && op.policy.contains(" OVER ")) {
                            policyShapes[0]++;
                        } else if (op.policy.startsWith("WHEN ")) {
                            policyShapes[1]++;
                        } else if (op.policy.startsWith("KEEP LATEST ")) {
                            policyShapes[2]++;
                        } else if (op.policy.startsWith("KEEP HIGHEST ") || op.policy.startsWith("KEEP LOWEST ")) {
                            policyShapes[3]++;
                        } else if (op.policy.matches("KEEP [0-9]+ (HIGHEST|LOWEST) .*")) {
                            policyShapes[4]++;
                        } else {
                            Assert.fail("unexpected policy: " + op.policy);
                        }
                        if (op.isProbed != (op.policy.startsWith("KEEP ") || op.policy.contains(" OVER "))) {
                            Assert.fail("a KEEP or window policy has a read probe: " + op.policy);
                        }
                    }
                    case VIEW_DROP_EXPIRE -> {
                        Assert.assertNull(generator.getExpireClause());
                        Assert.assertEquals(0, generator.getPolicyColumns().size());
                    }
                    case VIEW_DROP_COLUMN -> {
                        if (op.isRefused) {
                            if (generator.getPolicyColumns().indexOf(op.column) > -1) {
                                dropColumnRefused++;
                            } else {
                                Assert.assertTrue("view DROP COLUMN refused while the SQL maps by name", generator.isSqlPositional());
                                dropColumnRefusedPositional++;
                            }
                            Assert.assertTrue("a refused DROP COLUMN keeps the column", generator.getViewColumns().indexOf(op.column) > -1);
                        } else {
                            Assert.assertFalse("view DROP COLUMN accepted while the SQL copies by position", generator.isSqlPositional());
                            Assert.assertTrue(generator.getViewColumns().indexOf(op.column) < 0);
                            hasDroppedViewColumn = true;
                            if (generator.getExpireClause() != null) {
                                dropColumnBesidePolicy++;
                            }
                        }
                    }
                    case VIEW_RESUME -> {
                        if (op.isSkipBacklog) {
                            resumeSkip++;
                        } else {
                            resumePlain++;
                        }
                    }
                    case BASE_REPLACE, BASE_REPLACE_FULL_RESTART, BASE_REPLACE_RESUME_RESTART -> {
                        boolean hasFirstDay = false;
                        for (int i = 0, n = op.rowTs.size(); i < n; i++) {
                            hasFirstDay |= op.rowTs.getQuick(i) < Micros.DAY_MICROS;
                        }
                        if (!hasFirstDay) {
                            replaceLeavesFirstDay++;
                        }
                        for (int d = 0; d < DAY_COUNT; d++) {
                            isDetached[d] = false;
                            isDropped[d] = false;
                        }
                    }
                    case BASE_TRUNCATE -> {
                        for (int d = 0; d < DAY_COUNT; d++) {
                            isDropped[d] = true;
                        }
                    }
                    default -> {
                    }
                }
                switch (op.kind) {
                    // an UPDATE of a day the base holds no partition of queues no range
                    case BASE_UPDATE -> isRangeTaskQueued |= generator.isBaseDay(op.day);
                    case BASE_ATTACH_PARTITION -> isRangeTaskQueued = true;
                    case VIEW_INVALIDATE ->
                            Assert.assertNotEquals(MatViewFuzzOpGenerator.INVALIDATE_NONE, op.invalidationShape);
                    case RUN_REFRESH_JOB, BASE_TRUNCATE, BASE_TRUNCATE_ATTACH_UPDATE -> isRangeTaskQueued = false;
                    case VIEW_FULL -> isFullIssued = true;
                    case RESTART, BOOT_LOAD, BASE_REPLACE, BASE_REPLACE_FULL_RESTART, BASE_REPLACE_RESUME_RESTART -> {
                        isRangeTaskQueued = false;
                        isFullIssued = false;
                        isFullCovering = false;
                    }
                    default -> {
                    }
                }
                switch (op.kind) {
                    case BASE_UPDATE, BASE_ATTACH_PARTITION, VIEW_INVALIDATE -> {
                        if (isRangeTaskQueued) {
                            switch (op.invalidationShape) {
                                case MatViewFuzzOpGenerator.INVALIDATE_MARKER_FIRST -> markerFirstBehindRangeTask++;
                                case MatViewFuzzOpGenerator.INVALIDATE_GUARD_MARKER -> {
                                    if (isFullCovering) {
                                        guardMarkerBehindRangeTaskCovered++;
                                    } else if (!isFullIssued) {
                                        guardMarkerBehindRangeTaskUncovered++;
                                    }
                                }
                                default -> {
                                }
                            }
                            if (op.kind != MatViewFuzzOpGenerator.Kind.VIEW_INVALIDATE && op.invalidationShape != MatViewFuzzOpGenerator.INVALIDATE_NONE) {
                                markerFirstAfterRangeOperation++;
                            }
                        }
                    }
                    default -> {
                    }
                }
                if (step % CHECK_STEPS == CHECK_STEPS - 1) {
                    // the view check drains the queues, which runs the range tasks and a FULL refresh
                    isRangeTaskQueued = false;
                    isFullCovering |= isFullIssued;
                    isFullIssued = false;
                }
                // the view's columns always start with ts and sym, which no statement drops
                Assert.assertEquals(MatViewFuzzOpGenerator.TS, generator.getViewColumns().getQuick(0));
                Assert.assertEquals(MatViewFuzzOpGenerator.SYM, generator.getViewColumns().getQuick(1));
                if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_RESUME_WAL && op.isSkipDefinition) {
                    // the fuzz skips the event when it is the view's only transaction that the WAL apply has not
                    // applied, which this takes as always
                    generator.onDefinitionSkipped();
                }
                trackDefinitionPending(rnd, generator, op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded, step);
                if (!generator.isDefinitionPending()) {
                    if (wasDefinitionPending) {
                        isAlterApplied = true;
                        isTrackerResetAfterAppliedAlter = false;
                    }
                    refreshJobsOnPendingDefinition = 0;
                    isBaseAppliedOnPendingDefinition = false;
                    isDefinitionRecordedByBootLoad = false;
                } else if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ALTER_AS && !op.isRefused) {
                    // another definition event waits now, so the shapes start over
                    refreshJobsOnPendingDefinition = 0;
                    isBaseAppliedOnPendingDefinition = false;
                    isDefinitionRecordedByBootLoad = false;
                }
                isViewColumnAdded |= op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN && !op.isRefused;
            }
        }

        assertKindShares(kindCounts, false, false);
        assertShare("refresh job after the apply of the base's WAL alone while a definition event waits", refreshJobAfterBaseOnlyApply, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("second refresh job on one pending definition event", secondRefreshJobOnOneDefinition, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("refresh job while the view's WAL is suspended short of a definition event", refreshJobWhileSuspended, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("ALTER ... AS after a refresh job deferred on a pending definition event", alterAfterDeferredRefresh, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("ALTER ... AS refused while the view's WAL is suspended short of a definition event", alterRefusedBySuspension, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("RESUME WAL while a definition event waits", resumeWalWhileDefinitionPending, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("RESUME WAL FROM TXN past a definition event", resumeWalPastDefinition, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("tracker reset after a definition event applied, then the refresh job", refreshJobAfterResetOfAppliedDefinition, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("boot load while a definition event waits", bootLoadWhileDefinitionPending, DEFINITION_WINDOW_SHAPE_MIN);
        assertShare("boot load while the view's WAL is suspended short of a definition event", bootLoadWhileSuspendedShortOfDefinition, BOOT_LOAD_WHILE_SUSPENDED_MIN);
        assertShare(
                "view ADD or DROP COLUMN, ALTER ... AS or refresh job right after a boot load, the definition event still waiting",
                viewChangeOrRefreshJobAfterBootLoad,
                DEFINITION_WINDOW_SHAPE_MIN
        );
        assertShare(
                "RESUME WAL FROM TXN past a definition event recorded by a boot load",
                resumeWalPastDefinitionRecordedByBootLoad,
                RESUME_WAL_PAST_BOOT_LOADED_DEFINITION_MIN
        );
        final int detachCount = kindCounts[MatViewFuzzOpGenerator.Kind.BASE_DETACH_PARTITION.ordinal()];
        assertShare("ATTACH of a partition the round detached, of " + detachCount + " DETACH", attachAfterDetach, detachCount / 4);
        assertShare("reload of a partition the round detached, of " + detachCount + " DETACH", reloadAfterDetach, detachCount / 8);
        assertShare("ALTER ... AS refused by the same-position rule", alterRefused, scaledMin(100));
        assertShare("ALTER ... AS accepted", alterAccepted, scaledMin(100));
        assertShare("ALTER ... AS with ts and sym moved", alterReordered, scaledMin(100));
        assertShare("view ADD COLUMN under a cast type", addCast, scaledMin(50));
        assertShare("view ADD COLUMN that no SQL produces", addUnproduced, scaledMin(50));
        assertShare("row that recreates a dropped partition", insertIntoDropped, scaledMin(100));
        assertShare("RESUME SKIP BACKLOG", resumeSkip, scaledMin(50));
        assertShare("plain RESUME", resumePlain, scaledMin(100));
        assertShare("forced invalidation marker published while a range task waits", markerFirstBehindRangeTask, scaledMin(MARKER_FIRST_SHAPE_MIN));
        assertShare(
                "bare-name guard's invalidation marker published while a range task waits, after a covering FULL",
                guardMarkerBehindRangeTaskCovered,
                scaledMin(MARKER_FIRST_SHAPE_MIN)
        );
        assertShare(
                "bare-name guard's invalidation marker published while a range task waits, without a FULL",
                guardMarkerBehindRangeTaskUncovered,
                scaledMin(MARKER_FIRST_SHAPE_MIN)
        );
        assertShare(
                "invalidation marker published right after an UPDATE or ATTACH applied",
                markerFirstAfterRangeOperation,
                scaledMin(MARKER_FIRST_SHAPE_MIN)
        );
        assertShare("base replacement without the first day", replaceLeavesFirstDay, scaledMin(50));
        assertShare("bulk INSERT", bulkInsert, scaledMin(100));
        assertShare("SET EXPIRE refused over a column the view lacks", setExpireRefused, scaledMin(100));
        assertShare("SET EXPIRE over two columns", setExpireTwoColumns, scaledMin(50));
        assertShare("SET EXPIRE of a window WHEN policy", policyShapes[0], scaledMin(100));
        assertShare("SET EXPIRE of a scalar WHEN policy", policyShapes[1], scaledMin(100));
        assertShare("SET EXPIRE of a KEEP LATEST policy", policyShapes[2], scaledMin(100));
        assertShare("SET EXPIRE of a KEEP HIGHEST or LOWEST policy", policyShapes[3], scaledMin(100));
        assertShare("SET EXPIRE of a KEEP N HIGHEST or LOWEST policy", policyShapes[4], scaledMin(100));
        assertShare("view DROP COLUMN refused by the EXPIRE ROWS policy", dropColumnRefused, scaledMin(100));
        assertShare("view DROP COLUMN of a column the EXPIRE ROWS policy does not read", dropColumnBesidePolicy, scaledMin(100));
        assertShare("ALTER ... AS copying by position refused for a moved column", positionalAlterMoved, scaledMin(POSITIONAL_ALTER_MIN));
        assertShare("ALTER ... AS copying by position refused for a renamed column", positionalAlterRenamed, scaledMin(POSITIONAL_ALTER_MIN));
        assertShare("ALTER ... AS copying by position refused on the column count", positionalAlterCountDiffers, scaledMin(POSITIONAL_ALTER_MIN));
        assertShare("ALTER ... AS copying by position accepted", positionalAlterAccepted, scaledMin(POSITIONAL_ALTER_MIN));
        assertShare("view ADD COLUMN refused while the SQL copies by position", addColumnRefusedPositional, scaledMin(POSITIONAL_ALTER_MIN));
        assertShare("view DROP COLUMN refused while the SQL copies by position", dropColumnRefusedPositional, scaledMin(POSITIONAL_ALTER_MIN));
        assertShare("view ADD COLUMN accepted while a definition event is pending", addWhileDefinitionPending[0], scaledMin(DEFINITION_PENDING_MIN));
        assertShare("view DROP COLUMN accepted while a definition event is pending", dropWhileDefinitionPending[0], scaledMin(DEFINITION_PENDING_MIN));
        // the draws of the operations that meet a pending definition event, which take no view column change, leave this
        // shape below its share of SCALED_MIN_ROUNDS rounds, so its minimum is not scaled
        assertShare(
                "view ADD or DROP COLUMN refused while a definition event is pending",
                addWhileDefinitionPending[1] + dropWhileDefinitionPending[1],
                DEFINITION_PENDING_MIN
        );
        assertShare("ALTER ... AS accepted while a definition event is pending", alterWhileDefinitionPending[0], scaledMin(DEFINITION_PENDING_MIN));
        assertShare("ALTER ... AS refused while a definition event is pending", alterWhileDefinitionPending[1], scaledMin(DEFINITION_PENDING_MIN));

        // rounds of a period view
        final int[] periodKindCounts = new int[MatViewFuzzOpGenerator.Kind.values().length];
        int gapDayCount = 0;
        int gapDayFirings = 0;
        int lateRowsIntoGapDay = 0;
        int updatesOfCompleteDay = 0;
        int reloadsOfCompleteDay = 0;
        int periodRefreshOverEmptyDayWithQueuedRange = 0;
        // the refresh job, which runs the range refresh of a period timer firing, and RESUME WAL, while a definition
        // event waits in the view's WAL
        int periodRefreshThenRefreshJobOnPendingDefinition = 0;
        int periodViewResumeWalWhileDefinitionPending = 0;
        for (int round = 0; round < ROUNDS; round++) {
            final MatViewFuzzOpGenerator generator = new MatViewFuzzOpGenerator(DAY_COUNT, true);
            generator.initView(rnd);
            for (int day = 0; day < DAY_COUNT; day++) {
                final int rowCount = generator.initRows(rnd, day, op).rowTs.size();
                Assert.assertFalse("the first day is never a gap day", day == 0 && generator.isGapDay(day));
                Assert.assertEquals("initial rows in every day but the gap days", !generator.isGapDay(day), rowCount > 0);
                Assert.assertEquals(!generator.isGapDay(day), generator.isBaseDay(day));
                if (generator.isGapDay(day)) {
                    gapDayCount++;
                }
            }
            // the range of an UPDATE or ATTACH of a complete day waits in the view's cache: no incremental refresh,
            // FULL, TRUNCATE or base replacement came since
            boolean isRangeQueued = false;
            // the round added a view column, after which the fuzz applies the view's WAL before a view DROP PARTITION
            boolean isViewColumnAdded = false;
            // the range refresh of a period timer firing waits in the refresh queue: no refresh job run, restart, view
            // check or operation that drains the queues came since
            boolean isPeriodRefreshQueued = false;
            for (int step = 0; step < STEPS_PER_ROUND; step++) {
                final int completeDays = generator.getCompleteDays();
                final boolean wasDefinitionPending = generator.isDefinitionPending();
                final boolean wasViewWalSuspended = generator.isViewWalSuspended();
                generator.next(rnd, op);
                periodKindCounts[op.kind.ordinal()]++;
                for (int i = 0, n = op.rowTs.size(); i < n; i++) {
                    final int day = (int) (op.rowTs.getQuick(i) / Micros.DAY_MICROS);
                    Assert.assertFalse("a row on a gap day whose period has not ended", generator.isGapDay(day) && day >= completeDays);
                    if (generator.isGapDay(day) && op.kind == MatViewFuzzOpGenerator.Kind.INSERT) {
                        lateRowsIntoGapDay++;
                    }
                }
                switch (op.kind) {
                    case BASE_UPDATE -> {
                        if (op.day < completeDays) {
                            updatesOfCompleteDay++;
                            isRangeQueued |= generator.isBaseDay(op.day);
                        }
                    }
                    case BASE_ATTACH_PARTITION -> isRangeQueued |= op.day < completeDays;
                    case BASE_TRUNCATE_ATTACH_UPDATE -> {
                        // the TRUNCATE drops the ranges queued before it, and the reload queues the day's
                        Assert.assertTrue("reload of a day whose period has not ended: " + op.day, op.day < completeDays);
                        reloadsOfCompleteDay++;
                        isRangeQueued = true;
                    }
                    // the EVERY firing, a rebuild, the TRUNCATE cut and a new base
                    case RUN_REFRESH_JOB, VIEW_FULL, BASE_TRUNCATE, BASE_REPLACE, BASE_REPLACE_FULL_RESTART,
                         BASE_REPLACE_RESUME_RESTART -> isRangeQueued = false;
                    case VIEW_PERIOD_REFRESH -> {
                        Assert.assertEquals("a firing must complete the next day", completeDays, op.day);
                        Assert.assertEquals(completeDays + 1, generator.getCompleteDays());
                        if (generator.isGapDay(op.day)) {
                            Assert.assertFalse("a gap day holds no base partition when its period ends", generator.isBaseDay(op.day));
                            gapDayFirings++;
                        }
                        if (isRangeQueued && !generator.isBaseDay(op.day)) {
                            periodRefreshOverEmptyDayWithQueuedRange++;
                        }
                    }
                    default -> {
                    }
                }
                switch (op.kind) {
                    case VIEW_PERIOD_REFRESH -> isPeriodRefreshQueued = true;
                    case RUN_REFRESH_JOB -> {
                        if (wasDefinitionPending && isPeriodRefreshQueued) {
                            periodRefreshThenRefreshJobOnPendingDefinition++;
                        }
                        isPeriodRefreshQueued = false;
                    }
                    // a restart loses the queued tasks, and these base replacements drain the queues first
                    case RESTART, BOOT_LOAD, BASE_REPLACE_FULL_RESTART, BASE_REPLACE_RESUME_RESTART ->
                            isPeriodRefreshQueued = false;
                    case VIEW_RESUME_WAL -> {
                        if (wasDefinitionPending && !op.isSkipDefinition) {
                            periodViewResumeWalWhileDefinitionPending++;
                        }
                    }
                    default -> {
                    }
                }
                if (step % CHECK_STEPS == CHECK_STEPS - 1) {
                    // the view check
                    isRangeQueued = false;
                    isPeriodRefreshQueued = false;
                }
                if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_RESUME_WAL && op.isSkipDefinition) {
                    generator.onDefinitionSkipped();
                }
                trackDefinitionPending(rnd, generator, op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded, step);
                isViewColumnAdded |= op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN && !op.isRefused;
                Assert.assertTrue(generator.getCompleteDays() <= DAY_COUNT);
            }
        }
        assertKindShares(periodKindCounts, true, false);
        assertShare("gap day", gapDayCount, ROUNDS);
        assertShare("period timer firing over a gap day", gapDayFirings, ROUNDS);
        assertShare("late row into a gap day whose period ended", lateRowsIntoGapDay, scaledMin(200));
        assertShare("UPDATE of a complete day", updatesOfCompleteDay, scaledMin(500));
        assertShare("reload of a complete day", reloadsOfCompleteDay, scaledMin(50));
        assertShare(
                "period timer firing over a day without a base partition while the range of an UPDATE or ATTACH of a complete day is queued",
                periodRefreshOverEmptyDayWithQueuedRange,
                scaledMin(50)
        );
        assertShare(
                "period timer firing, then the refresh job while a definition event waits",
                periodRefreshThenRefreshJobOnPendingDefinition,
                DEFINITION_WINDOW_SHAPE_MIN
        );
        assertShare("RESUME WAL of a period view while a definition event waits", periodViewResumeWalWhileDefinitionPending, DEFINITION_WINDOW_SHAPE_MIN);
    }

    @Test
    public void testRestartShapesOverViewWal() {
        // The shapes that the load of a view's state at a restart needs, over the rounds of a view without a period and
        // of a period view: each class of the transaction logs' part size; a view state event that waits in the view's
        // WAL, then a view operation that writes no view state, then RESTART; the same with the event of a RESUME, the
        // shape that found the restart's load of a stale state file; and, in a round that keeps the transaction logs in
        // parts, an accepted view column change, a WAL purge and a view operation that writes no view state, then
        // RESTART, which puts the restart above the purged txn-log parts. A shape counts only when the fuzz runs it: no
        // view check, which applies the view's WAL, and no operation that applies it, see isViewWalApplied(), comes
        // between the view state event, or the purge shape's operation without view state, and the RESTART.
        // A view state event waits in the view's WAL after RUN_REFRESH_JOB ran the task that VIEW_INVALIDATE, VIEW_FULL
        // or VIEW_PERIOD_REFRESH queued, which a RESTART loses; after a RESUME of a view that VIEW_INVALIDATE and
        // RUN_REFRESH_JOB made invalid, since a RESUME of a valid view writes nothing; and after
        // BASE_REPLACE_RESUME_RESTART. The task of BACKLOG_UPDATE writes an event only when the base's WAL applied
        // commits since the view's refresh, which the generator does not follow, so it counts for none. A RUN_REFRESH_JOB
        // can write a refresh commit above the operation without view state, so the shape starts over at its view state
        // event, and a RESUME event no longer counts. The fuzz also drains the queues after an operation at random,
        // which these counts leave out, as the other counts of this class do.
        final Rnd rnd = new Rnd(42, 42);
        final int[] partSizeClasses = new int[3];
        int stateOpThenRestart = 0;
        int resumeThenRestart = 0;
        int purgeThenRestart = 0;
        final MatViewFuzzOpGenerator.Op op = new MatViewFuzzOpGenerator.Op();
        for (int round = 0; round < RESTART_SHAPE_ROUNDS; round++) {
            final int partSize = MatViewFuzzOpGenerator.pickSeqPartTxnCount(rnd);
            Assert.assertTrue("part size out of range: " + partSize, partSize > -1 && partSize < 6);
            partSizeClasses[Math.min(partSize, 2)]++;
            final MatViewFuzzOpGenerator generator = new MatViewFuzzOpGenerator(DAY_COUNT, round >= RESTART_SHAPE_ROUNDS / 2);
            generator.initView(rnd);
            for (int day = 0; day < DAY_COUNT; day++) {
                generator.initRows(rnd, day, op);
            }
            // the round added a view column, after which the fuzz applies the view's WAL before a view DROP PARTITION
            boolean isViewColumnAdded = false;
            // 1: a view state event waits in the view's WAL, 2: then a view operation without view state
            int stateOpStage = 0;
            // the same for the event of a RESUME
            int resumeStage = 0;
            // 1: an accepted view column change, 2: then a WAL purge, 3: then a view operation without view state
            int purgeStage = 0;
            // a queued task writes a view state event when RUN_REFRESH_JOB runs it
            boolean isStateTaskQueued = false;
            // VIEW_INVALIDATE queued the invalidation of a valid view
            boolean isInvalidationQueued = false;
            // RUN_REFRESH_JOB ran that invalidation, so a RESUME writes its event
            boolean isInvalidatedByForce = false;
            // a base replacement or a FULL may have left the view invalid or a FULL pending, so no invalidation, RESUME
            // or period firing counts until the view check
            boolean isValidityUnknown = false;
            for (int step = 0; step < STEPS_PER_ROUND; step++) {
                final boolean wasDefinitionPending = generator.isDefinitionPending();
                final boolean wasViewWalSuspended = generator.isViewWalSuspended();
                generator.next(rnd, op);
                if (isViewWalApplied(op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded)) {
                    stateOpStage = 0;
                    resumeStage = 0;
                    if (purgeStage == 3) {
                        purgeStage = 2;
                    }
                } else if (isViewOperationWithoutState(op)) {
                    if (stateOpStage == 1) {
                        stateOpStage = 2;
                    }
                    if (resumeStage == 1) {
                        resumeStage = 2;
                    }
                    if (purgeStage == 2) {
                        purgeStage = 3;
                    }
                }
                switch (op.kind) {
                    case VIEW_INVALIDATE, BASE_UPDATE, BASE_ATTACH_PARTITION -> {
                        // a forced invalidation, of a VIEW_INVALIDATE or after an UPDATE or ATTACH; the bare-name guard's
                        // marker leaves the view valid when the last FULL refresh covers it, which this does not follow,
                        // so it counts for none
                        final boolean isForced = op.kind == MatViewFuzzOpGenerator.Kind.VIEW_INVALIDATE
                                ? op.invalidationShape != MatViewFuzzOpGenerator.INVALIDATE_GUARD_MARKER
                                : op.invalidationShape == MatViewFuzzOpGenerator.INVALIDATE_MARKER_FIRST;
                        if (isForced && !isInvalidatedByForce && !isValidityUnknown) {
                            isInvalidationQueued = true;
                            isStateTaskQueued = true;
                        }
                    }
                    case VIEW_FULL -> {
                        isStateTaskQueued = true;
                        isInvalidationQueued = false;
                        isInvalidatedByForce = false;
                        isValidityUnknown = true;
                    }
                    case VIEW_PERIOD_REFRESH -> {
                        // the firing queues no refresh of a view that is invalid or about to go invalid
                        if (!isInvalidationQueued && !isInvalidatedByForce && !isValidityUnknown) {
                            isStateTaskQueued = true;
                        }
                    }
                    case RUN_REFRESH_JOB -> {
                        if (isStateTaskQueued || stateOpStage == 2) {
                            stateOpStage = 1;
                        }
                        resumeStage = 0;
                        isStateTaskQueued = false;
                        if (isInvalidationQueued) {
                            isInvalidationQueued = false;
                            isInvalidatedByForce = true;
                        }
                    }
                    case VIEW_RESUME -> {
                        if (isInvalidatedByForce) {
                            isInvalidatedByForce = false;
                            stateOpStage = 1;
                            resumeStage = 1;
                        }
                    }
                    case BASE_REPLACE_RESUME_RESTART -> {
                        // the operation drains the queues before its RESUME, and restarts after it
                        isStateTaskQueued = false;
                        isInvalidationQueued = false;
                        isInvalidatedByForce = false;
                        stateOpStage = 1;
                        resumeStage = 1;
                    }
                    case BASE_REPLACE, BASE_REPLACE_FULL_RESTART -> {
                        if (op.kind == MatViewFuzzOpGenerator.Kind.BASE_REPLACE_FULL_RESTART) {
                            // the operation drains the queues before its FULL
                            isStateTaskQueued = false;
                        }
                        isInvalidationQueued = false;
                        isInvalidatedByForce = false;
                        isValidityUnknown = true;
                    }
                    case VIEW_ADD_COLUMN, VIEW_DROP_COLUMN -> {
                        if (!op.isRefused) {
                            purgeStage = 1;
                        }
                    }
                    case PURGE_WAL -> {
                        // the purge deletes txn-log parts only of a log kept in parts
                        if (purgeStage == 1 && partSize > 0) {
                            purgeStage = 2;
                        }
                    }
                    case RESTART -> {
                        if (stateOpStage == 2) {
                            stateOpThenRestart++;
                            stateOpStage = 0;
                        }
                        if (resumeStage == 2) {
                            resumeThenRestart++;
                            resumeStage = 0;
                        }
                        if (purgeStage == 3) {
                            purgeThenRestart++;
                            purgeStage = 0;
                        }
                        // the restart loses the queued tasks
                        isStateTaskQueued = false;
                        isInvalidationQueued = false;
                    }
                    case BOOT_LOAD -> {
                        // the boot load loses the queued tasks too, and applies nothing, so the shapes go on
                        isStateTaskQueued = false;
                        isInvalidationQueued = false;
                    }
                    default -> {
                    }
                }
                if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_RESUME_WAL && op.isSkipDefinition) {
                    generator.onDefinitionSkipped();
                }
                trackDefinitionPending(rnd, generator, op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded, step);
                isViewColumnAdded |= op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN && !op.isRefused;
                if (step % CHECK_STEPS == CHECK_STEPS - 1) {
                    // the view check drains the queues, which applies the view's WAL, and leaves the view valid
                    stateOpStage = 0;
                    resumeStage = 0;
                    if (purgeStage == 3) {
                        purgeStage = 2;
                    }
                    isStateTaskQueued = false;
                    isInvalidationQueued = false;
                    isInvalidatedByForce = false;
                    isValidityUnknown = false;
                }
            }
        }
        assertShare("transaction logs in one file", partSizeClasses[0], 1_000);
        assertShare("transaction logs in parts of one transaction", partSizeClasses[1], 1_000);
        assertShare("transaction logs in parts of two to five transactions", partSizeClasses[2], 1_000);
        assertShare("view state event, view operation without view state, RESTART", stateOpThenRestart, STATE_OP_THEN_RESTART_MIN);
        assertShare("RESUME event, view operation without view state, RESTART", resumeThenRestart, RESUME_THEN_RESTART_MIN);
        assertShare("view column change, WAL purge, view operation without view state, RESTART", purgeThenRestart, PURGE_THEN_RESTART_MIN);
    }

    @Test
    public void testBareNameRoundShapes() {
        // The shapes a bare-name round, which MatViewFuzzTest#testBareNameSwitchResume() runs, has to keep drawing:
        // every operation of the round and no other; a switch of the bare count while the view is invalid, which RESUME
        // refuses, plain and with SKIP BACKLOG, until ALTER ... AS writes count(), after which RESUME accepts the view;
        // a switch that a FULL then covers, after which RESUME accepts the invalid view, which still calls count bare
        // and reads the base's column; RESUME refused on the compile; ALTER ... AS to count() and to the qualified
        // column, and one refused for a qualified column the base lacks; and the view's rows mixed by such an ALTER. A
        // raced switch of the bare count, with every racer and with a FULL among its racers, and a raced change under
        // count(), which switches nothing. A deferred view's first build racing the round's first switch, which leaves
        // the view invalid with the switch standing. A second view created while a raced DROP applies, built before the
        // change by a later racer and built after it, and its CREATE refused while a raced ADD applies; ALTER ... AS
        // from count() to the bare count while a raced DROP applies, which switches the view's SQL, and refused while a
        // raced ADD applies.
        final Rnd rnd = new Rnd(42, 42);
        final int[] kindCounts = new int[MatViewFuzzOpGenerator.Kind.values().length];
        int resumeRefusedOnSwitchPlain = 0;
        int resumeRefusedOnSwitchSkip = 0;
        int resumeRefusedOnCompile = 0;
        int alterToCall = 0;
        int alterToQualified = 0;
        int alterRefused = 0;
        int alterMixingReadings = 0;
        int recoveredByAlter = 0;
        int resumedAfterCoveringFull = 0;
        final int[] racerCounts = new int[MatViewFuzzOpGenerator.RACER_COUNT];
        int racedSwitches = 0;
        int racedSwitchesWithFull = 0;
        int racedChangesUnderCall = 0;
        int racedFirstBuilds = 0;
        int racedViewsBuiltBeforeChange = 0;
        int racedViewsBuiltAfterChange = 0;
        int racedViewsRefused = 0;
        int racedAltersFromCallToBare = 0;
        int racedAltersRefused = 0;
        final MatViewFuzzOpGenerator.Op op = new MatViewFuzzOpGenerator.Op();
        for (int round = 0; round < BARE_NAME_ROUNDS; round++) {
            // MatViewFuzzTest#testBareNameSwitchResume() draws a deferred view in the same way
            final boolean isViewDeferred = rnd.nextBoolean();
            final MatViewFuzzOpGenerator generator = MatViewFuzzOpGenerator.forBareNameRound(DAY_COUNT, isViewDeferred);
            Assert.assertEquals(!isViewDeferred, generator.isBareNameViewBuilt());
            for (int day = 0; day < DAY_COUNT; day++) {
                Assert.assertTrue(generator.initRows(rnd, day, op).rowTs.size() > 0);
            }
            // the steps of the recovery with ALTER ... AS: a switch while the view is invalid, RESUME refused on it,
            // ALTER ... AS to count()
            int alterRecoveryStep = 0;
            // a FULL came after a switch, and no switch since
            boolean isSwitchCovered = false;
            for (int step = 0; step < STEPS_PER_ROUND; step++) {
                final boolean wasBuilt = generator.isBareNameViewBuilt();
                final boolean wasInvalid = generator.isBareNameViewInvalid();
                final int sqlBefore = generator.getBareNameSql();
                final boolean wasMixed = generator.isReadingMixedByAlter();
                generator.next(rnd, op);
                kindCounts[op.kind.ordinal()]++;
                Assert.assertTrue(generator.isBareNameViewBuilt());
                if (!wasBuilt) {
                    // The deferred view's first build: the racers deliver the guard's invalidation, which the handler
                    // declines, then build the view below the switch, so the build invalidates the view again.
                    Assert.assertTrue(isViewDeferred);
                    Assert.assertEquals(0, step);
                    Assert.assertEquals(MatViewFuzzOpGenerator.Kind.BASE_RACED_BARE_NAME_COLUMN_CHANGE, op.kind);
                    Assert.assertEquals(MatViewFuzzOpGenerator.BARE_NAME_SQL_BARE, sqlBefore);
                    Assert.assertTrue(op.isColumnAdded);
                    Assert.assertTrue(generator.hasBaseCountColumn());
                    Assert.assertTrue(op.racers.size() > 2 && op.racers.size() < 6);
                    Assert.assertEquals(MatViewFuzzOpGenerator.RACER_RUN_REFRESH_JOB, op.racers.getQuick(0));
                    Assert.assertEquals(MatViewFuzzOpGenerator.RACER_INCREMENTAL, op.racers.getQuick(1));
                    Assert.assertEquals(MatViewFuzzOpGenerator.RACER_RUN_REFRESH_JOB, op.racers.getQuick(2));
                    Assert.assertTrue(generator.isBareNameViewInvalid());
                    Assert.assertTrue(generator.isBareNameSwitchStanding());
                    // the build called count(), as the base had no column count
                    Assert.assertFalse(generator.isRowsReadingColumn());
                    racedFirstBuilds++;
                    continue;
                }
                switch (op.kind) {
                    case BASE_ADD_BARE_NAME_COLUMN, BASE_DROP_BARE_NAME_COLUMN -> {
                        Assert.assertEquals(op.kind == MatViewFuzzOpGenerator.Kind.BASE_ADD_BARE_NAME_COLUMN, generator.hasBaseCountColumn());
                        if (sqlBefore == MatViewFuzzOpGenerator.BARE_NAME_SQL_BARE) {
                            Assert.assertTrue(generator.isBareNameSwitchStanding());
                            Assert.assertTrue(generator.isBareNameViewInvalid());
                            alterRecoveryStep = wasInvalid ? 1 : 0;
                            isSwitchCovered = false;
                        }
                    }
                    case BASE_RACED_BARE_NAME_COLUMN_CHANGE -> {
                        Assert.assertEquals(op.isColumnAdded, generator.hasBaseCountColumn());
                        Assert.assertTrue(op.racers.size() > 0 && op.racers.size() < 4);
                        int createRacerCount = 0;
                        for (int i = 0, n = op.racers.size(); i < n; i++) {
                            racerCounts[op.racers.getQuick(i)]++;
                            if (op.racers.getQuick(i) == MatViewFuzzOpGenerator.RACER_CREATE_VIEW) {
                                createRacerCount++;
                            }
                        }
                        Assert.assertTrue("one CREATE of mv2 at most", createRacerCount < 2);
                        final boolean isAltered = op.racers.contains(MatViewFuzzOpGenerator.RACER_ALTER_TO_BARE);
                        if (isAltered && op.isColumnAdded) {
                            // the explicit-name rule refuses the bare count while the base has no column count
                            racedAltersRefused++;
                        }
                        if (sqlBefore == MatViewFuzzOpGenerator.BARE_NAME_SQL_BARE) {
                            // a FULL that raced the change rebuilt the view without it, so the switch still stands
                            Assert.assertTrue(generator.isBareNameSwitchStanding());
                            Assert.assertTrue(generator.isBareNameViewInvalid());
                            Assert.assertEquals(MatViewFuzzOpGenerator.BARE_NAME_SQL_BARE, generator.getBareNameSql());
                            racedSwitches++;
                            if (op.racers.contains(MatViewFuzzOpGenerator.RACER_FULL)) {
                                racedSwitchesWithFull++;
                            }
                            alterRecoveryStep = wasInvalid ? 1 : 0;
                            isSwitchCovered = false;
                        } else if (isAltered && !op.isColumnAdded) {
                            // the racer's ALTER ... AS installed the bare count before the DROP was visible, and the
                            // guard's check after the change switches it
                            Assert.assertEquals(MatViewFuzzOpGenerator.BARE_NAME_SQL_CALL, sqlBefore);
                            Assert.assertEquals(MatViewFuzzOpGenerator.BARE_NAME_SQL_BARE, generator.getBareNameSql());
                            Assert.assertTrue(generator.isBareNameSwitchStanding());
                            Assert.assertTrue(generator.isBareNameViewInvalid());
                            racedAltersFromCallToBare++;
                            alterRecoveryStep = wasInvalid ? 1 : 0;
                            isSwitchCovered = false;
                        } else {
                            // a SQL that reads the qualified column keeps it
                            Assert.assertEquals(MatViewFuzzOpGenerator.BARE_NAME_SQL_CALL, sqlBefore);
                            Assert.assertEquals(MatViewFuzzOpGenerator.BARE_NAME_SQL_CALL, generator.getBareNameSql());
                            racedChangesUnderCall++;
                        }
                        final int createIndex = op.racers.indexOf(MatViewFuzzOpGenerator.RACER_CREATE_VIEW, 0, op.racers.size());
                        switch (op.racedViewOutcome) {
                            case MatViewFuzzOpGenerator.RACED_VIEW_NONE -> Assert.assertEquals(-1, createIndex);
                            case MatViewFuzzOpGenerator.RACED_VIEW_REFUSED -> {
                                Assert.assertTrue(createIndex > -1 && op.isColumnAdded);
                                racedViewsRefused++;
                            }
                            case MatViewFuzzOpGenerator.RACED_VIEW_BUILT_BEFORE_CHANGE -> {
                                Assert.assertTrue(createIndex > -1 && !op.isColumnAdded);
                                final int buildIndex = Math.max(
                                        op.racers.indexOf(MatViewFuzzOpGenerator.RACER_RUN_REFRESH_JOB, createIndex, op.racers.size()),
                                        op.racers.indexOf(MatViewFuzzOpGenerator.RACER_FULL, createIndex, op.racers.size())
                                );
                                Assert.assertTrue("a racer that runs the refresh job after the CREATE", buildIndex > createIndex);
                                racedViewsBuiltBeforeChange++;
                            }
                            default -> {
                                Assert.assertEquals(MatViewFuzzOpGenerator.RACED_VIEW_BUILT_AFTER_CHANGE, op.racedViewOutcome);
                                Assert.assertTrue(createIndex > -1 && !op.isColumnAdded);
                                Assert.assertEquals(-1, op.racers.indexOf(MatViewFuzzOpGenerator.RACER_RUN_REFRESH_JOB, createIndex, op.racers.size()));
                                Assert.assertEquals(-1, op.racers.indexOf(MatViewFuzzOpGenerator.RACER_FULL, createIndex, op.racers.size()));
                                racedViewsBuiltAfterChange++;
                            }
                        }
                    }
                    case VIEW_RESUME -> {
                        switch (op.resumeOutcome) {
                            case MatViewFuzzOpGenerator.RESUME_REFUSED_SWITCH -> {
                                Assert.assertTrue(wasInvalid && generator.hasBaseCountColumn() && generator.isBareNameSwitchStanding());
                                if (op.isSkipBacklog) {
                                    resumeRefusedOnSwitchSkip++;
                                } else {
                                    resumeRefusedOnSwitchPlain++;
                                }
                                if (alterRecoveryStep == 1) {
                                    alterRecoveryStep = 2;
                                }
                            }
                            case MatViewFuzzOpGenerator.RESUME_REFUSED_COMPILE -> {
                                Assert.assertFalse(generator.hasBaseCountColumn());
                                resumeRefusedOnCompile++;
                            }
                            default -> {
                                Assert.assertFalse(generator.isBareNameViewInvalid());
                                if (wasInvalid && alterRecoveryStep == 3) {
                                    recoveredByAlter++;
                                }
                                if (wasInvalid && isSwitchCovered && sqlBefore == MatViewFuzzOpGenerator.BARE_NAME_SQL_BARE
                                        && generator.hasBaseCountColumn()) {
                                    resumedAfterCoveringFull++;
                                }
                                if (wasInvalid) {
                                    alterRecoveryStep = 0;
                                }
                            }
                        }
                    }
                    case VIEW_ALTER_AS -> {
                        if (op.isRefused) {
                            Assert.assertEquals(MatViewFuzzOpGenerator.BARE_NAME_SQL_QUALIFIED, op.bareNameSql);
                            Assert.assertFalse(generator.hasBaseCountColumn());
                            Assert.assertEquals(sqlBefore, generator.getBareNameSql());
                            alterRefused++;
                        } else {
                            Assert.assertEquals(op.bareNameSql, generator.getBareNameSql());
                            if (op.bareNameSql == MatViewFuzzOpGenerator.BARE_NAME_SQL_CALL) {
                                alterToCall++;
                                if (alterRecoveryStep == 2) {
                                    alterRecoveryStep = 3;
                                }
                            } else {
                                alterToQualified++;
                            }
                            if (!wasMixed && generator.isReadingMixedByAlter()) {
                                alterMixingReadings++;
                            }
                        }
                    }
                    case VIEW_FULL -> {
                        Assert.assertFalse(generator.isBareNameSwitchStanding());
                        Assert.assertFalse(generator.isReadingMixedByAlter());
                        isSwitchCovered |= sqlBefore == MatViewFuzzOpGenerator.BARE_NAME_SQL_BARE && generator.hasBaseCountColumn();
                    }
                    default -> {
                    }
                }
            }
        }
        final int total = BARE_NAME_ROUNDS * STEPS_PER_ROUND;
        int totalWeight = 0;
        for (MatViewFuzzOpGenerator.Kind kind : MatViewFuzzOpGenerator.Kind.values()) {
            totalWeight += MatViewFuzzOpGenerator.bareNameRoundWeight(kind);
        }
        for (MatViewFuzzOpGenerator.Kind kind : MatViewFuzzOpGenerator.Kind.values()) {
            final int weight = MatViewFuzzOpGenerator.bareNameRoundWeight(kind);
            if (weight == 0) {
                Assert.assertEquals(kind + " drawn in a bare-name round", 0, kindCounts[kind.ordinal()]);
            } else {
                final long expected = (long) total * weight / totalWeight;
                Assert.assertTrue(kind + " drawn " + kindCounts[kind.ordinal()] + " times, expected about " + expected, kindCounts[kind.ordinal()] > expected / 4);
            }
        }
        assertShare("plain RESUME refused on a switch", resumeRefusedOnSwitchPlain, 200);
        assertShare("RESUME SKIP BACKLOG refused on a switch", resumeRefusedOnSwitchSkip, 100);
        assertShare("RESUME refused on the compile", resumeRefusedOnCompile, 200);
        assertShare("ALTER ... AS to count()", alterToCall, 200);
        assertShare("ALTER ... AS to the qualified column", alterToQualified, 100);
        assertShare("ALTER ... AS refused for a qualified column the base lacks", alterRefused, 100);
        assertShare("ALTER ... AS that mixes the readings of the view's rows", alterMixingReadings, 100);
        assertShare("a switch while invalid, RESUME refused on it, ALTER ... AS to count(), RESUME accepted", recoveredByAlter, 40);
        assertShare("a switch that a FULL covers, RESUME accepted on the bare count", resumedAfterCoveringFull, 40);
        assertShare("a raced switch of the bare count", racedSwitches, 100);
        assertShare("a raced switch of the bare count with a FULL among its racers", racedSwitchesWithFull, 50);
        assertShare("a raced base column change under count()", racedChangesUnderCall, 50);
        assertShare("a deferred view's first build racing the round's first switch", racedFirstBuilds, 200);
        assertShare("a second view created while a raced DROP applies and built before the change", racedViewsBuiltBeforeChange, RACED_VIEW_SHAPE_MIN);
        assertShare("a second view created while a raced DROP applies and built after the change", racedViewsBuiltAfterChange, RACED_VIEW_SHAPE_MIN);
        assertShare("a second view whose CREATE a raced ADD refuses", racedViewsRefused, RACED_VIEW_SHAPE_MIN);
        assertShare("ALTER ... AS from count() to the bare count while a raced DROP applies", racedAltersFromCallToBare, RACED_VIEW_SHAPE_MIN);
        assertShare("ALTER ... AS to the bare count that a raced ADD refuses", racedAltersRefused, RACED_VIEW_SHAPE_MIN);
        for (int racer = 0; racer < MatViewFuzzOpGenerator.RACER_COUNT; racer++) {
            assertShare("racer " + racer, racerCounts[racer], 100);
        }
    }

    @Test
    public void testPositionalAlterAsAfterViewDropColumn() {
        // The rounds of MatViewFuzzOpGenerator.forPositionalAfterDropRound(), which half of the rounds of
        // MatViewFuzzTest#testViewAndBaseOperations() run: their ALTER ... AS also draws a SQL that copies by position on
        // a view that dropped a column, whose table keeps the column's slot, so that refresh copies onto the view's
        // columns past the slot. The rounds of a view without a period, from initView() and then from a column list,
        // which can put ts past a dropped slot. A model of the view table's slots follows the accepted view DROP and ADD
        // COLUMN, and gives the generator's view columns after every operation. The shapes are counted as in
        // testEveryOperationAndShape(), an ALTER ... AS only when the suspension of the view's WAL did not refuse it.
        // Each floor is at most half the shape's minimum count over 20 seeds, so a change of the draws keeps it.
        final Rnd rnd = new Rnd(42, 42);
        int acceptedAfterViewDrop = 0;
        int acceptedPastDroppedSlot = 0;
        int acceptedDroppedSlotBeforeTimestamp = 0;
        int acceptedDroppedColumnAddedAgain = 0;
        int refusedAfterViewDrop = 0;
        int refusedOnCountWithoutCatalogueColumn = 0;
        int restartPastDroppedSlot = 0;
        int invalidationCheckedPastDroppedSlot = 0;
        final MatViewFuzzOpGenerator.Op op = new MatViewFuzzOpGenerator.Op();
        for (int pass = 0; pass < 2; pass++) {
            for (int round = 0; round < ROUNDS; round++) {
                final MatViewFuzzOpGenerator generator = MatViewFuzzOpGenerator.forPositionalAfterDropRound(DAY_COUNT, false);
                if (pass == 0) {
                    generator.initView(rnd);
                } else {
                    generator.initViewWithColumnList(rnd);
                }
                for (int day = 0; day < DAY_COUNT; day++) {
                    generator.initRows(rnd, day, op);
                }
                final ViewSlots slots = new ViewSlots(generator.getViewColumns());
                boolean isViewColumnAdded = false;
                // an invalidation left the view invalid since the last view check: no FULL, RESUME or accepted ALTER ...
                // AS came after it
                boolean isInvalidatedSinceCheck = false;
                for (int step = 0; step < STEPS_PER_ROUND; step++) {
                    final ObjList<String> sqlBefore = new ObjList<>();
                    sqlBefore.addAll(generator.getSqlColumns());
                    final ObjList<String> viewColumnsBefore = new ObjList<>();
                    viewColumnsBefore.addAll(generator.getViewColumns());
                    final boolean wasSqlPositional = generator.isSqlPositional();
                    final boolean wasDefinitionPending = generator.isDefinitionPending();
                    final boolean wasViewWalSuspended = generator.isViewWalSuspended();
                    generator.next(rnd, op);
                    if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ALTER_AS && op.isPositional) {
                        Assert.assertTrue("a SQL that copies by position without an aggregate: " + op.sqlColumns, hasCatalogueColumn(op.sqlColumns));
                        if (op.isRefused) {
                            Assert.assertEquals("a refused ALTER ... AS must keep the SQL", sqlBefore, generator.getSqlColumns());
                            Assert.assertEquals(wasSqlPositional, generator.isSqlPositional());
                        } else {
                            Assert.assertEquals("an accepted SQL that copies by position has the view's columns", viewColumnsBefore, op.sqlColumns);
                            Assert.assertEquals(op.sqlColumns, generator.getSqlColumns());
                            Assert.assertTrue(generator.isSqlPositional());
                        }
                        if (!op.isRefusedBySuspension) {
                            if (op.isRefused && !hasCatalogueColumn(viewColumnsBefore) && op.sqlColumns.size() != viewColumnsBefore.size()) {
                                refusedOnCountWithoutCatalogueColumn++;
                            }
                            if (slots.hasDroppedColumn()) {
                                if (op.isRefused) {
                                    refusedAfterViewDrop++;
                                } else {
                                    acceptedAfterViewDrop++;
                                    if (slots.hasColumnPastDroppedSlot()) {
                                        acceptedPastDroppedSlot++;
                                    }
                                    if (slots.hasDroppedSlotBefore(MatViewFuzzOpGenerator.TS)) {
                                        acceptedDroppedSlotBeforeTimestamp++;
                                    }
                                    if (slots.hasDroppedColumnAddedAgain()) {
                                        acceptedDroppedColumnAddedAgain++;
                                    }
                                }
                            }
                        }
                    }
                    slots.apply(op);
                    Assert.assertEquals("the view's columns are the slots of the columns it did not drop", slots.getColumns(), generator.getViewColumns());
                    if (op.kind == MatViewFuzzOpGenerator.Kind.RESTART && generator.isSqlPositional() && slots.hasColumnPastDroppedSlot()) {
                        restartPastDroppedSlot++;
                    }
                    switch (op.kind) {
                        // a forced invalidation, of a VIEW_INVALIDATE or after an UPDATE or ATTACH, and a base
                        // replacement; the bare-name guard's marker leaves the view valid when the last FULL refresh
                        // covers it, which this does not follow, so it counts for none
                        case VIEW_INVALIDATE ->
                                isInvalidatedSinceCheck |= op.invalidationShape != MatViewFuzzOpGenerator.INVALIDATE_GUARD_MARKER;
                        case BASE_UPDATE, BASE_ATTACH_PARTITION ->
                                isInvalidatedSinceCheck |= op.invalidationShape == MatViewFuzzOpGenerator.INVALIDATE_MARKER_FIRST;
                        case BASE_REPLACE -> isInvalidatedSinceCheck = true;
                        case VIEW_FULL, VIEW_RESUME -> isInvalidatedSinceCheck = false;
                        case VIEW_ALTER_AS -> isInvalidatedSinceCheck &= op.isRefused;
                        default -> {
                        }
                    }
                    if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_RESUME_WAL && op.isSkipDefinition) {
                        generator.onDefinitionSkipped();
                    }
                    trackDefinitionPending(rnd, generator, op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded, step);
                    isViewColumnAdded |= op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN && !op.isRefused;
                    if (step % CHECK_STEPS == CHECK_STEPS - 1) {
                        // the view check recovers the invalid view with RESUME or FULL, whose refresh copies by position
                        if (isInvalidatedSinceCheck && generator.isSqlPositional() && slots.hasColumnPastDroppedSlot()) {
                            invalidationCheckedPastDroppedSlot++;
                        }
                        isInvalidatedSinceCheck = false;
                    }
                }
            }
        }
        assertShare("ALTER ... AS copying by position accepted on a view that dropped a column", acceptedAfterViewDrop, 50);
        assertShare("ALTER ... AS copying by position accepted with a view column in a slot past a dropped one's", acceptedPastDroppedSlot, 40);
        assertShare(
                "ALTER ... AS copying by position accepted with a dropped slot before the designated timestamp's",
                acceptedDroppedSlotBeforeTimestamp,
                10
        );
        assertShare(
                "ALTER ... AS copying by position accepted on a view that added a dropped column's name again",
                acceptedDroppedColumnAddedAgain,
                5
        );
        assertShare("ALTER ... AS copying by position refused on a view that dropped a column", refusedAfterViewDrop, 200);
        assertShare(
                "ALTER ... AS copying by position refused on the column count on a view without a catalogue column",
                refusedOnCountWithoutCatalogueColumn,
                25
        );
        assertShare("RESTART while the SQL copies by position past a dropped slot", restartPastDroppedSlot, 12);
        assertShare(
                "an invalidation, then the view check, while the SQL copies by position past a dropped slot",
                invalidationCheckedPastDroppedSlot,
                5
        );
    }

    @Test
    public void testPositionalAlterAsOnListViewKeepsTimestamp() {
        // A view created with a column list may hold ts anywhere. ALTER ... AS draws a SQL that copies by position with
        // one of the view's columns replaced by a column the view lacks, and keeps ts: the statement refuses a SQL
        // without the view's designated timestamp before the same-position check whose refusal the fuzz expects. Every
        // such SQL has a catalogue column, whose aggregate SAMPLE BY needs: a list of ts and sym alone gets the random
        // catalogue columns, which the statement refuses on the column count.
        final Rnd rnd = new Rnd(42, 42);
        final MatViewFuzzOpGenerator.Op op = new MatViewFuzzOpGenerator.Op();
        int replacedPastTimestamp = 0;
        for (int round = 0; round < ROUNDS; round++) {
            final MatViewFuzzOpGenerator generator = new MatViewFuzzOpGenerator(DAY_COUNT, false);
            generator.initViewWithColumnList(rnd);
            for (int day = 0; day < DAY_COUNT; day++) {
                generator.initRows(rnd, day, op);
            }
            for (int step = 0; step < STEPS_PER_ROUND; step++) {
                final ObjList<String> viewColumns = new ObjList<>();
                viewColumns.addAll(generator.getViewColumns());
                generator.next(rnd, op);
                if (op.kind != MatViewFuzzOpGenerator.Kind.VIEW_ALTER_AS || !op.isPositional) {
                    continue;
                }
                Assert.assertTrue("a SQL that copies by position without ts: " + op.sqlColumns, op.sqlColumns.indexOf(MatViewFuzzOpGenerator.TS) > -1);
                Assert.assertTrue("a SQL that copies by position without an aggregate: " + op.sqlColumns, hasCatalogueColumn(op.sqlColumns));
                boolean isEveryColumnInView = true;
                for (int i = 0, n = op.sqlColumns.size(); i < n; i++) {
                    isEveryColumnInView &= viewColumns.indexOf(op.sqlColumns.getQuick(i)) > -1;
                }
                if (!isEveryColumnInView && viewColumns.indexOf(MatViewFuzzOpGenerator.TS) > 1) {
                    replacedPastTimestamp++;
                }
            }
        }
        // a column replaced in a view that holds ts past its first two columns, where the replacement used to land
        Assert.assertTrue("replaced past ts: " + replacedPastTimestamp, replacedPastTimestamp > 0);
    }

    @Test
    public void testPositionalCopyRule() {
        // the rule ALTER MATERIALIZED VIEW ... AS applies to a SQL that copies by position, which the generator predicts
        final ObjList<String> view = new ObjList<>("ts", "sym", "price", "qty");
        Assert.assertFalse(MatViewFuzzOpGenerator.isRefusedByPositionalCopy(view, new ObjList<>("ts", "sym", "price", "qty")));
        // a moved, a renamed, a missing and an extra column
        Assert.assertTrue(MatViewFuzzOpGenerator.isRefusedByPositionalCopy(view, new ObjList<>("ts", "sym", "qty", "price")));
        Assert.assertTrue(MatViewFuzzOpGenerator.isRefusedByPositionalCopy(view, new ObjList<>("ts", "sym", "price", "cnt")));
        Assert.assertTrue(MatViewFuzzOpGenerator.isRefusedByPositionalCopy(view, new ObjList<>("ts", "sym", "price")));
        Assert.assertTrue(MatViewFuzzOpGenerator.isRefusedByPositionalCopy(view, new ObjList<>("ts", "sym", "price", "qty", "cnt")));
    }

    @Test
    public void testSamePositionRule() {
        // the rule ALTER MATERIALIZED VIEW ... AS applies, which the generator predicts
        final ObjList<String> view = new ObjList<>("ts", "sym", "price", "qty");
        Assert.assertFalse(MatViewFuzzOpGenerator.isRefusedBySamePositionRule(view, new ObjList<>("ts", "sym", "price", "qty")));
        // reordered, missing and extra columns
        Assert.assertFalse(MatViewFuzzOpGenerator.isRefusedBySamePositionRule(view, new ObjList<>("sym", "qty", "ts", "price")));
        Assert.assertFalse(MatViewFuzzOpGenerator.isRefusedBySamePositionRule(view, new ObjList<>("ts", "sym", "price")));
        Assert.assertFalse(MatViewFuzzOpGenerator.isRefusedBySamePositionRule(view, new ObjList<>("ts", "sym", "price", "qty", "cnt")));
        // a view column the SQL stops producing at the position of a SQL column the view lacks
        Assert.assertTrue(MatViewFuzzOpGenerator.isRefusedBySamePositionRule(view, new ObjList<>("ts", "sym", "price", "cnt")));
        Assert.assertTrue(MatViewFuzzOpGenerator.isRefusedBySamePositionRule(view, new ObjList<>("ts", "sym", "hi", "qty")));
        // ts is still produced, so the view's first position takes any SQL column
        Assert.assertFalse(MatViewFuzzOpGenerator.isRefusedBySamePositionRule(view, new ObjList<>("cnt", "ts", "sym", "price")));
        // the SQL stops producing qty, but the view has the column at that position
        Assert.assertFalse(MatViewFuzzOpGenerator.isRefusedBySamePositionRule(view, new ObjList<>("ts", "sym", "qty", "cnt")));
    }

    @Test
    public void testSealShapes() {
        // The seals of view partitions, see MatViewFuzzOpGenerator.Kind.VIEW_SEAL_PARTITION, over the rounds of a view
        // without a period and of a period view: each refresh a seal races, with and without the conversion to Parquet;
        // a seal while the view's WAL is suspended, which races no refresh and which RESUME WAL lets apply, and one while
        // a definition event waits. While a seal waits in the view's WAL, before an operation or a view check applies
        // it: a view DROP PARTITION, which the WAL applies after the seal, so that it removes the sealed partition or
        // voids the seal; an accepted view ADD COLUMN or ALTER ... AS; a RESTART or boot load above the seal. Once the
        // round sealed a partition: an accepted view ADD and DROP COLUMN and ALTER ... AS, which leave the sealed rows as
        // they are, a FULL and a RANGE refresh, which keep them, a view DROP PARTITION, which removes them, a base
        // replacement, and, for a period view, the period timer's firing. Around a refresh that finds no read-only
        // partition, which the refreshes after it take for granted, see SeqTxnTracker.isReadOnlyPartitionPossible(): a
        // seal of a day that the last view check refreshed while no day was sealed, and a view check, which refreshes
        // the view, after a view DROP PARTITION removed the only sealed day. Around the end of the newest sealed day,
        // which a refresh that finds one keeps for the ones after it, see MatViewState.recordSealedZone(): a view check
        // that refreshes only days past the end that an earlier one found, and a seal of such a day. In half of the
        // rounds, the view has upsert keys, see MatViewFuzzOpGenerator.pickUpsertKeys(), and seals race each refresh there
        // too. As in the other counts of this class, the fuzz's random drains are left out, and a seal takes the partition
        // of its day.
        final Rnd rnd = new Rnd(42, 42);
        // by race and by conversion to Parquet
        final int[][] seals = new int[3][2];
        // by race, of a view with upsert keys, and by view: without a period, then of a period view
        final int[][] sealsWithUpsertKeys = new int[3][2];
        // the counts below by view: without a period, then of a period view
        final int[] roundsWithUpsertKeys = new int[2];
        final int[] sealWhileSuspended = new int[2];
        final int[] sealWhileDefinitionPending = new int[2];
        final int[] resumeWalAbovePendingSeal = new int[2];
        final int[] dropPartitionAbovePendingSeal = new int[2];
        final int[] viewChangeAbovePendingSeal = new int[2];
        final int[] restartAbovePendingSeal = new int[2];
        final int[] addColumnAfterSeal = new int[2];
        final int[] dropColumnAfterSeal = new int[2];
        final int[] alterAfterSeal = new int[2];
        final int[] fullAfterSeal = new int[2];
        final int[] rangeAfterSeal = new int[2];
        final int[] dropPartitionAfterSeal = new int[2];
        final int[] replaceAfterSeal = new int[2];
        final int[] sealAfterRefresh = new int[2];
        final int[] refreshAfterOnlySealDropped = new int[2];
        final int[] refreshPastSealedZone = new int[2];
        final int[] sealPastSealedZone = new int[2];
        int periodRefreshAfterSeal = 0;
        final int[][] kindCounts = new int[2][MatViewFuzzOpGenerator.Kind.values().length];
        final MatViewFuzzOpGenerator.Op op = new MatViewFuzzOpGenerator.Op();
        for (int round = 0; round < 2 * ROUNDS; round++) {
            final int v = round < ROUNDS ? 0 : 1;
            final MatViewFuzzOpGenerator generator = MatViewFuzzOpGenerator.forSealingRound(DAY_COUNT, v == 1);
            Assert.assertTrue(generator.isSealing());
            Assert.assertEquals(v == 1, generator.isPeriodView());
            // from a copy of the round's Rnd, as in the fuzz, so the round's own draws stay as they are
            final boolean hasUpsertKeys = MatViewFuzzOpGenerator.pickUpsertKeys(new Rnd(rnd.getSeed1(), rnd.getSeed0()));
            roundsWithUpsertKeys[v] += hasUpsertKeys ? 1 : 0;
            generator.initView(rnd);
            for (int day = 0; day < DAY_COUNT; day++) {
                generator.initRows(rnd, day, op);
            }
            boolean isViewColumnAdded = false;
            // a seal waits in the view's WAL: no operation that applies the WAL and no view check came since
            boolean isSealPending = false;
            // the round drew a seal
            boolean hasSealed = false;
            final boolean[] isDaySealed = new boolean[DAY_COUNT];
            // the days with base rows at the last view check, none when a day was sealed then or since
            final boolean[] isDayRefreshed = new boolean[DAY_COUNT];
            // a view DROP PARTITION removed the only sealed day, and no seal and no view check came since
            boolean isOnlySealDropped = false;
            // the days that the next view check refreshes, a period view's once they are complete
            final boolean[] isDayChanged = new boolean[DAY_COUNT];
            // the day after the newest sealed one, as the last view check that looked for it found it, or 0 when it
            // found none, or a seal or a restart of the view states came since
            int sealedZoneEnd = 0;
            for (int step = 0; step < STEPS_PER_ROUND; step++) {
                final boolean wasDefinitionPending = generator.isDefinitionPending();
                final boolean wasViewWalSuspended = generator.isViewWalSuspended();
                generator.next(rnd, op);
                kindCounts[v][op.kind.ordinal()]++;
                final boolean isViewWalApplied = isViewWalApplied(op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded);
                if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_SEAL_PARTITION) {
                    Assert.assertTrue("seal of a day out of range: " + op.day, op.day > -1 && op.day < DAY_COUNT);
                    if (wasViewWalSuspended) {
                        Assert.assertEquals("a seal races no refresh on a suspended view WAL", MatViewFuzzOpGenerator.SEAL_RACE_NONE, op.sealRace);
                        sealWhileSuspended[v]++;
                    }
                    if (wasDefinitionPending) {
                        sealWhileDefinitionPending[v]++;
                    }
                    seals[op.sealRace][op.isConvertedToParquet ? 1 : 0]++;
                    sealsWithUpsertKeys[op.sealRace][v] += hasUpsertKeys ? 1 : 0;
                    sealAfterRefresh[v] += isDayRefreshed[op.day] ? 1 : 0;
                    Arrays.fill(isDayRefreshed, false);
                    sealPastSealedZone[v] += sealedZoneEnd > 0 && op.day >= sealedZoneEnd ? 1 : 0;
                    sealedZoneEnd = 0;
                    isDaySealed[op.day] = true;
                    isOnlySealDropped = false;
                } else {
                    Assert.assertEquals(MatViewFuzzOpGenerator.SEAL_RACE_NONE, op.sealRace);
                    Assert.assertFalse(op.isConvertedToParquet);
                }
                if (isSealPending) {
                    switch (op.kind) {
                        case VIEW_RESUME_WAL -> resumeWalAbovePendingSeal[v]++;
                        case VIEW_DROP_PARTITION_LIST, VIEW_DROP_PARTITION_WHERE -> {
                            if (!isViewWalApplied) {
                                dropPartitionAbovePendingSeal[v]++;
                            }
                        }
                        case VIEW_ADD_COLUMN, VIEW_ALTER_AS -> {
                            if (!op.isRefused && !isViewWalApplied) {
                                viewChangeAbovePendingSeal[v]++;
                            }
                        }
                        case RESTART, BOOT_LOAD -> {
                            if (!isViewWalApplied) {
                                restartAbovePendingSeal[v]++;
                            }
                        }
                        default -> {
                        }
                    }
                }
                if (hasSealed) {
                    switch (op.kind) {
                        case VIEW_ADD_COLUMN -> addColumnAfterSeal[v] += op.isRefused ? 0 : 1;
                        case VIEW_DROP_COLUMN -> dropColumnAfterSeal[v] += op.isRefused ? 0 : 1;
                        case VIEW_ALTER_AS -> alterAfterSeal[v] += op.isRefused ? 0 : 1;
                        case VIEW_FULL -> fullAfterSeal[v]++;
                        case VIEW_RANGE -> rangeAfterSeal[v]++;
                        case VIEW_DROP_PARTITION_LIST, VIEW_DROP_PARTITION_WHERE -> dropPartitionAfterSeal[v]++;
                        case BASE_REPLACE, BASE_REPLACE_FULL_RESTART, BASE_REPLACE_RESUME_RESTART ->
                                replaceAfterSeal[v]++;
                        case VIEW_PERIOD_REFRESH -> periodRefreshAfterSeal++;
                        default -> {
                        }
                    }
                }
                final boolean isDayDropped = op.kind == MatViewFuzzOpGenerator.Kind.VIEW_DROP_PARTITION_LIST;
                if (isDayDropped || op.kind == MatViewFuzzOpGenerator.Kind.VIEW_DROP_PARTITION_WHERE) {
                    // LIST drops the day, WHERE the days before it
                    final int sealedDays = countDays(isDaySealed);
                    Arrays.fill(isDaySealed, isDayDropped ? op.day : 0, isDayDropped ? op.day + 1 : op.day, false);
                    isOnlySealDropped |= sealedDays == 1 && countDays(isDaySealed) == 0;
                }
                if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_SEAL_PARTITION) {
                    // a seal that races a refresh applies the view's WAL before it puts the seal there
                    isSealPending = true;
                    hasSealed = true;
                } else if (isViewWalApplied) {
                    isSealPending = false;
                }
                if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_RESUME_WAL && op.isSkipDefinition) {
                    generator.onDefinitionSkipped();
                }
                trackChangedDays(op, isDayChanged);
                if (isViewStateRestarted(op)) {
                    sealedZoneEnd = 0;
                }
                trackDefinitionPending(rnd, generator, op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded, step);
                isViewColumnAdded |= op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ADD_COLUMN && !op.isRefused;
                if (step % CHECK_STEPS == CHECK_STEPS - 1) {
                    // the view check applies the view's WAL, and refreshes the view, a period view's complete days only
                    final int refreshedDays = v == 0 ? DAY_COUNT : generator.getCompleteDays();
                    final int firstChangedDay = firstDay(isDayChanged, refreshedDays);
                    if (firstChangedDay < refreshedDays) {
                        if (sealedZoneEnd > 0 && firstChangedDay >= sealedZoneEnd) {
                            refreshPastSealedZone[v]++;
                        } else {
                            sealedZoneEnd = lastDay(isDaySealed) + 1;
                        }
                        Arrays.fill(isDayChanged, 0, refreshedDays, false);
                    }
                    isSealPending = false;
                    refreshAfterOnlySealDropped[v] += isOnlySealDropped ? 1 : 0;
                    isOnlySealDropped = false;
                    final boolean isAnyDaySealed = countDays(isDaySealed) > 0;
                    for (int day = 0; day < DAY_COUNT; day++) {
                        isDayRefreshed[day] = !isAnyDaySealed && generator.isBaseDay(day) && (v == 0 || day < generator.getCompleteDays());
                    }
                }
            }
        }
        // a sealing round draws every kind of its view, the seal included
        assertKindShares(kindCounts[0], false, true);
        assertKindShares(kindCounts[1], true, true);
        // a round of the constructor draws no seal
        Assert.assertFalse(new MatViewFuzzOpGenerator(DAY_COUNT, false).isSealing());
        Assert.assertEquals(0, MatViewFuzzOpGenerator.weight(MatViewFuzzOpGenerator.Kind.VIEW_SEAL_PARTITION, false, false));
        Assert.assertEquals(0, MatViewFuzzOpGenerator.weight(MatViewFuzzOpGenerator.Kind.VIEW_SEAL_PARTITION, true, false));
        final String[] races = {"no refresh", "a RANGE refresh", "a FULL refresh"};
        for (int race = 0; race < 3; race++) {
            assertShare("seal racing " + races[race] + ", of a native partition", seals[race][0], 250);
            assertShare("seal racing " + races[race] + ", of a partition converted to Parquet", seals[race][1], 250);
        }
        final String[] views = {", view without a period", ", period view"};
        for (int v = 0; v < 2; v++) {
            // at most half of their minimum counts over 20 seeds
            assertShare("round of a view with upsert keys" + views[v], roundsWithUpsertKeys[v], 225);
            assertShare("round of a view without upsert keys" + views[v], ROUNDS - roundsWithUpsertKeys[v], 225);
            for (int race = 0; race < 3; race++) {
                assertShare("seal racing " + races[race] + ", of a view with upsert keys" + views[v], sealsWithUpsertKeys[race][v], 110);
            }
            assertShare("seal while the view's WAL is suspended" + views[v], sealWhileSuspended[v], 30);
            assertShare("seal while a definition event waits" + views[v], sealWhileDefinitionPending[v], 25);
            // a seal while the view's WAL is suspended, then RESUME WAL before the view check resumes it
            assertShare("RESUME WAL with a seal in the suspended view WAL" + views[v], resumeWalAbovePendingSeal[v], 2);
            assertShare("view DROP PARTITION above a seal in the view's WAL" + views[v], dropPartitionAbovePendingSeal[v], 25);
            assertShare("view ADD COLUMN or ALTER ... AS above a seal in the view's WAL" + views[v], viewChangeAbovePendingSeal[v], 70);
            assertShare("RESTART or boot load above a seal in the view's WAL" + views[v], restartAbovePendingSeal[v], 30);
            assertShare("view ADD COLUMN after a seal" + views[v], addColumnAfterSeal[v], 200);
            assertShare("view DROP COLUMN after a seal" + views[v], dropColumnAfterSeal[v], 200);
            assertShare("ALTER ... AS after a seal" + views[v], alterAfterSeal[v], 200);
            assertShare("FULL after a seal" + views[v], fullAfterSeal[v], 200);
            assertShare("RANGE after a seal" + views[v], rangeAfterSeal[v], 200);
            assertShare("view DROP PARTITION after a seal" + views[v], dropPartitionAfterSeal[v], 200);
            assertShare("base replacement after a seal" + views[v], replaceAfterSeal[v], 200);
            // at most half of their minimum counts over 20 seeds
            assertShare("seal of a day that a refresh wrote while no day was sealed" + views[v], sealAfterRefresh[v], 70);
            assertShare("refresh after a view DROP PARTITION of the only sealed day" + views[v], refreshAfterOnlySealDropped[v], 75);
            assertShare("refresh of days past the end of the newest sealed one that an earlier refresh found" + views[v], refreshPastSealedZone[v], 14);
            assertShare("seal of a day past the end of the newest sealed one that a refresh found" + views[v], sealPastSealedZone[v], 71);
        }
        assertShare("period timer firing after a seal", periodRefreshAfterSeal, 900);
    }

    // Asserts that every kind a view of the round's kind has is drawn at least a quarter of the share its weight asks
    // for, and that a kind it does not have is never drawn: a round that does not seal draws no seal.
    private static void assertKindShares(int[] kindCounts, boolean isPeriodView, boolean isSealing) {
        final int total = ROUNDS * STEPS_PER_ROUND;
        int totalWeight = 0;
        for (MatViewFuzzOpGenerator.Kind kind : MatViewFuzzOpGenerator.Kind.values()) {
            totalWeight += MatViewFuzzOpGenerator.weight(kind, isPeriodView, isSealing);
        }
        for (MatViewFuzzOpGenerator.Kind kind : MatViewFuzzOpGenerator.Kind.values()) {
            final int weight = MatViewFuzzOpGenerator.weight(kind, isPeriodView, isSealing);
            if (weight == 0) {
                Assert.assertEquals(kind + " drawn for a view that does not have it", 0, kindCounts[kind.ordinal()]);
                continue;
            }
            if (kind == MatViewFuzzOpGenerator.Kind.BASE_ATTACH_PARTITION
                    || kind == MatViewFuzzOpGenerator.Kind.BASE_TRUNCATE_ATTACH_UPDATE
                    || kind == MatViewFuzzOpGenerator.Kind.VIEW_RESUME_WAL) {
                // an ATTACH and a reload need a partition that a DETACH of the round left detached, and RESUME WAL a
                // suspended view WAL, and fall back to INSERT without one; the callers pin their own shares
                continue;
            }
            // at least a quarter of the share the kind's weight asks for: a kind whose parameters the state cannot give,
            // such as a DETACH with no partition before the newest, falls back to INSERT, which must not starve it
            final long expected = (long) total * weight / totalWeight;
            Assert.assertTrue(kind + " drawn " + kindCounts[kind.ordinal()] + " times, expected about " + expected, kindCounts[kind.ordinal()] > expected / 4);
        }
    }

    private static void assertShare(String shape, int count, int min) {
        Assert.assertTrue(shape + " drawn " + count + " times, expected at least " + min, count >= min);
    }

    private static int countDays(boolean[] days) {
        int count = 0;
        for (boolean isSet : days) {
            count += isSet ? 1 : 0;
        }
        return count;
    }

    // The first of the days before dayHi that is set, or dayHi.
    private static int firstDay(boolean[] days, int dayHi) {
        for (int day = 0; day < dayHi; day++) {
            if (days[day]) {
                return day;
            }
        }
        return dayHi;
    }

    // Whether one of the columns is a catalogue column, which an aggregate produces.
    private static boolean hasCatalogueColumn(ObjList<String> columns) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (MatViewFuzzOpGenerator.isCatalogueName(columns.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    // A view operation that writes a transaction without view state to the view's WAL. A seal writes its event when the
    // view has a partition, as it has but for the first days of a period view's round.
    private static boolean isViewOperationWithoutState(MatViewFuzzOpGenerator.Op op) {
        return switch (op.kind) {
            case VIEW_DROP_PARTITION_LIST, VIEW_DROP_PARTITION_WHERE, VIEW_DROP_EXPIRE, VIEW_SEAL_PARTITION -> true;
            case VIEW_SET_EXPIRE -> !op.isRefused;
            default -> false;
        };
    }

    // Whether the operation loads the view's state anew, as a restart does.
    private static boolean isViewStateRestarted(MatViewFuzzOpGenerator.Op op) {
        return switch (op.kind) {
            case RESTART, BOOT_LOAD, BASE_REPLACE_FULL_RESTART, BASE_REPLACE_RESUME_RESTART -> true;
            default -> false;
        };
    }

    // Whether MatViewFuzzTest applies the view's WAL while it runs the operation, see runOperationsFuzzOp(): the
    // operations that wait for the view's WAL or drain the queues, a view DROP PARTITION once the round added a view
    // column, a view ADD COLUMN or ALTER ... AS that waits for the definition event of an earlier ALTER ... AS, accepted
    // or refused, a RESTART while such an event waits, which the fuzz applies first, and a seal that races a refresh,
    // which applies the view's WAL before it puts the seal there. A view DROP COLUMN and a SET EXPIRE whose policy has a
    // read probe apply it while a policy or column change waits in the view's WAL, which this takes as always.
    private static boolean isViewWalApplied(MatViewFuzzOpGenerator.Op op, boolean wasDefinitionPending, boolean wasViewWalSuspended, boolean isViewColumnAdded) {
        if (wasViewWalSuspended) {
            // the WAL apply skips a suspended view's WAL, and an ALTER ... AS that waits for a definition event there
            // refuses
            return false;
        }
        return switch (op.kind) {
            case APPLY_WAL, BASE_DETACH_PARTITION, BASE_TRUNCATE_ATTACH_UPDATE, BASE_REPLACE_FULL_RESTART,
                 BASE_REPLACE_RESUME_RESTART, VIEW_DROP_COLUMN, VIEW_RANGE, VIEW_FULL, VIEW_RESUME -> true;
            case VIEW_DROP_PARTITION_LIST, VIEW_DROP_PARTITION_WHERE -> isViewColumnAdded;
            case VIEW_SET_EXPIRE -> op.isProbed;
            case VIEW_SEAL_PARTITION -> op.sealRace != MatViewFuzzOpGenerator.SEAL_RACE_NONE;
            case VIEW_ADD_COLUMN, VIEW_ALTER_AS, RESTART -> wasDefinitionPending;
            // an invalidation that publishes the marker first applies the WAL before
            case BASE_UPDATE, BASE_ATTACH_PARTITION -> op.invalidationShape != MatViewFuzzOpGenerator.INVALIDATE_NONE;
            case VIEW_INVALIDATE -> op.invalidationShape != MatViewFuzzOpGenerator.INVALIDATE_TASK;
            default -> false;
        };
    }

    // The last of the days that is set, or -1.
    private static int lastDay(boolean[] days) {
        for (int day = days.length - 1; day > -1; day--) {
            if (days[day]) {
                return day;
            }
        }
        return -1;
    }

    // A minimum count of a shape in SCALED_MIN_ROUNDS rounds, scaled to ROUNDS: the share of rounds the minimum pins stays
    // the same.
    private static int scaledMin(int min) {
        return min * ROUNDS / SCALED_MIN_ROUNDS;
    }

    // Adds the days that a refresh after the operation computes: those of its base rows, of an UPDATE, an ATTACH or a
    // RANGE, or whose period ended. An operation that rebuilds the view, or whose refresh depends on the operations
    // before it, counts for every day, and a base partition that goes away for none.
    private static void trackChangedDays(MatViewFuzzOpGenerator.Op op, boolean[] isDayChanged) {
        switch (op.kind) {
            case INSERT -> {
                for (int i = 0, n = op.rowTs.size(); i < n; i++) {
                    isDayChanged[(int) (op.rowTs.getQuick(i) / Micros.DAY_MICROS)] = true;
                }
            }
            case BASE_UPDATE, BASE_ATTACH_PARTITION -> {
                if (op.invalidationShape == MatViewFuzzOpGenerator.INVALIDATE_NONE) {
                    isDayChanged[op.day] = true;
                } else {
                    Arrays.fill(isDayChanged, true);
                }
            }
            case VIEW_PERIOD_REFRESH -> isDayChanged[op.day] = true;
            case VIEW_RANGE -> Arrays.fill(isDayChanged, op.day, op.dayHi, true);
            case VIEW_SEAL_PARTITION -> {
                switch (op.sealRace) {
                    case MatViewFuzzOpGenerator.SEAL_RACE_RANGE -> isDayChanged[op.day] = true;
                    case MatViewFuzzOpGenerator.SEAL_RACE_FULL -> Arrays.fill(isDayChanged, true);
                    default -> {
                        // no refresh races the seal
                    }
                }
            }
            case BASE_TRUNCATE, BASE_TRUNCATE_ATTACH_UPDATE, BASE_RANGE_OP_BATCH_FAILURE, BASE_REPLACE,
                 BASE_REPLACE_FULL_RESTART, BASE_REPLACE_RESUME_RESTART, VIEW_FULL, VIEW_RESUME, VIEW_INVALIDATE,
                 RESTART, BOOT_LOAD -> Arrays.fill(isDayChanged, true);
            default -> {
                // no base rows change, and no refresh runs
            }
        }
    }

    // Follows in the generator what MatViewFuzzTest tells it of the definition events that wait in the view's WAL: an
    // accepted ALTER ... AS issues one, and the fuzz applies the view's WAL in the operations of isViewWalApplied(),
    // before the statement's own change, and at the view check after every sixth operation, which resumes a suspended
    // view WAL first.
    private static void trackDefinitionPending(
            Rnd rnd,
            MatViewFuzzOpGenerator generator,
            MatViewFuzzOpGenerator.Op op,
            boolean wasDefinitionPending,
            boolean wasViewWalSuspended,
            boolean isViewColumnAdded,
            int step
    ) {
        if (isViewWalApplied(op, wasDefinitionPending, wasViewWalSuspended, isViewColumnAdded)) {
            generator.onViewWalApplied();
        }
        if (op.kind == MatViewFuzzOpGenerator.Kind.VIEW_ALTER_AS && !op.isRefused) {
            generator.onDefinitionChangeIssued();
        }
        if (step % CHECK_STEPS == CHECK_STEPS - 1) {
            if (generator.isViewWalSuspended()) {
                // the fuzz skips the event when it is the view's only transaction that the WAL apply has not applied,
                // which this takes as always
                if (generator.resumeViewWal(rnd, new MatViewFuzzOpGenerator.Op()).isSkipDefinition) {
                    generator.onDefinitionSkipped();
                }
            }
            generator.onViewWalApplied();
        }
    }

    // The slots of the view's table, in their order: a column the view dropped keeps its slot, and a column it adds
    // takes a new slot after the others, under a name that a dropped slot may have.
    private static final class ViewSlots {
        private final BoolList isDropped = new BoolList();
        private final ObjList<String> names = new ObjList<>();

        private ViewSlots(ObjList<String> viewColumns) {
            for (int i = 0, n = viewColumns.size(); i < n; i++) {
                names.add(viewColumns.getQuick(i));
                isDropped.add(false);
            }
        }

        // An accepted view DROP COLUMN drops the slot of the view's column, an accepted ADD COLUMN takes a new slot.
        private void apply(MatViewFuzzOpGenerator.Op op) {
            if (op.isRefused) {
                return;
            }
            switch (op.kind) {
                case VIEW_DROP_COLUMN -> {
                    for (int i = 0, n = names.size(); i < n; i++) {
                        if (!isDropped.get(i) && names.getQuick(i).equals(op.column)) {
                            isDropped.set(i, true);
                            return;
                        }
                    }
                    Assert.fail("DROP COLUMN of a column the view does not have: " + op.column);
                }
                case VIEW_ADD_COLUMN -> {
                    names.add(op.column);
                    isDropped.add(false);
                }
                default -> {
                }
            }
        }

        // The view's columns, in their order.
        private ObjList<String> getColumns() {
            final ObjList<String> columns = new ObjList<>();
            for (int i = 0, n = names.size(); i < n; i++) {
                if (!isDropped.get(i)) {
                    columns.add(names.getQuick(i));
                }
            }
            return columns;
        }

        // A view column sits in a slot past a dropped one's, so that a copy by position projects the query's columns.
        private boolean hasColumnPastDroppedSlot() {
            boolean hasDroppedSlotBefore = false;
            for (int i = 0, n = names.size(); i < n; i++) {
                if (isDropped.get(i)) {
                    hasDroppedSlotBefore = true;
                } else if (hasDroppedSlotBefore) {
                    return true;
                }
            }
            return false;
        }

        // The view added a column under the name of a column it dropped, whose slot keeps the name.
        private boolean hasDroppedColumnAddedAgain() {
            final ObjList<String> columns = getColumns();
            for (int i = 0, n = names.size(); i < n; i++) {
                if (isDropped.get(i) && columns.indexOf(names.getQuick(i)) > -1) {
                    return true;
                }
            }
            return false;
        }

        private boolean hasDroppedColumn() {
            for (int i = 0, n = isDropped.size(); i < n; i++) {
                if (isDropped.get(i)) {
                    return true;
                }
            }
            return false;
        }

        // A dropped slot comes before the slot of the view's column.
        private boolean hasDroppedSlotBefore(String column) {
            for (int i = 0, n = names.size(); i < n; i++) {
                if (isDropped.get(i)) {
                    return true;
                }
                if (names.getQuick(i).equals(column)) {
                    return false;
                }
            }
            return false;
        }
    }
}
