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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.ConditionalScanFilterRecordCursorFactory;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Shared per-join-level probe registry and per-execution memoization state for all
 * {@link NullExtensionFilterRecordCursorFactory} wrappers in one join level.
 * <p>
 * Entries are registered in join execution order, either wrapping a surviving upstream
 * {@link ConditionalScanFilterRecordCursorFactory} guard or holding a standalone probe compiled
 * from a pruned conditional scan filter (so pruned expensive predicates still filter intermediate
 * {@code !hasMaster()} rows in O(1) without per-row SQL evaluation and still defer runtime errors).
 * Each wrapper references a prefix {@code [0, entryCount)} covering the tables ahead of its join.
 * <p>
 * During a single {@code getCursor()} descent, the outermost wrapper opens an evaluation scope
 * ({@link #beginEvaluation()} / {@link #endEvaluation()} in {@code finally}) so every upstream
 * probe evaluates at most once across all intermediate wrappers and upstream scans:
 * <ul>
 *   <li>When the level has no potentially-throwing probes, each wrapper uses O(1) amortized OR
 *       semantics over its prefix {@code [0, entryCount)}.</li>
 *   <li>When the level has any potentially-throwing probe, evaluation follows SQL {@code WHERE}
 *       order: a prefix entry whose {@code maxWhereOrder} precedes every unchecked throwing probe's
 *       {@code minWhereOrder} short-circuits and activates filtering; otherwise any throwing probe
 *       that returns {@link ConditionalScanFilterRecordCursorFactory#PROBE_THREW} aborts the level,
 *       disabling both {@link NullExtensionFilterRecordCursorFactory} wrappers and upstream
 *       {@link ConditionalScanFilterRecordCursorFactory} scans for this execution so unoptimized
 *       row flow and error reporting are preserved.</li>
 * </ul>
 * <p>
 * Surviving {@link ConditionalScanFilterRecordCursorFactory} guards are owned by their join
 * subtrees. Standalone owned probes in {@code [ownedFrom, ownedTo)} are closed exclusively by the
 * single {@link NullExtensionFilterRecordCursorFactory} whose ownership range covers them.
 */
public final class NullExtensionProbeState {
    private static final int FLAG_NON_THROWING = 1;
    private static final int FLAG_THROWING_ONLY = 2;

    private final IntList entryFlags = new IntList();
    private final ObjList<ConditionalScanFilterRecordCursorFactory> entryGuards = new ObjList<>();
    private final IntList entryMaxWhereOrder = new IntList();
    private final IntList entryMinWhereOrder = new IntList();
    private final ObjList<Record> entryOwnedNullRecords = new ObjList<>();
    private final ObjList<Function> entryOwnedProbes = new ObjList<>();
    private final ObjList<RecordCursorFactory> entryPlanFactories = new ObjList<>();
    private final IntList entryStates = new IntList();
    // Indices of non-THROWING_ONLY entries sorted by entryMaxWhereOrder ascending.
    private final IntList filterEvalOrder = new IntList();
    // Indices of potentially-throwing entries sorted by entryMinWhereOrder ascending.
    private final IntList throwingEvalOrder = new IntList();
    private int evaluatedFastUpTo;
    private int firstFilterEntry;
    private boolean isEvaluating;
    private boolean isLevelAborted;

    public void addGuard(
            @NotNull ConditionalScanFilterRecordCursorFactory guard,
            int minWhereOrder,
            int maxWhereOrder
    ) {
        assert minWhereOrder >= 0 && maxWhereOrder >= minWhereOrder && maxWhereOrder < Integer.MAX_VALUE;
        final int idx = entryGuards.size();
        final boolean isNonThrowing = guard.isProbeNonThrowing();
        entryGuards.add(guard);
        entryOwnedProbes.add(null);
        entryOwnedNullRecords.add(null);
        entryPlanFactories.add(null);
        entryMinWhereOrder.add(minWhereOrder);
        entryMaxWhereOrder.add(maxWhereOrder);
        entryFlags.add(isNonThrowing ? FLAG_NON_THROWING : 0);
        entryStates.add(ConditionalScanFilterRecordCursorFactory.PROBE_UNSET);
        insertSorted(filterEvalOrder, entryMaxWhereOrder, idx);
        if (!isNonThrowing) {
            insertSorted(throwingEvalOrder, entryMinWhereOrder, idx);
        }
    }

    public void addPrunedProbe(
            @NotNull Function probeFilter,
            @NotNull Record nullRecord,
            @Nullable RecordCursorFactory planFactory,
            boolean isNonThrowing,
            boolean isThrowingOnly,
            int minWhereOrder,
            int maxWhereOrder
    ) {
        assert !isThrowingOnly || !isNonThrowing;
        assert isThrowingOnly || planFactory != null;
        assert minWhereOrder >= 0 && maxWhereOrder >= minWhereOrder && maxWhereOrder < Integer.MAX_VALUE;
        final int idx = entryGuards.size();
        final int flags = (isNonThrowing ? FLAG_NON_THROWING : 0) | (isThrowingOnly ? FLAG_THROWING_ONLY : 0);
        entryGuards.add(null);
        entryOwnedProbes.add(probeFilter);
        entryOwnedNullRecords.add(nullRecord);
        entryPlanFactories.add(planFactory);
        entryMinWhereOrder.add(minWhereOrder);
        entryMaxWhereOrder.add(maxWhereOrder);
        entryFlags.add(flags);
        entryStates.add(ConditionalScanFilterRecordCursorFactory.PROBE_UNSET);
        if (!isThrowingOnly) {
            insertSorted(filterEvalOrder, entryMaxWhereOrder, idx);
        }
        if (!isNonThrowing) {
            insertSorted(throwingEvalOrder, entryMinWhereOrder, idx);
        }
    }

    public boolean beginEvaluation() {
        if (isEvaluating) {
            return false;
        }
        isEvaluating = true;
        isLevelAborted = false;
        evaluatedFastUpTo = 0;
        firstFilterEntry = Integer.MAX_VALUE;
        for (int i = 0, n = entryStates.size(); i < n; i++) {
            entryStates.setQuick(i, ConditionalScanFilterRecordCursorFactory.PROBE_UNSET);
        }
        return true;
    }

    public @Nullable Throwable closeOwnedProbes(@Nullable Throwable failure, int from, int to) {
        for (int i = from; i < to; i++) {
            final Function probe = entryOwnedProbes.getQuick(i);
            entryOwnedProbes.setQuick(i, null);
            final Record nullRecord = entryOwnedNullRecords.getQuick(i);
            entryOwnedNullRecords.setQuick(i, null);
            entryPlanFactories.setQuick(i, null);
            failure = Misc.freeBestEffort(failure, probe);
            failure = Misc.freeIfCloseableBestEffort(failure, nullRecord);
        }
        return failure;
    }

    public void endEvaluation() {
        for (int i = 0, n = entryGuards.size(); i < n; i++) {
            final ConditionalScanFilterRecordCursorFactory guard = entryGuards.getQuick(i);
            if (guard != null) {
                guard.clearCachedProbeState();
            }
            entryStates.setQuick(i, ConditionalScanFilterRecordCursorFactory.PROBE_UNSET);
        }
        isEvaluating = false;
        isLevelAborted = false;
        evaluatedFastUpTo = 0;
        firstFilterEntry = Integer.MAX_VALUE;
    }

    public int getEntryCount() {
        return entryGuards.size();
    }

    public void guardsToPlan(int entryCount, PlanSink sink) {
        boolean emitted = false;
        for (int i = 0; i < entryCount; i++) {
            if ((entryFlags.getQuick(i) & FLAG_THROWING_ONLY) != 0) {
                continue;
            }
            if (emitted) {
                sink.val(" or ");
            }
            emitted = true;
            final ConditionalScanFilterRecordCursorFactory guard = entryGuards.getQuick(i);
            if (guard != null) {
                sink.val(guard.getProbeFilter(), guard);
            } else {
                final RecordCursorFactory planFactory = entryPlanFactories.getQuick(i);
                assert planFactory != null;
                sink.val(entryOwnedProbes.getQuick(i), planFactory);
            }
        }
    }

    public boolean hasFilterEntry(int entryCount) {
        for (int i = 0; i < entryCount; i++) {
            if ((entryFlags.getQuick(i) & FLAG_THROWING_ONLY) == 0) {
                return true;
            }
        }
        return false;
    }

    public boolean hasPotentiallyThrowingEntry() {
        return throwingEvalOrder.size() > 0;
    }

    public boolean shouldFilter(
            SqlExecutionContext executionContext,
            int entryCount,
            boolean isUnconditional
    ) {
        assert isEvaluating;
        if (isLevelAborted) {
            return false;
        }
        final int tLen = throwingEvalOrder.size();
        if (tLen == 0) {
            if (isUnconditional || firstFilterEntry < entryCount) {
                return true;
            }
            for (int i = evaluatedFastUpTo; i < entryCount; i++) {
                evaluatedFastUpTo = i + 1;
                final byte state = evaluateEntry(i, executionContext);
                if (state == ConditionalScanFilterRecordCursorFactory.PROBE_THREW) {
                    abortLevel();
                    return false;
                }
                if (state == ConditionalScanFilterRecordCursorFactory.PROBE_FILTER) {
                    if (i < firstFilterEntry) {
                        firstFilterEntry = i;
                    }
                    return true;
                }
            }
            return false;
        }

        final int fLen = filterEvalOrder.size();
        int fPos = 0;
        int tPos = 0;
        while (true) {
            int nextThrowOrder = Integer.MAX_VALUE;
            while (tPos < tLen) {
                final int tIdx = throwingEvalOrder.getQuick(tPos);
                final int tState = entryStates.getQuick(tIdx);
                assert tState != ConditionalScanFilterRecordCursorFactory.PROBE_THREW;
                if (tState == ConditionalScanFilterRecordCursorFactory.PROBE_UNSET) {
                    nextThrowOrder = entryMinWhereOrder.getQuick(tIdx);
                    break;
                }
                tPos++;
            }

            int nextFilterIdx = -1;
            int nextFilterOrder = Integer.MAX_VALUE;
            while (fPos < fLen) {
                final int fIdx = filterEvalOrder.getQuick(fPos);
                if (fIdx < entryCount) {
                    final int fState = entryStates.getQuick(fIdx);
                    assert fState != ConditionalScanFilterRecordCursorFactory.PROBE_THREW;
                    if (fState == ConditionalScanFilterRecordCursorFactory.PROBE_FILTER) {
                        if (entryMaxWhereOrder.getQuick(fIdx) < nextThrowOrder) {
                            return true;
                        }
                        nextFilterIdx = fIdx;
                        nextFilterOrder = entryMaxWhereOrder.getQuick(fIdx);
                        break;
                    }
                    if (fState == ConditionalScanFilterRecordCursorFactory.PROBE_UNSET) {
                        nextFilterIdx = fIdx;
                        nextFilterOrder = entryMaxWhereOrder.getQuick(fIdx);
                        break;
                    }
                }
                fPos++;
            }

            if (!isUnconditional && nextFilterIdx < 0) {
                return false;
            }
            if (nextFilterIdx >= 0 && nextFilterOrder < nextThrowOrder) {
                final byte state = evaluateEntry(nextFilterIdx, executionContext);
                if (state == ConditionalScanFilterRecordCursorFactory.PROBE_THREW) {
                    abortLevel();
                    return false;
                }
                if (state == ConditionalScanFilterRecordCursorFactory.PROBE_FILTER) {
                    return true;
                }
                fPos++;
                continue;
            }

            if (tPos < tLen) {
                final int tIdx = throwingEvalOrder.getQuick(tPos);
                final byte state = evaluateEntry(tIdx, executionContext);
                if (state == ConditionalScanFilterRecordCursorFactory.PROBE_THREW) {
                    abortLevel();
                    return false;
                }
                tPos++;
                continue;
            }

            // Every throwing entry has been evaluated (nextThrowOrder == Integer.MAX_VALUE), so any
            // remaining filter entry (maxWhereOrder < Integer.MAX_VALUE) already ran above.
            assert isUnconditional;
            return true;
        }
    }

    public @Nullable Throwable truncateEntries(@Nullable Throwable failure, int from) {
        final int n = entryGuards.size();
        failure = closeOwnedProbes(failure, from, n);
        entryGuards.setPos(from);
        entryOwnedProbes.setPos(from);
        entryOwnedNullRecords.setPos(from);
        entryPlanFactories.setPos(from);
        entryMinWhereOrder.setPos(from);
        entryMaxWhereOrder.setPos(from);
        entryFlags.setPos(from);
        entryStates.setPos(from);
        removeEntriesFrom(filterEvalOrder, from);
        removeEntriesFrom(throwingEvalOrder, from);
        return failure;
    }

    private static void insertSorted(IntList order, IntList keys, int entryIdx) {
        final int key = keys.getQuick(entryIdx);
        final int n = order.size();
        order.add(entryIdx);
        if (n == 0 || key >= keys.getQuick(order.getQuick(n - 1))) {
            return;
        }
        int pos = n;
        while (pos > 0 && keys.getQuick(order.getQuick(pos - 1)) > key) {
            order.setQuick(pos, order.getQuick(pos - 1));
            pos--;
        }
        order.setQuick(pos, entryIdx);
    }

    private static void removeEntriesFrom(IntList order, int from) {
        int write = 0;
        for (int i = 0, n = order.size(); i < n; i++) {
            final int idx = order.getQuick(i);
            if (idx < from) {
                order.setQuick(write++, idx);
            }
        }
        order.setPos(write);
    }

    private void abortLevel() {
        isLevelAborted = true;
        for (int i = 0, n = entryGuards.size(); i < n; i++) {
            final ConditionalScanFilterRecordCursorFactory guard = entryGuards.getQuick(i);
            if (guard != null) {
                guard.disableForCurrentExecution();
            }
        }
    }

    private byte evaluateEntry(int idx, SqlExecutionContext executionContext) {
        final ConditionalScanFilterRecordCursorFactory guard = entryGuards.getQuick(idx);
        final byte state = guard != null
                ? guard.evaluateAndCacheProbe(executionContext)
                : ConditionalScanFilterRecordCursorFactory.evaluateProbe(
                        entryOwnedProbes.getQuick(idx),
                        entryOwnedNullRecords.getQuick(idx),
                        executionContext
                );
        entryStates.setQuick(idx, state);
        return state;
    }
}
