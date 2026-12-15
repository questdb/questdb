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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.legacy.griffin.engine.table.ConditionalScanFilterRecordCursorFactory;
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
    // Indices of non-THROWING_ONLY entries sorted by entryMaxWhereOrder ascending, built lazily when tLen > 0.
    private final IntList filterEvalOrder = new IntList();
    // Indices of potentially-throwing entries sorted by entryMinWhereOrder ascending.
    private final IntList throwingEvalOrder = new IntList();
    // Registered NullExtensionFilterRecordCursorFactory wrappers in join order so a scope owner
    // can evaluate every wrapper before any child join opens a trailing or intermediate guard.
    private final IntList wrapperEntryCounts = new IntList();
    private final IntList wrapperUnconditionalOrders = new IntList();
    private @Nullable ObjList<ConditionalScanFilterRecordCursorFactory> abortOnlyGuards;
    private int evaluatedFastUpTo;
    private int evaluatedThrowUpTo;
    private int filterEvalOrderBuiltUpTo;
    private int firstCachedFilterEntry;
    private int firstFilterEntryIdx = Integer.MAX_VALUE;
    private boolean isEvaluating;
    private boolean isLevelAborted;

    public void addAbortOnlyGuard(@NotNull ConditionalScanFilterRecordCursorFactory guard) {
        if (abortOnlyGuards == null) {
            abortOnlyGuards = new ObjList<>();
        }
        abortOnlyGuards.add(guard);
    }

    public void addGuard(
            @NotNull ConditionalScanFilterRecordCursorFactory guard,
            int minWhereOrder,
            int maxWhereOrder
    ) {
        addEntry(guard, null, null, null, guard.isProbeNonThrowing(), false, minWhereOrder, maxWhereOrder);
    }

    public void addGuardWithFilterProbe(
            @NotNull ConditionalScanFilterRecordCursorFactory guard,
            @Nullable Function filterProbe,
            @Nullable Record nullRecord,
            boolean isNonThrowing,
            boolean isThrowingOnly,
            int minWhereOrder,
            int maxWhereOrder
    ) {
        addEntry(
                guard,
                filterProbe,
                nullRecord,
                filterProbe != null ? guard : null,
                isNonThrowing,
                isThrowingOnly,
                minWhereOrder,
                maxWhereOrder
        );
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
        addEntry(null, probeFilter, nullRecord, planFactory, isNonThrowing, isThrowingOnly, minWhereOrder, maxWhereOrder);
    }

    public boolean beginEvaluation() {
        if (isEvaluating) {
            return false;
        }
        assert allEntryStatesUnset();
        isEvaluating = true;
        isLevelAborted = false;
        evaluatedFastUpTo = 0;
        evaluatedThrowUpTo = 0;
        firstCachedFilterEntry = Integer.MAX_VALUE;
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
        if (abortOnlyGuards != null) {
            for (int i = 0, n = abortOnlyGuards.size(); i < n; i++) {
                abortOnlyGuards.getQuick(i).clearCachedProbeState();
            }
        }
        isEvaluating = false;
        isLevelAborted = false;
        evaluatedFastUpTo = 0;
        evaluatedThrowUpTo = 0;
        firstCachedFilterEntry = Integer.MAX_VALUE;
    }

    public void evaluateScope(SqlExecutionContext executionContext) {
        assert isEvaluating;
        for (int w = wrapperEntryCounts.size() - 1; w >= 0 && !isLevelAborted; w--) {
            shouldFilter(
                    executionContext,
                    wrapperEntryCounts.getQuick(w),
                    wrapperUnconditionalOrders.getQuick(w)
            );
        }
    }

    public int getEntryCount() {
        return entryGuards.size();
    }

    public int getWrapperCount() {
        return wrapperEntryCounts.size();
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
            final Function ownedProbe = entryOwnedProbes.getQuick(i);
            if (ownedProbe != null) {
                final RecordCursorFactory planFactory = entryPlanFactories.getQuick(i);
                assert planFactory != null;
                sink.val(ownedProbe, planFactory);
            } else {
                final ConditionalScanFilterRecordCursorFactory guard = entryGuards.getQuick(i);
                assert guard != null;
                sink.val(guard.getProbeFilter(), guard);
            }
        }
    }

    public boolean hasFilterEntry(int entryCount) {
        return firstFilterEntryIdx < entryCount;
    }

    public boolean hasPotentiallyThrowingEntry() {
        return throwingEvalOrder.size() > 0;
    }

    public void registerWrapper(int entryCount, int unconditionalWhereOrder) {
        wrapperEntryCounts.add(entryCount);
        wrapperUnconditionalOrders.add(unconditionalWhereOrder);
    }

    public boolean shouldFilter(
            SqlExecutionContext executionContext,
            int entryCount,
            int unconditionalWhereOrder
    ) {
        assert isEvaluating;
        if (isLevelAborted) {
            return false;
        }
        final int tLen = throwingEvalOrder.size();
        if (tLen == 0) {
            if (unconditionalWhereOrder < Integer.MAX_VALUE || firstCachedFilterEntry < entryCount) {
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
                    return true;
                }
            }
            return false;
        }

        if (filterEvalOrderBuiltUpTo < entryGuards.size()) {
            buildFilterEvalOrder();
        }
        final int fLen = filterEvalOrder.size();
        int fPos = 0;
        while (true) {
            int nextThrowOrder = Integer.MAX_VALUE;
            if (evaluatedThrowUpTo < tLen) {
                final int tIdx = throwingEvalOrder.getQuick(evaluatedThrowUpTo);
                assert entryStates.getQuick(tIdx) == ConditionalScanFilterRecordCursorFactory.PROBE_UNSET;
                nextThrowOrder = entryMinWhereOrder.getQuick(tIdx);
            }

            if (unconditionalWhereOrder < nextThrowOrder
                    || (firstCachedFilterEntry < entryCount
                    && entryMaxWhereOrder.getQuick(firstCachedFilterEntry) < nextThrowOrder)) {
                return true;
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

            if (unconditionalWhereOrder == Integer.MAX_VALUE && nextFilterIdx < 0) {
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

            assert evaluatedThrowUpTo < tLen;
            final int tIdx = throwingEvalOrder.getQuick(evaluatedThrowUpTo);
            final byte state = evaluateEntry(tIdx, executionContext);
            if (state == ConditionalScanFilterRecordCursorFactory.PROBE_THREW) {
                abortLevel();
                return false;
            }
            evaluatedThrowUpTo++;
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
        removeEntriesFrom(throwingEvalOrder, from);
        if (filterEvalOrderBuiltUpTo > from) {
            removeEntriesFrom(filterEvalOrder, from);
            filterEvalOrderBuiltUpTo = from;
        }
        if (firstFilterEntryIdx >= from) {
            firstFilterEntryIdx = Integer.MAX_VALUE;
        }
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
        if (abortOnlyGuards != null) {
            for (int i = 0, n = abortOnlyGuards.size(); i < n; i++) {
                abortOnlyGuards.getQuick(i).disableForCurrentExecution();
            }
        }
    }

    private void addEntry(
            @Nullable ConditionalScanFilterRecordCursorFactory guard,
            @Nullable Function ownedProbe,
            @Nullable Record ownedNullRecord,
            @Nullable RecordCursorFactory planFactory,
            boolean isNonThrowing,
            boolean isThrowingOnly,
            int minWhereOrder,
            int maxWhereOrder
    ) {
        assert !isThrowingOnly || !isNonThrowing;
        assert guard != null || ownedProbe != null;
        assert ownedProbe == null || ownedNullRecord != null;
        assert isThrowingOnly || guard != null || planFactory != null;
        assert minWhereOrder >= 0 && maxWhereOrder >= minWhereOrder && maxWhereOrder < Integer.MAX_VALUE;
        final int idx = entryGuards.size();
        final int flags = (isNonThrowing ? FLAG_NON_THROWING : 0) | (isThrowingOnly ? FLAG_THROWING_ONLY : 0);
        entryGuards.add(guard);
        entryOwnedProbes.add(ownedProbe);
        entryOwnedNullRecords.add(ownedNullRecord);
        entryPlanFactories.add(planFactory);
        entryMinWhereOrder.add(minWhereOrder);
        entryMaxWhereOrder.add(maxWhereOrder);
        entryFlags.add(flags);
        entryStates.add(ConditionalScanFilterRecordCursorFactory.PROBE_UNSET);
        if (!isThrowingOnly && idx < firstFilterEntryIdx) {
            firstFilterEntryIdx = idx;
        }
        if (!isNonThrowing) {
            insertSorted(throwingEvalOrder, entryMinWhereOrder, idx);
        }
    }

    private boolean allEntryStatesUnset() {
        for (int i = 0, n = entryStates.size(); i < n; i++) {
            if (entryStates.getQuick(i) != ConditionalScanFilterRecordCursorFactory.PROBE_UNSET) {
                return false;
            }
            final ConditionalScanFilterRecordCursorFactory guard = entryGuards.getQuick(i);
            if (guard != null && !guard.isCachedProbeStateUnset()) {
                return false;
            }
        }
        if (abortOnlyGuards != null) {
            for (int i = 0, n = abortOnlyGuards.size(); i < n; i++) {
                if (!abortOnlyGuards.getQuick(i).isCachedProbeStateUnset()) {
                    return false;
                }
            }
        }
        return true;
    }

    private void buildFilterEvalOrder() {
        for (int i = filterEvalOrderBuiltUpTo, n = entryGuards.size(); i < n; i++) {
            if ((entryFlags.getQuick(i) & FLAG_THROWING_ONLY) == 0) {
                insertSorted(filterEvalOrder, entryMaxWhereOrder, i);
            }
        }
        filterEvalOrderBuiltUpTo = entryGuards.size();
    }

    private byte evaluateEntry(int idx, SqlExecutionContext executionContext) {
        final ConditionalScanFilterRecordCursorFactory guard = entryGuards.getQuick(idx);
        final Function ownedProbe = entryOwnedProbes.getQuick(idx);
        // Speculative optimization probes defer per-query MemoryTracker OOM to post-join WHERE
        // evaluation via abortLevel() so a probe never fails ahead of a false RuntimeConstGate,
        // a constant-false sibling, an ON clause, or an earlier short-circuiting WHERE conjunct.
        final byte state;
        if (guard != null) {
            final byte guardState = guard.evaluateAndCacheProbe(executionContext, true);
            if (guardState == ConditionalScanFilterRecordCursorFactory.PROBE_FILTER && ownedProbe != null) {
                state = ConditionalScanFilterRecordCursorFactory.evaluateProbe(
                        ownedProbe,
                        entryOwnedNullRecords.getQuick(idx),
                        executionContext,
                        true
                );
            } else {
                state = guardState;
            }
        } else {
            assert ownedProbe != null;
            state = ConditionalScanFilterRecordCursorFactory.evaluateProbe(
                    ownedProbe,
                    entryOwnedNullRecords.getQuick(idx),
                    executionContext,
                    true
            );
        }
        entryStates.setQuick(idx, state);
        if (state == ConditionalScanFilterRecordCursorFactory.PROBE_FILTER
                && (entryFlags.getQuick(idx) & FLAG_THROWING_ONLY) == 0
                && idx < firstCachedFilterEntry) {
            firstCachedFilterEntry = idx;
        }
        return state;
    }
}
