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
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.ConditionalScanFilterRecordCursorFactory;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Shared per-join-level guard registry and per-execution memoization state for all
 * {@link NullExtensionFilterRecordCursorFactory} wrappers in one join level.
 * <p>
 * Each wrapper references a prefix {@code [0, guardCount)} of {@link #guards} and a prefix
 * {@code [0, prunedCount)} of {@link #prunedProbes}. During a single {@code getCursor()} descent,
 * the outermost wrapper opens an evaluation scope ({@link #beginEvaluation()} /
 * {@link #endEvaluation()} in {@code finally}) so each upstream guard and pruned throwing probe
 * evaluates at most once across all intermediate wrappers and upstream scans:
 * <ul>
 *   <li>Any non-fatal exception from a potentially-throwing upstream guard or pruned throwing
 *       probe in a wrapper's prefix aborts null-extension filtering for that wrapper (and any outer
 *       wrapper whose prefix includes it) so post-join {@code WHERE} reports the error consistently
 *       with unoptimized execution.</li>
 *   <li>When no upstream predicate throws, each wrapper activates iff {@code isUnconditional} or
 *       at least one guard in its prefix {@code [0, guardCount)} rejects {@code NullRecord}
 *       (OR semantics).</li>
 * </ul>
 * <p>
 * Upstream {@link ConditionalScanFilterRecordCursorFactory} instances in {@link #guards} are
 * owned by their join subtrees. Each {@link #prunedProbes} entry is owned by the single
 * {@link NullExtensionFilterRecordCursorFactory} whose {@code [ownedPrunedFrom, ownedPrunedTo)}
 * range covers it.
 */
public final class NullExtensionProbeState {
    private final ObjList<ConditionalScanFilterRecordCursorFactory> guards = new ObjList<>();
    private final ObjList<Record> prunedNullRecords = new ObjList<>();
    private final ObjList<Function> prunedProbes = new ObjList<>();
    private int checkedPrunedUpTo;
    private int checkedThrowingGuardsUpTo;
    private int evaluatedGuardsUpTo;
    private int firstFilterGuard;
    private int firstMayThrowGuard = Integer.MAX_VALUE;
    private int firstThrownGuard;
    private int firstThrownPruned;
    private boolean isEvaluating;

    public void addGuard(@NotNull ConditionalScanFilterRecordCursorFactory guard) {
        final int idx = guards.size();
        guards.add(guard);
        if (!guard.isProbeNonThrowing() && firstMayThrowGuard == Integer.MAX_VALUE) {
            firstMayThrowGuard = idx;
        }
    }

    public void addPrunedThrowingProbe(@NotNull Function probeFilter, @NotNull Record nullRecord) {
        prunedProbes.add(probeFilter);
        prunedNullRecords.add(nullRecord);
    }

    public boolean beginEvaluation() {
        if (isEvaluating) {
            return false;
        }
        isEvaluating = true;
        checkedPrunedUpTo = 0;
        checkedThrowingGuardsUpTo = 0;
        evaluatedGuardsUpTo = 0;
        firstFilterGuard = Integer.MAX_VALUE;
        firstThrownGuard = Integer.MAX_VALUE;
        firstThrownPruned = Integer.MAX_VALUE;
        return true;
    }

    public @Nullable Throwable closePrunedProbes(@Nullable Throwable failure, int from, int to) {
        for (int i = from; i < to; i++) {
            final Function probe = prunedProbes.getQuick(i);
            prunedProbes.setQuick(i, null);
            final Record nullRecord = prunedNullRecords.getQuick(i);
            prunedNullRecords.setQuick(i, null);
            failure = Misc.freeBestEffort(failure, probe);
            failure = Misc.freeIfCloseableBestEffort(failure, nullRecord);
        }
        return failure;
    }

    public void endEvaluation() {
        for (int i = 0, n = guards.size(); i < n; i++) {
            guards.getQuick(i).clearCachedProbeState();
        }
        isEvaluating = false;
        checkedPrunedUpTo = 0;
        checkedThrowingGuardsUpTo = 0;
        evaluatedGuardsUpTo = 0;
        firstFilterGuard = Integer.MAX_VALUE;
        firstThrownGuard = Integer.MAX_VALUE;
        firstThrownPruned = Integer.MAX_VALUE;
    }

    public ConditionalScanFilterRecordCursorFactory getGuard(int index) {
        return guards.getQuick(index);
    }

    public int getGuardCount() {
        return guards.size();
    }

    public int getPrunedProbeCount() {
        return prunedProbes.size();
    }

    public boolean hasPotentiallyThrowingGuard(int guardCount) {
        return firstMayThrowGuard < guardCount;
    }

    public boolean shouldFilter(
            SqlExecutionContext executionContext,
            int guardCount,
            int prunedCount,
            boolean isUnconditional
    ) {
        assert isEvaluating;
        if (firstThrownPruned < prunedCount || firstThrownGuard < guardCount) {
            return false;
        }
        for (int i = checkedPrunedUpTo; i < prunedCount; i++) {
            checkedPrunedUpTo = i + 1;
            final byte state = ConditionalScanFilterRecordCursorFactory.evaluateProbe(
                    prunedProbes.getQuick(i),
                    prunedNullRecords.getQuick(i),
                    executionContext
            );
            if (state == ConditionalScanFilterRecordCursorFactory.PROBE_THREW) {
                firstThrownPruned = i;
                return false;
            }
        }
        if (firstMayThrowGuard < guardCount) {
            final int start = Math.max(checkedThrowingGuardsUpTo, firstMayThrowGuard);
            for (int i = start; i < guardCount; i++) {
                checkedThrowingGuardsUpTo = i + 1;
                final ConditionalScanFilterRecordCursorFactory guard = guards.getQuick(i);
                if (!guard.isProbeNonThrowing()) {
                    final byte state = guard.evaluateAndCacheProbe(executionContext);
                    if (state == ConditionalScanFilterRecordCursorFactory.PROBE_THREW) {
                        firstThrownGuard = i;
                        return false;
                    }
                    if (state == ConditionalScanFilterRecordCursorFactory.PROBE_FILTER && i < firstFilterGuard) {
                        firstFilterGuard = i;
                    }
                }
            }
        }
        if (isUnconditional || firstFilterGuard < guardCount) {
            return true;
        }
        for (int i = evaluatedGuardsUpTo; i < guardCount; i++) {
            evaluatedGuardsUpTo = i + 1;
            final byte state = guards.getQuick(i).evaluateAndCacheProbe(executionContext);
            if (state == ConditionalScanFilterRecordCursorFactory.PROBE_THREW) {
                if (i < firstThrownGuard) {
                    firstThrownGuard = i;
                }
                return false;
            }
            if (state == ConditionalScanFilterRecordCursorFactory.PROBE_FILTER) {
                if (i < firstFilterGuard) {
                    firstFilterGuard = i;
                }
                return true;
            }
        }
        return false;
    }

    public @Nullable Throwable truncatePrunedProbes(@Nullable Throwable failure, int from) {
        final int n = prunedProbes.size();
        failure = closePrunedProbes(failure, from, n);
        prunedProbes.setPos(from);
        prunedNullRecords.setPos(from);
        return failure;
    }
}
