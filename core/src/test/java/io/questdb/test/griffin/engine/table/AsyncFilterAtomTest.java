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

package io.questdb.test.griffin.engine.table;

import io.questdb.PropertyKey;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.bool.BorrowedConjunctsFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.table.AsyncFilterAtom;
import io.questdb.jit.CompiledFilter;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class AsyncFilterAtomTest extends AbstractCairoTest {
    private static final int SLOT_COUNT = 2;

    @Test
    public void testClearNotifiesEveryFilterWhenOneFails() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64 * 1024L);
            final MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                    sqlExecutionContext.getSecurityContext(),
                    1L,
                    MemoryTrackerWorkload.QUERY
            );
            final CursorClosedFilter ownerFilter = new CursorClosedFilter("owner failure");
            final CursorClosedFilter failingWorkerFilter = new CursorClosedFilter("worker failure");
            final CursorClosedFilter workerFilter = new CursorClosedFilter(null);
            final ObjList<Function> perWorkerFilters = new ObjList<>();
            perWorkerFilters.add(failingWorkerFilter);
            perWorkerFilters.add(workerFilter);
            final AsyncFilterAtom atom = newAtom(ownerFilter, perWorkerFilters);
            sqlExecutionContext.setMemoryTracker(tracker);
            try {
                atom.init(null, sqlExecutionContext);
                Assert.assertSame(tracker, atom.getMemoryTracker());
                final RuntimeException e = Assert.assertThrows(RuntimeException.class, atom::clear);
                Assert.assertSame(ownerFilter.failure, e);
                Assert.assertEquals(1, e.getSuppressed().length);
                Assert.assertSame(failingWorkerFilter.failure, e.getSuppressed()[0]);
                Assert.assertEquals(1, ownerFilter.cursorClosedCount);
                Assert.assertEquals(1, failingWorkerFilter.cursorClosedCount);
                Assert.assertEquals(1, workerFilter.cursorClosedCount);
                Assert.assertNull("clear() must release the query tracker after a failed notification", atom.getMemoryTracker());
            } finally {
                sqlExecutionContext.setMemoryTracker(null);
                tracker.close();
                atom.close();
            }
        });
    }

    @Test
    public void testPartialCompiledFilterReadsItsResidualOrTheFilter() throws Exception {
        assertMemoryLeak(() -> {
            final CursorClosedFilter ownerFilter = new CursorClosedFilter(null);
            final CursorClosedFilter workerFilter0 = new CursorClosedFilter(null);
            final CursorClosedFilter workerFilter1 = new CursorClosedFilter(null);
            final ObjList<Function> perWorkerFilters = list(workerFilter0, workerFilter1);

            // without a residual filter, a partial compiled filter re-checks its rows with the filter of each slot
            final CompiledFilter partial = new CompiledFilter();
            partial.markPartial();
            try (AsyncFilterAtom atom = newAtom(partial, ownerFilter, perWorkerFilters, null, null)) {
                Assert.assertSame(ownerFilter, atom.getResidualFilter(-1));
                Assert.assertSame(workerFilter0, atom.getResidualFilter(0));
                Assert.assertSame(workerFilter1, atom.getResidualFilter(1));
            }
            Assert.assertEquals(1, ownerFilter.closeCount);
            Assert.assertEquals(1, workerFilter0.closeCount);

            // with one, each slot reads its own, and the borrowed conjuncts close once, with the filter that owns them
            final CursorClosedFilter ownerConjunct = new CursorClosedFilter(null);
            final CursorClosedFilter workerConjunct = new CursorClosedFilter(null);
            final Function residual = new BorrowedConjunctsFunction(list(ownerConjunct));
            final Function workerResidual1 = new BorrowedConjunctsFunction(list(workerConjunct));
            final ObjList<Function> perWorkerResiduals = list(new BorrowedConjunctsFunction(list(workerConjunct)), workerResidual1);
            final CompiledFilter partialWithResidual = new CompiledFilter();
            partialWithResidual.markPartial();
            try (AsyncFilterAtom atom = newAtom(partialWithResidual, ownerConjunct, list(workerConjunct, new CursorClosedFilter(null)),
                    residual, perWorkerResiduals)) {
                Assert.assertSame(residual, atom.getResidualFilter(-1));
                Assert.assertSame(workerResidual1, atom.getResidualFilter(1));
                atom.init(null, sqlExecutionContext);
                atom.clear();
                Assert.assertEquals(1, ownerConjunct.cursorClosedCount);
                Assert.assertEquals(1, workerConjunct.cursorClosedCount);
            }
            Assert.assertEquals(1, ownerConjunct.closeCount);
            Assert.assertEquals(1, workerConjunct.closeCount);

            // a filter the JIT compiled whole has no residual filter
            try (AsyncFilterAtom atom = newAtom(new CompiledFilter(), new CursorClosedFilter(null), null, null, null)) {
                Assert.assertNull(atom.getResidualFilter(-1));
            }
        });
    }

    @Test
    public void testPerWorkerFiltersUseSlotStatistics() {
        final AsyncFilterAtom atom = newAtomWithPerWorkerFilters();

        // maybeAcquireFilter() returns -1 for the owner even when it hands out slots, so the owner
        // reads the shared stats. Every other thread holds a slot and reads its own.
        atom.getSelectivityStats(-1).update(100, 100);
        atom.getSelectivityStats(-1).update(100, 100);
        Assert.assertFalse(atom.shouldUseLateMaterialization(-1, true, false));

        // A slot holder is unaffected by what the owner sampled.
        Assert.assertTrue(atom.shouldUseLateMaterialization(0, true, false));
    }

    @Test
    public void testThreadSafeFilterSharesOneSelectivityEma() {
        final AsyncFilterAtom atom = newAtom();

        // A thread-safe filter builds no locks, so maybeAcquireFilter() hands -1 to the owner, to
        // every reducing worker and to every work-stealing thread alike: no caller on this path
        // has a slot to key statistics on.
        Assert.assertEquals(-1, atom.maybeAcquireFilter(0, false, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));
        Assert.assertEquals(-1, atom.maybeAcquireFilter(-1, true, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER));

        // They must all reduce against one EMA. Keying the statistics on the caller instead would
        // restart warm-up per worker, and a reducing pool spreads a short parquet scan so thinly
        // that no single bucket would ever reach MIN_SAMPLES -- forcing late materialization on
        // every frame of the scan, on every execution.
        Assert.assertSame(atom.getSelectivityStats(-1), atom.getSelectivityStats(0));
        Assert.assertSame(atom.getSelectivityStats(-1), atom.getSelectivityStats(7));

        // So MIN_SAMPLES frames settle the heuristic for the whole scan, whichever thread saw them.
        atom.getSelectivityStats(-1).update(100, 100);
        atom.getSelectivityStats(-1).update(100, 100);
        Assert.assertFalse(atom.shouldUseLateMaterialization(-1, true, false));
    }

    private AsyncFilterAtom newAtom() {
        return newAtom(null);
    }

    private AsyncFilterAtom newAtom(ObjList<Function> perWorkerFilters) {
        return newAtom(BooleanConstant.TRUE, perWorkerFilters);
    }

    private AsyncFilterAtom newAtom(Function filter, ObjList<Function> perWorkerFilters) {
        return newAtom(null, filter, perWorkerFilters, null, null);
    }

    private AsyncFilterAtom newAtom(
            CompiledFilter compiledFilter,
            Function filter,
            ObjList<Function> perWorkerFilters,
            Function residualFilter,
            ObjList<Function> perWorkerResidualFilters
    ) {
        final IntHashSet filterColumns = new IntHashSet();
        filterColumns.add(0);
        final IntList columnTypes = new IntList();
        columnTypes.add(0);
        return new AsyncFilterAtom(
                configuration,
                compiledFilter,
                null,
                null,
                filter,
                filterColumns,
                perWorkerFilters,
                residualFilter,
                perWorkerResidualFilters,
                columnTypes,
                false
        );
    }

    private static ObjList<Function> list(Function... functions) {
        final ObjList<Function> list = new ObjList<>(functions.length);
        for (Function function : functions) {
            list.add(function);
        }
        return list;
    }

    private AsyncFilterAtom newAtomWithPerWorkerFilters() {
        final ObjList<Function> perWorkerFilters = new ObjList<>();
        for (int i = 0; i < SLOT_COUNT; i++) {
            perWorkerFilters.add(BooleanConstant.TRUE);
        }
        return newAtom(perWorkerFilters);
    }

    private static class CursorClosedFilter extends BooleanFunction {
        private final RuntimeException failure;
        private int closeCount;
        private int cursorClosedCount;

        private CursorClosedFilter(String failureMessage) {
            this.failure = failureMessage != null ? new RuntimeException(failureMessage) : null;
        }

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public void cursorClosed() {
            cursorClosedCount++;
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public boolean getBool(Record rec) {
            return true;
        }
    }
}
