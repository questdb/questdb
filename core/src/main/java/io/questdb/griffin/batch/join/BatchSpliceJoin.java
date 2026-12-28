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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * SPLICE JOIN of two inputs in ascending timestamp order on one driver, master columns first. {@link SpliceInput} joins two
 * tables on several.
 */
final class BatchSpliceJoin implements BatchSource {
    private final SpliceDriver driver;
    private final KeptDriver joinState;
    private final BatchPipeline master;
    private final BatchOpen.Step openJoinStep = this::openJoin;
    private final BatchPipeline slave;
    private boolean isBegun;
    private long join;

    /**
     * Takes the inputs and {@code sweep}. {@code memory}: see {@link SpliceDriver}.
     */
    BatchSpliceJoin(BatchPipeline master, BatchPipeline slave, NativeSweep sweep, @Nullable ExecutionMemory memory) {
        this.master = master;
        this.slave = slave;
        this.driver = new SpliceDriver(master, slave, sweep, BatchView.ofBatches(sweep.getOutputColumnCount()), memory);
        this.joinState = new KeptDriver(memory) {
            @Override
            public long create(long allocator) {
                return driver.createJoin(0, allocator);
            }

            @Override
            public void destroy(long address) {
                NativeSweepJoins.destroySplice(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeSweepJoins.renewSplice(address, excess);
            }
        };
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        isBegun = false;
        driver.beginOpen(open);
        open.then(openJoinStep);
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        Misc.free(joinState);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, driver));
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        master.collectUnbuiltProducedFilters(out);
        slave.collectUnbuiltProducedFilters(out);
    }

    @Override
    public void finishRead() {
        master.finishRead();
        slave.finishRead();
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return master.hasUnreadyRuntimeFilter(candidates) || slave.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return driver.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return driver.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        if (!isBegun) {
            joinState.setBusy(true);
            // the one range is the only task
            final int taskCount = NativeSweepJoins.nextSpliceRound(join);
            assert taskCount == 1;
            driver.begin(join, 0, null);
            isBegun = true;
        }
        final BatchView view = driver.next();
        if (view == null) {
            joinState.setBusy(false);
        }
        return view;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = driver.release(failure);
        if (join != 0) {
            if (failure != null) {
                joinState.setBusy(true);
            }
            join = 0;
            joinState.release();
        }
        return failure;
    }

    private void openJoin(BatchOpen open) {
        join = joinState.open(open.getExecutionContext());
    }

    @Override
    public void stop() {
        master.stop();
        slave.stop();
    }
}
