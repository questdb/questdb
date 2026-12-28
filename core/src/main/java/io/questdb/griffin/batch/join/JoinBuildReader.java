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
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Reads the rows of a build that a join returns by themselves, such as those of a RIGHT join that nothing matched, on one
 * driver, once every probe ended. The drivers share the build's units.
 */
final class JoinBuildReader implements QuietCloseable {
    private final JoinBuild build;
    private final SharedOpen.Hold<BatchOpen> hold;
    private final KeptDriver state;
    private final ObjList<SymbolTable> symbols = new ObjList<>();
    private SqlExecutionCircuitBreaker circuitBreaker;
    private @Nullable SqlExecutionContext executionContext;
    private long handle;
    private int stateJoin;

    JoinBuildReader(JoinBuild build, @Nullable ExecutionMemory memory) {
        this.build = build;
        this.hold = build.newHold();
        // a block reader exchanges its row list with the output batch, so both share the same tag
        this.state = new KeptDriver(memory, MemoryTag.NATIVE_DEFAULT) {
            @Override
            public long create(long allocator) {
                return NativeJoins.createReader(build.getNativeSpec(), allocator);
            }

            @Override
            public void destroy(long address) {
                NativeJoins.destroyReader(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativeJoins.renewReader(address, excess);
            }
        };
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        Misc.free(state);
        CairoException.rethrowCleanupFailure(failure);
    }

    void begin(long unit) {
        if (handle == 0) {
            handle = state.open(executionContext);
        }
        NativeJoins.beginUnit(handle, build.getRows(), unit);
    }

    /**
     * Writes the next rows of the unit to {@code output}, and returns whether the unit has more.
     */
    boolean next(BatchView output) {
        final NativeOutputs rows = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        while (true) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            final int progress = NativeJoins.readUnit(handle, build.getRows(), rows.getAddress());
            if (progress != NativeRowBatch.PROGRESS_NOT_DONE) {
                assert progress == NativeRowBatch.PROGRESS_HAS_OUTPUT || progress == NativeRowBatch.PROGRESS_NEEDS_INPUT;
                build.getSpec().publish(null, rows, build, symbols, 0, output);
                return progress == NativeRowBatch.PROGRESS_HAS_OUTPUT;
            }
        }
    }

    /**
     * Opens the reader after a probe of the execution, which opens the build.
     */
    void open(BatchOpen open) throws SqlException {
        hold.attach(open);
        executionContext = open.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        build.getSpec().openSymbols(build, symbols);
        if (stateJoin != build.getCurrent()) {
            state.destroy();
            stateJoin = build.getCurrent();
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        state.release();
        handle = 0;
        circuitBreaker = null;
        executionContext = null;
        failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
        symbols.clear();
        return hold.detach(failure);
    }
}
