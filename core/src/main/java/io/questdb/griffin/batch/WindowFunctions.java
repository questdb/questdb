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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The legacy functions of a window whose calls do not all have kernels, through their life in each execution: which
 * functions an open reopened and initialized is what the release resets and tells that their cursor closed, and the
 * position a call that waits resumes from.
 */
final class WindowFunctions extends WindowCalls {
    final @Nullable ObjList<Pass> firstPasses;
    final @Nullable ObjList<Pass> secondPasses;
    private final ObjList<WindowFunction> functions;
    private final ObjList<SymbolTable> resultSymbolTables;
    private final @Nullable SavedPosition saved;
    private int initialized;
    private boolean isOpen;
    private int reopened;

    /**
     * Takes the functions, each of which writes its results to the column of its index, see {@link WindowCalls}.
     * {@code savedArguments}: the memoizers of the arguments a call that waits suspends in, which it reads again as it
     * resumes, or null where no call resumes.
     */
    WindowFunctions(RecordMetadata metadata, IntList sources, ObjList<WindowFunction> functions, @Nullable IntList functionOrders,
                    ObjList<IntList> orderKeys, @Nullable ObjList<MemoizerFunction> savedArguments) {
        super(metadata, sources, functions.size(), functionOrders, orderKeys);
        this.functions = functions;
        this.saved = savedArguments == null ? null : new SavedPosition(savedArguments);
        final int functionCount = functions.size();
        if (functionOrders != null && functionCount > 1) {
            firstPasses = new ObjList<>();
            secondPasses = new ObjList<>();
            addPass(firstPasses, FORWARD, false);
            for (int i = 0; i < orderKeys.size(); i++) {
                addPass(firstPasses, i, false);
                addPass(secondPasses, i, true);
            }
            addPass(firstPasses, BACKWARD, false);
            addPass(secondPasses, FORWARD, true);
        } else {
            firstPasses = null;
            secondPasses = null;
        }
        resultSymbolTables = new ObjList<>(functionCount);
        for (int i = 0; i < functionCount; i++) {
            final WindowFunction function = functions.getQuick(i);
            resultSymbolTables.add(ColumnType.isSymbol(function.getType()) ? (SymbolFunction) function : null);
        }
    }

    /** Forward, sorted and backward first passes precede every result pass, as in the cached window cursor. */
    private void addPass(ObjList<Pass> passes, int order, boolean second) {
        Pass pass = null;
        for (int i = 0; i < functions.size(); i++) {
            final WindowFunction function = functions.getQuick(i);
            final int firstOrder = getOrder(i);
            final int traversal = second && firstOrder == BACKWARD ? FORWARD : firstOrder;
            if (traversal == order && (!second || function.getPassCount() > WindowFunction.ONE_PASS)) {
                if (pass == null) {
                    pass = new Pass(order);
                    passes.add(pass);
                }
                pass.functions.add(function);
            }
        }
    }

    static final class Pass {
        final ObjList<WindowFunction> functions = new ObjList<>(1);
        final int order;

        private Pass(int order) {
            this.order = order;
        }
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(release(null), functions));
    }

    WindowFunction getFunction(int index) {
        return functions.getQuick(index);
    }

    ObjList<WindowFunction> getFunctions() {
        return functions;
    }

    @Override
    @Nullable SymbolTable getResultSymbolTable(int index) {
        return resultSymbolTables.getQuick(index);
    }

    @Override
    boolean isResultSymbolTableStatic(int index, RecordMetadata input) {
        return functions.getQuick(index) instanceof SymbolFunction symbol && symbol.isSymbolTableStatic();
    }

    @Nullable SavedPosition getSaved() {
        return saved;
    }

    @Override
    SymbolTable newResultSymbolTable(int index) {
        return ((SymbolFunction) functions.getQuick(index)).newSymbolTable();
    }

    /**
     * Opens the functions for an execution over {@code input}: reopens those that keep state, initializes them and
     * makes them check {@code circuitBreaker}, and moves them to their first row.
     */
    @Override
    void open(SymbolTableSource input, SqlExecutionContext executionContext, SqlExecutionCircuitBreaker circuitBreaker) throws SqlException {
        isOpen = true;
        this.input = input;
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        for (int i = 0, n = functions.size(); i < n; i++) {
            final WindowFunction function = functions.getQuick(i);
            reopened = i + 1;
            function.setMemoryTracker(memoryTracker);
            if (function instanceof Reopenable reopenable) {
                reopenable.reopen();
            }
        }
        for (int i = 0, n = functions.size(); i < n; i++) {
            initialized = i + 1;
            final WindowFunction function = functions.getQuick(i);
            function.init(input, executionContext);
            function.setCircuitBreaker(circuitBreaker);
        }
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).toTop();
        }
    }

    /**
     * Resets the functions the open reopened, tells those it initialized that their cursor closed and forgets the
     * resume position, keeping {@code failure} primary; the functions open again for the next execution.
     */
    @Override
    @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        if (saved != null) {
            saved.reset();
        }
        for (int i = 0; i < reopened; i++) {
            final WindowFunction function = functions.getQuick(i);
            try {
                function.reset();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if (i < initialized) {
                failure = Function.cursorClosed(failure, function);
            }
        }
        reopened = 0;
        initialized = 0;
        input = null;
        return failure;
    }

    /**
     * Where a waiting call resumes. A retained group owns the current phase, group, row, and function.
     * Its calls own separate operand memoizers, which expire after the completed row.
     */
    static final class SavedPosition {
        private final ObjList<MemoizerFunction> arguments;
        int function;
        int group;
        int output;
        int phase;
        int row;
        boolean started;

        private SavedPosition(ObjList<MemoizerFunction> arguments) {
            this.arguments = arguments;
        }

        void clearArguments() {
            for (int i = 0, n = arguments.size(); i < n; i++) {
                arguments.getQuick(i).clearMemo();
            }
        }

        void nextPhase() {
            phase++;
            group = 0;
            row = 0;
            function = 0;
        }

        private void reset() {
            function = 0;
            output = 0;
            phase = 0;
            group = 0;
            row = 0;
            started = false;
        }
    }
}
