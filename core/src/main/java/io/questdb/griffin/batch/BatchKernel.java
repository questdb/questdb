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

import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

public interface BatchKernel {
    void append(int row, ColumnBuffer output);

    /**
     * Writes the rows into {@code output}, which holds no row yet, and returns the completed prefix. A value that fails
     * is an error of its cell ({@link ColumnBuffer#appendFailedValue}); a supplied error state retains any other failure
     * of a later row for its consumer.
     */
    default int write(int count, ColumnBuffer output, @Nullable AsyncQueryErrorState error) {
        int row = 0;
        try {
            for (; row < count; row++) {
                try {
                    append(row, output);
                } catch (RuntimeException failure) {
                    output.appendFailedValue(row, failure);
                }
            }
        } catch (RuntimeException failure) {
            if (error == null) {
                throw failure;
            }
            BatchOperator.deferRowError(error, row, failure);
        }
        return row;
    }

    /**
     * A part of an expression that reads the batch it evaluates: the expression binds it to each batch, and releases it
     * when the execution ends.
     */
    interface Bound {
        void bind(BatchView input);

        default void release() {
        }
    }

    /**
     * A part of an expression that completes at the end of the compile, once the functions its readers evaluate exist.
     */
    @FunctionalInterface
    interface Preparable {
        void prepare(BatchExpressionCompiler compiler) throws SqlException;
    }

    /**
     * A part of an expression that lives for an execution: the expression opens it, rewinds it, releases it when the
     * execution ends and closes it with the expression.
     */
    interface State extends QuietCloseable {
        @Override
        default void close() {
        }

        default void cursorClosed() {
        }

        /**
         * Ends the execution as {@link #cursorClosed()} does; with {@code retainScratch} the part keeps the scratch memory
         * a repeated execution would allocate again, see {@link LiveViewWalInput.ScratchRetaining#releaseScratch}.
         */
        default void cursorClosed(boolean retainScratch) {
            cursorClosed();
        }

        void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException;

        /**
         * Whether a rewind of the expression rewinds the parts compiled for the arguments of the call this part
         * evaluates, as a function's {@code toTop} rewinds its arguments.
         */
        default boolean isRewindingArguments() {
            return true;
        }

        default void toTop() {
        }
    }
}
