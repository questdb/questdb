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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.expr.NativeExpressionState;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeStreamGroups;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What has the kernel compute the key by which the rows of a {@link StreamGroupBy} arrive in order, from one of their
 * columns, for one driver.
 */
interface StreamKey extends QuietCloseable {

    /**
     * Has the driver {@code driver} of the kernel, see {@link NativeStreamGroups}, compute the key of the rows it takes in
     * the open execution.
     */
    void attachTo(long driver);

    /**
     * Ends the morsel.
     */
    default void endMorsel() {
    }

    void open(SymbolTableSource input, SqlExecutionContext executionContext) throws SqlException;

    /**
     * The rows that follow are those of morsel {@code ordinal}.
     */
    default void openMorsel(int ordinal) {
    }

    /**
     * Takes notice of the rows of {@code input} before the driver does. May wait, as {@link BatchOperator#execute} may, and
     * runs again then.
     */
    default void prepare(BatchView input) {
    }

    /**
     * Ends the execution, after which the driver of the kernel gets another key.
     */
    @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * See {@link BatchOperator#waitsAtOpen()}.
     */
    default boolean waitsAtOpen() {
        return false;
    }

    /**
     * The key that the only expression of {@code state} computes.
     */
    record Expression(NativeExpressionState state) implements StreamKey {

        @Override
        public void attachTo(long driver) {
            NativeStreamGroups.computeKey(driver, state.getKernelState());
        }

        @Override
        public void close() {
            state.close();
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext executionContext) throws SqlException {
            state.open(input, executionContext);
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return state.release(failure);
        }
    }
}
