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
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeWindowJoins;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The slave rows of a WINDOW JOIN step, as one driver of the join reads them through the kernels of
 * {@link NativeWindowJoins}: all of them, which a {@link TimeBuild} collected, or those of the windows of the driver's rows,
 * which {@link WindowSlices} reads from a table.
 */
sealed interface WindowSlave extends QuietCloseable permits TimeBuild.Reader, WindowSlices {

    /**
     * Has {@code driver} begin with the first of {@code rowCount} master rows, whose columns are described at
     * {@code columns}, once it can read the slave rows of their windows, and returns how many these are, at least one. The
     * call after one that a wait ended goes on with the same rows.
     */
    int begin(long driver, long columns, int columnCount, int rowCount);

    /**
     * The values of the RECORD columns of the open side, or null when it has none.
     */
    @Nullable KeptRecords getRecords();

    /**
     * The address of the side that has the rows, or 0 when the driver has them.
     */
    long getRows();

    /**
     * The symbol tables of the open side.
     */
    SymbolTableSource getSymbols();

    /**
     * The specification of the join, which is open.
     */
    WindowJoinSpec getWindow();

    /**
     * Whether the side has no rows that threads could share: it tells that it has too few, see {@link BatchRuntime#isSmall},
     * or each driver reads those that it needs itself.
     */
    boolean isSmall();

    void open(BatchOpen open) throws SqlException;

    /**
     * Adds what the side read in this execution to {@code sink}, see {@link BatchOperator#readEvidence}.
     */
    default void readEvidence(ExchangeEvidence sink) {
    }

    @Nullable Throwable release(@Nullable Throwable failure);
}
