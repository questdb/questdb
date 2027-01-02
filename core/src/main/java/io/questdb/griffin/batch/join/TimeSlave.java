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
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The right side of an ASOF, LT or HORIZON JOIN, as one driver of the join reads it through the kernels: rows that a
 * {@link TimeBuild} collected, or a table that a {@link FrameReader} searches in place.
 */
sealed interface TimeSlave extends QuietCloseable permits TimeBuild.Reader, FrameReader {

    /**
     * The values of the RECORD columns of the open side, or null when it has none.
     */
    @Nullable KeptRecords getRecords();

    /**
     * The address of the rows in the open execution, those of a build or a table of the kernels.
     */
    long getRows();

    /**
     * The specification of the side, from the build of the slave on.
     */
    long getSpec();

    /**
     * The symbol tables of the open side.
     */
    SymbolTableSource getSymbols();

    /**
     * Whether the side has no rows that threads could share: it tells that it has too few, see {@link BatchRuntime#isSmall},
     * or each driver reads those that it needs itself.
     */
    boolean isSmall();

    void open(BatchOpen open) throws SqlException;

    @Nullable Throwable release(@Nullable Throwable failure);
}
