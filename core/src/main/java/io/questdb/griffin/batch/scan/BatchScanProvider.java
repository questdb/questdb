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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * A table function whose rows come in page frames, which drivers read in parallel as they read a table's.
 */
public interface BatchScanProvider {

    /**
     * Describes the scan for EXPLAIN; {@code arguments} holds the arguments of its call as written.
     */
    ExplainNode explain(ObjList<CharSequence> arguments);

    /**
     * Whether this provider reads Parquet files (enabling Parquet row-group pruning,
     * dictionary filters, and Parquet late materialization).
     */
    default boolean isParquetRead() {
        return true;
    }

    /**
     * Returns an explicit-IO scan ({@code io} / {@code direct_io}) of the {@code metadata} columns when
     * {@link #supportsExplicitIo()} is true. Closing the scan closes the provider and the conditions.
     */
    default MorselScan newExplicitScan(
            ReadPathPolicy.ReadPath readPath,
            CairoConfiguration configuration,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> conditions
    ) {
        throw new UnsupportedOperationException("explicit IO is not supported by " + getClass().getSimpleName());
    }

    /**
     * Returns a scan of the {@code metadata} columns, a projection of the provider's metadata, that skips the frames
     * whose statistics prove that no row meets {@code conditions}, which may be null. Closing the scan closes the
     * provider and the conditions.
     */
    MorselScan newScan(RecordMetadata metadata, @Nullable ObjList<PushdownFilterCondition> conditions);

    /**
     * Whether this provider can build an explicit-IO scan via {@link #newExplicitScan}.
     */
    default boolean supportsExplicitIo() {
        return false;
    }
}
