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

package io.questdb.cairo;

import io.questdb.MessageBus;
import io.questdb.cairo.idx.IndexWriter;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;


public interface ColumnIndexer extends QuietCloseable {

    default void clearCovering() {
        // no-op by default
    }

    /**
     * Configure covering with column names so the writer can open its own
     * read-only mmaps. Used for both active and historic partitions.
     */
    default void configureCovering(
            ObjList<CharSequence> coveredColumnNames,
            LongList coveredColumnNameTxns,
            LongList coveredColumnTops,
            IntList coveredColumnShifts,
            IntList coveredColumnIndices,
            IntList coveredColumnTypes,
            int timestampColumnIndex
    ) {
        // no-op by default
    }

    default void configureCovering(
            LongList coveredColumnAddrs,
            LongList coveredColumnAuxAddrs,
            LongList coveredColumnTops,
            IntList coveredColumnShifts,
            IntList coveredColumnIndices,
            IntList coveredColumnTypes,
            int coverCount,
            int timestampColumnIndex
    ) {
    }

    void configureFollowerAndWriter(
            Path path,
            CharSequence name,
            long columnNameTxn,
            MemoryMA columnMem,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn
    );

    /**
     * Same as {@link #configureFollowerAndWriter(Path, CharSequence, long, MemoryMA, long, long, long)}, but lets the
     * caller opt into skipping the underlying writer's key-file existence probe when it has already established the
     * column had no data before this reopen's writer session began - see
     * {@link IndexWriter#of(Path, CharSequence, long, long, long, boolean)}.
     */
    default void configureFollowerAndWriter(
            Path path,
            CharSequence name,
            long columnNameTxn,
            MemoryMA columnMem,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn,
            boolean allowFreshIfMissing
    ) {
        configureFollowerAndWriter(path, name, columnNameTxn, columnMem, columnTop, partitionTimestamp, partitionNameTxn);
    }

    /**
     * Same as {@link #configureFollowerAndWriter(Path, CharSequence, long, MemoryMA, long, long, long)},
     * but opens the underlying writer via {@link IndexWriter#openOrInit(Path, CharSequence, long, long, long)}
     * so deferred frame-copy paths can initialize an absent key file or recover an uninitialised
     * partial-init leftover with no matching value files.
     */
    default void configureFollowerAndWriterOrInit(
            Path path,
            CharSequence name,
            long columnNameTxn,
            MemoryMA columnMem,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn
    ) {
        configureFollowerAndWriter(path, name, columnNameTxn, columnMem, columnTop, partitionTimestamp, partitionNameTxn);
    }

    void configureWriter(
            Path path,
            CharSequence name,
            long columnNameTxn,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn
    );

    default void discardAndClose() {
        close();
    }

    /**
     * Marks the indexer broken by the failure that stopped it, whatever it is. The writer rethrows the
     * failure once the parallel indexing of a commit finishes.
     */
    void distress(Throwable cause);

    /**
     * The failure that broke the indexer, or null while it works.
     */
    @Nullable
    Throwable getDistressCause();

    long getFd();

    long getSequence();

    IndexWriter getWriter();

    void index(FilesFacade ff, long dataColumnFd, long loRow, long hiRow);

    /**
     * See {@link IndexWriter#mergeTentativeIntoActiveIfAny()}.
     */
    default void mergeTentativeIntoActiveIfAny() {
    }

    default void publishPendingPurges(
            MessageBus messageBus,
            TableToken tableToken,
            int partitionBy,
            int timestampType,
            long currentTableTxn
    ) {
    }

    default void rebuildSidecars() {
    }

    void refreshSourceAndIndex(long loRow, long hiRow);

    /**
     * Drop the read-side state set up for the most recent seal but keep
     * the covering schema intact, so a subsequent commit() still publishes
     * a chain entry with a correct cover footer. See
     * {@link io.questdb.cairo.idx.PostingIndexWriter#releaseCoveredColumnReadMappings()}.
     */
    default void releaseCoveredColumnReadMappings() {
    }

    void releaseIndexWriter();

    /**
     * Releases the writer without persisting any of its own cached state to disk - no size-truncating close, and no
     * best-effort seal either.
     */
    void releaseIndexWriterNoTruncate();

    void resetColumnTop();

    void rollback(long maxRow);

    default void seal() {
    }

    default void setCoveredColumnAddrSizes(LongList dataSizes, LongList auxSizes) {
    }

    default void setCoveredColumnNameTxns(LongList txns) {
    }

    void sync(boolean async);

    boolean tryLock(long expectedSequence);
}
