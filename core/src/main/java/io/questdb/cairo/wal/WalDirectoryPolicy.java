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

package io.questdb.cairo.wal;

import io.questdb.cairo.TableToken;
import io.questdb.std.str.Path;

public interface WalDirectoryPolicy {
    /**
     * Called once at the start of a {@link WalPurgeJob} sequencer-part check sweep for a single table.
     * Policies that inspect directory state per part (such as external upload markers) may cache the
     * table's pinned part set until {@link #endSeqPartPurge()}.
     */
    default void beginSeqPartPurge() {
    }

    /**
     * Ends the sequencer-part check sweep started by {@link #beginSeqPartPurge()} and releases any
     * per-sweep cached state.
     */
    default void endSeqPartPurge() {
    }

    void initDirectory(Path dirPath);

    /**
     * Initializes a WAL segment or sequencer directory the given table owns. Policies that mark a
     * directory as owing work elsewhere (e.g. an external upload marker that pins the directory
     * against {@link WalPurgeJob}) need the token to tell whether the table participates in that
     * work at all -- a node-local table such as a live view never ships its WAL, so a marker on it
     * would pin the directory with nothing left to clear it.
     */
    default void initDirectory(Path dirPath, TableToken tableToken) {
        initDirectory(dirPath);
    }

    default void initSequencerPart(Path seqDirPath, long partId) {
    }

    boolean isInUse(Path path);

    @SuppressWarnings("SameReturnValue")
    default boolean isSeqPartInUse(Path seqDirPath, long partId) {
        return false;
    }

    /**
     * Called once {@link WalPurgeJob} deleted a sequencer part, which it does only while
     * {@link #isSeqPartInUse} says nothing pins it. Policies that keep state per part (such as
     * external upload markers) drop the part's state here, since nothing will ever clear it
     * otherwise.
     */
    default void onSequencerPartPurged(Path seqDirPath, long partId) {
    }

    void rollbackDirectory(Path path);

    boolean truncateFilesOnClose();
}