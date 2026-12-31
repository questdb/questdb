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

import io.questdb.cairo.wal.WalSkips;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

/**
 * Definition files that an engine extension keeps for a table, next to the engine's own ({@code _meta},
 * {@code _mv}, {@code _view}): in the table directory and in its sequencer directory. The engine writes them
 * while it creates the table, before {@code _txn} marks the table as created, so a crash cannot leave a
 * created table without them. Checkpoint, snapshot restore and REBASE WAL carry each one that exists, as
 * they carry the engine's own definition files; a checkpoint takes those of the table directory at the
 * transaction of the data it copies, see {@link #checkpointDefinitionFiles}. A {@link Reader} renders what
 * the files define, for {@code SHOW CREATE} and {@code tables()}.
 * <p>
 * The engine has a single extension, see {@link CairoEngine#getTableDefinitionExtension()}. The open source
 * engine has none: {@link #NONE}.
 */
public interface TableDefinitionExtension {
    TableDefinitionExtension NONE = new TableDefinitionExtension() {
        private final ReadOnlyObjList<String> names = new ObjList<>();

        @Override
        public void convertDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                @Nullable TableStructure structure,
                int commitMode
        ) {
        }

        @Override
        public ReadOnlyObjList<String> getDefinitionFileNames() {
            return names;
        }

        @Override
        public ReadOnlyObjList<String> getTablesColumnNames() {
            return names;
        }

        @Override
        public Reader newReader() {
            return Reader.NONE;
        }

        @Override
        public void writeDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                TableStructure structure,
                int commitMode
        ) {
        }
    };

    /**
     * Copies a definition file of a table, when it has one, from the directory that {@code srcPath} holds up to
     * {@code srcDirLen} to the one that {@code dstPath} holds up to {@code dstDirLen}. A file that vanishes before
     * the copy belongs to a table being dropped, which a checkpoint does not need to restore whole. Leaves both
     * paths at their lengths.
     */
    static void copyDefinitionFile(
            FilesFacade ff,
            Path srcPath,
            int srcDirLen,
            Path dstPath,
            int dstDirLen,
            TableToken tableToken,
            CharSequence fileName
    ) {
        try {
            final LPSZ src = srcPath.trimTo(srcDirLen).concat(fileName).$();
            if (ff.exists(src) && ff.copy(src, dstPath.trimTo(dstDirLen).concat(fileName).$()) < 0
                    && !Files.isErrnoFileDoesNotExist(ff.errno())) {
                throw CairoException.critical(ff.errno()).put("could not copy table definition file [table=").put(tableToken)
                        .put(", file=").put(fileName).put(']');
            }
        } finally {
            srcPath.trimTo(srcDirLen);
            dstPath.trimTo(dstDirLen);
        }
    }

    /**
     * Copies the definition files of a table directory, the one that {@code srcPath} holds up to {@code srcDirLen},
     * into a checkpoint's copy of it, the one that {@code dstPath} holds up to {@code dstDirLen}, as they were at
     * {@code seqTxn}: the table's transaction that the checkpoint copies the data at. A file that the WAL apply
     * changes along with the data can be ahead of that transaction by then. The checkpoint calls it once it holds
     * the table's data at {@code seqTxn}, before it copies anything else of the table. Leaves both paths at their
     * lengths.
     * <p>
     * The default copies each file there is as it is: the files of an extension that never changes them after it
     * creates the table.
     *
     * @return false when the files cannot be copied as they were at {@code seqTxn}: the checkpoint copies the table
     * again, its data at a later transaction
     */
    default boolean checkpointDefinitionFiles(
            FilesFacade ff,
            Path srcPath,
            int srcDirLen,
            Path dstPath,
            int dstDirLen,
            TableToken tableToken,
            long seqTxn
    ) {
        final ReadOnlyObjList<String> fileNames = getDefinitionFileNames();
        for (int i = 0, n = fileNames.size(); i < n; i++) {
            copyDefinitionFile(ff, srcPath, srcDirLen, dstPath, dstDirLen, tableToken, fileNames.getQuick(i));
        }
        return true;
    }

    /**
     * Brings the definition files in the table directory that {@code path} holds up to {@code dirLen} in line
     * with a conversion of the table's type, which the engine runs at start-up; {@code tableToken} has the new
     * type. A table that becomes a WAL table comes with {@code structure}: the table directory gets the
     * definition files {@link #writeDefinitionFiles} gives a new table, before the engine creates the table's
     * sequencer directory, which gets the same as it does for a new table. A table that leaves WAL comes without
     * it. Leaves {@code path} at {@code dirLen}.
     *
     * @param structure  the table's structure when it becomes a WAL table, null when it leaves WAL
     * @param commitMode the durability the engine applies to the table's other definition files
     */
    void convertDefinitionFiles(
            FilesFacade ff,
            Path path,
            int dirLen,
            TableToken tableToken,
            @Nullable TableStructure structure,
            int commitMode
    );

    /**
     * Names of extension definition files snapshotted inside {@link DurableEpochManifest} v4 save points
     * when at least one of those files exists in the table directory. Empty in open-source QuestDB.
     */
    default ReadOnlyObjList<String> getAdaptiveSnapshotFileNames() {
        return NONE.getDefinitionFileNames();
    }

    /**
     * Names of the definition files the extension may keep for a table. The same names are used in the
     * table directory and in the sequencer directory; any of them may be absent in either.
     */
    ReadOnlyObjList<String> getDefinitionFileNames();

    /**
     * Names of the columns that {@code tables()} shows after its own, in order: STRING columns that
     * {@link Reader#putTablesColumn} fills.
     */
    ReadOnlyObjList<String> getTablesColumnNames();

    default boolean isRemoteSourceTxnAlreadyApplied(
            TableToken tableToken,
            long committedSeqTxn,
            long sourceEpoch,
            long sourceTxn
    ) {
        return false;
    }

    /**
     * Creates a reader of the definitions. Its owner, such as a cursor, keeps it for as long as it lives,
     * reads any number of tables with it, and closes it when it closes itself.
     */
    Reader newReader();

    default void onBeforeRemoteSourceTxnCommit(
            TableToken tableToken,
            long committedSeqTxn,
            long localSeqTxn,
            long sourceEpoch,
            long sourceTxn,
            long sourceCommitTs,
            int commitMode
    ) {
    }

    /**
     * Rewinds any uncommitted tentative definition write ahead of {@code committedSeqTxn} before WAL transactions
     * are skipped past {@code committedSeqTxn}. Also takes back a change that the table applied and a SKIP record
     * up to {@code skipEndSeqTxn} names: the table passes the record without the change that the primary skipped.
     *
     * @param walSkips the SKIP records of the table's log past {@code committedSeqTxn}
     */
    default void onBeforeSkipWalTransactions(
            TableToken tableToken,
            long committedSeqTxn,
            long skipEndSeqTxn,
            WalSkips walSkips,
            int commitMode
    ) {
    }

    /**
     * Populates the extension's definition files in a rebased table's staging directory ({@code dstDir})
     * and its freshly created sequencer directory ({@code dstSeqDir}) from the source table directory
     * ({@code srcDir}). {@link io.questdb.cairo.wal.WalUtils#cloneTableDirForRebase} excludes every
     * filename returned by {@link #getDefinitionFileNames()} from its verbatim root-file copy and
     * delegates both table-directory and sequencer-directory population to this method after creating
     * {@code txn_seq/}. Implementations must leave {@code srcDir}, {@code dstDir}, and {@code dstSeqDir}
     * at their entry lengths.
     * <p>
     * The default copies each existing definition file from {@code srcDir} into both {@code dstDir}
     * and {@code dstSeqDir}, suitable for extensions whose definition files do not depend on the
     * sequencer transaction number.
     */
    default void rebaseDefinitionFiles(
            FilesFacade ff,
            Path srcDir,
            Path dstDir,
            Path dstSeqDir,
            TableToken tableToken
    ) {
        final int srcLen = srcDir.size();
        final int dstLen = dstDir.size();
        final int dstSeqLen = dstSeqDir.size();
        final ReadOnlyObjList<String> fileNames = getDefinitionFileNames();
        for (int i = 0, n = fileNames.size(); i < n; i++) {
            final String fileName = fileNames.getQuick(i);
            copyDefinitionFile(ff, srcDir, srcLen, dstDir, dstLen, tableToken, fileName);
            copyDefinitionFile(ff, srcDir, srcLen, dstSeqDir, dstSeqLen, tableToken, fileName);
        }
    }

    /**
     * Reconciles any uncommitted tentative write in the extension's adaptive-tracked definition files
     * back to {@code seqTxn} before a save point snapshots them. Only rewrites a file when it holds
     * a tentative write ahead of {@code seqTxn}. Leaves {@code tablePath} at {@code rootLen}.
     */
    default void reconcileUncommittedDefinitionFiles(
            FilesFacade ff,
            Path tablePath,
            int rootLen,
            TableToken tableToken,
            long seqTxn,
            int commitMode
    ) {
    }

    /**
     * Writes the definition files of a table being created into the directory that {@code path} holds up
     * to {@code dirLen}: the engine calls it for the table directory, before {@code _txn} is written, and
     * for the sequencer directory. Leaves {@code path} at {@code dirLen}.
     *
     * @param commitMode the durability the engine applies to the table's other definition files
     */
    void writeDefinitionFiles(
            FilesFacade ff,
            Path path,
            int dirLen,
            TableToken tableToken,
            TableStructure structure,
            int commitMode
    );

    /**
     * Renders the extension's definition of existing tables. Not thread-safe: each owner has its own.
     * {@link #close()} releases what the reader holds, and the reader stays usable after it.
     */
    interface Reader extends QuietCloseable {
        Reader NONE = new Reader() {
            @Override
            public void close() {
            }

            @Override
            public void putCreateClauses(TableToken tableToken, CharSink<?> sink) {
            }

            @Override
            public boolean putTablesColumn(TableToken tableToken, int columnIndex, CharSink<?> sink) {
                return false;
            }
        };

        /**
         * Resets any per-row cached definition state before {@code tables()} moves to a new row or
         * restarts iteration.
         */
        default void onNextTablesRow() {
        }

        /**
         * Appends the clauses that recreate the extension's definition of an existing table or materialized
         * view to the DDL that {@code SHOW CREATE} renders, before its terminating semicolon. Appends nothing
         * when the table has no definition of its own.
         */
        void putCreateClauses(TableToken tableToken, CharSink<?> sink);

        /**
         * Puts the value of a table into {@code sink}, for the column of {@code tables()} that
         * {@link #getTablesColumnNames()} names at {@code columnIndex}.
         *
         * @return false when the table has no value there, which {@code tables()} shows as NULL
         */
        boolean putTablesColumn(TableToken tableToken, int columnIndex, CharSink<?> sink);
    }
}
