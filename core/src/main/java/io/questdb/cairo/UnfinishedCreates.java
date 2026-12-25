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

import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.seq.TableTransactionLog;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;

/**
 * Removes at the start of the engine the directories of WAL tables and views whose CREATE was cut off, by a kill or
 * by a failure that also stopped its own clean-up, before the sequencer's log was complete. No client was told of
 * them, and they hold the name.
 * <p>
 * An interrupted ALTER TABLE SET TYPE WAL can leave a table full of rows beside a missing log, and a log can be lost.
 * So a directory goes only if the rest of the table is empty too, see {@link TableTransactionLog#isTableEmpty}, and it
 * has no partition and no WAL. Whatever can't be read keeps the directory. An empty table whose CREATE returned and
 * whose log was lost later looks the same and goes too; it already refused every write.
 * <p>
 * A copy of the database that drops empty directories takes {@code _txn_parts} from a V2 log without transactions.
 * Such a table stays, see {@link TableTransactionLog#isPartsDirLost}, and gets the directory back unless {@code _txn}
 * is missing, damaged or shows that the log had transactions.
 */
final class UnfinishedCreates {
    private static final Log LOG = LogFactory.getLog(UnfinishedCreates.class);

    private UnfinishedCreates() {
    }

    private static boolean hasDataDirectory(FilesFacade ff, Path path, int dirLen) {
        final long findPtr = ff.findFirst(path.trimTo(dirLen).$());
        if (findPtr <= 0) {
            return true;
        }
        try {
            do {
                final long pUtf8NameZ = ff.findName(findPtr);
                if (ff.isDirOrSoftLinkDirNoDots(path, dirLen, pUtf8NameZ, ff.findType(findPtr)) && !CairoKeywords.isTxnSeq(pUtf8NameZ)) {
                    return true;
                }
            } while (ff.findNext(findPtr) > 0);
            return false;
        } finally {
            ff.findClose(findPtr);
        }
    }

    // Repairs a table that lost only the parts directory of its log.
    private static boolean isUnfinished(
            CairoConfiguration configuration,
            Path path,
            TableNameRegistry tableNameRegistry,
            CharSequence dirName
    ) {
        final ReverseTableMapItem item = tableNameRegistry.getReverseMapItemByDirName(dirName);
        if (item != null && (item.isDropped() || !item.getToken().isWal())) {
            return false;
        }
        final FilesFacade ff = configuration.getFilesFacade();
        final int dirLen = path.size();
        if (!TableTransactionLog.isCreationUnfinished(ff, path.concat(WalUtils.SEQ_DIR))) {
            return false;
        }
        if (TableTransactionLog.isPartsDirLost(ff, path)) {
            // Otherwise the log lost transactions. As an empty log it would let WalPurgeJob delete their WAL.
            if (TableTransactionLog.hasNoAppliedTransactions(ff, path.trimTo(dirLen))) {
                restorePartsDir(configuration, path);
            }
            return false;
        }
        return TableTransactionLog.isTableEmpty(ff, path.trimTo(dirLen))
                // Also with a registry entry: a conversion to non-WAL removes the log before it updates the registry.
                && isWalInMetadata(ff, path.trimTo(dirLen).concat(TableUtils.META_FILE_NAME))
                && !hasDataDirectory(ff, path, dirLen);
    }

    private static boolean isWalInMetadata(FilesFacade ff, Path metaPath) {
        final long fd = ff.openRONoCache(metaPath.$());
        if (fd < 0) {
            return false;
        }
        long buf = 0;
        try {
            buf = Unsafe.malloc(Byte.BYTES, MemoryTag.NATIVE_DEFAULT);
            return ff.read(fd, buf, Byte.BYTES, TableUtils.META_OFFSET_WAL_ENABLED) == Byte.BYTES && Unsafe.getByte(buf) == 1;
        } finally {
            if (buf != 0) {
                Unsafe.free(buf, Byte.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
            ff.close(fd);
        }
    }

    private static void restorePartsDir(CairoConfiguration configuration, Path path) {
        final FilesFacade ff = configuration.getFilesFacade();
        final int dirLen = path.size();
        LOG.advisory().$("creating the missing parts directory of a transaction log [path=").$(path).I$();
        if (ff.mkdir(path.concat(WalUtils.SEQ_DIR).concat(WalUtils.TXNLOG_PARTS_DIR).$(), configuration.getMkDirMode()) != 0) {
            throw CairoException.critical(ff.errno()).put("could not create directory [path=").put(path).put(']');
        }
        // As the creation of the log does.
        if (CommitMode.isPowerLossDurable(configuration.getCommitMode())) {
            DurableEpochManifest.fsyncSequencer(configuration, path, dirLen);
        }
    }

    /**
     * The registry must be loaded. Without its lock on the database, as on a read-only instance, nothing changes:
     * another server can be creating tables there.
     *
     * @return true when it removed a directory, so that the registry must be loaded again
     */
    static boolean remove(CairoConfiguration configuration, TableNameRegistry tableNameRegistry) {
        if (!tableNameRegistry.hasRegistryLock()) {
            return false;
        }
        final FilesFacade ff = configuration.getFilesFacade();
        final ObjList<String> dirNames = new ObjList<>();
        try (Path path = new Path()) {
            final int rootLen = path.of(configuration.getDbRoot()).size();
            final Utf8StringSink dirNameSink = new Utf8StringSink();
            final long findPtr = ff.findFirst(path.$());
            if (findPtr <= 0) {
                return false;
            }
            try {
                do {
                    if (ff.isDirOrSoftLinkDirNoDots(path, rootLen, ff.findName(findPtr), ff.findType(findPtr), dirNameSink)) {
                        final String dirName = Utf8s.toString(dirNameSink);
                        try {
                            if (isUnfinished(configuration, path, tableNameRegistry, dirName)) {
                                dirNames.add(dirName);
                            }
                        } catch (CairoException e) {
                            LOG.error().$("could not check or repair an unfinished table, keeping it [dirName=").$safe(dirName)
                                    .$(", error=").$((Throwable) e).I$();
                        }
                    }
                } while (ff.findNext(findPtr) > 0);
            } finally {
                ff.findClose(findPtr);
            }

            for (int i = 0, n = dirNames.size(); i < n; i++) {
                final String dirName = dirNames.getQuick(i);
                LOG.advisory().$("removing a table whose creation did not finish [dirName=").$safe(dirName).I$();
                removeTableDirectory(ff, path.trimTo(rootLen).concat(dirName));
                // The statement held the table's lock when it was cut off.
                ff.removeQuiet(TableUtils.lockName(path.trimTo(rootLen).concat(dirName)));
            }
        }
        return dirNames.size() > 0;
    }

    /**
     * Removes the table's directory, and the one in the volume when it is a link to it.
     *
     * @param path the table's directory; restored on return
     * @return false when something is left
     */
    static boolean removeTableDirectory(FilesFacade ff, Path path) {
        final int dirLen = path.size();
        Path volumeTarget = null;
        if (ff.isSoftLink(path.$())) {
            volumeTarget = Path.getThreadLocal2("");
            if (!ff.readLink(path, volumeTarget)) {
                volumeTarget = null;
            }
        }
        // First of all: without it the rest of a removal that is cut off is not taken for a table.
        ff.removeQuiet(path.concat(TableUtils.TXN_FILE_NAME).$());
        path.trimTo(dirLen);
        boolean isRemoved = true;
        if (!ff.unlinkOrRemove(path, LOG)) {
            isRemoved = false;
            LOG.error().$("could not remove the directory of an unfinished table [path=").$(path)
                    .$(", errno=").$(ff.errno()).I$();
        }
        if (volumeTarget != null && !ff.unlinkOrRemove(volumeTarget, LOG)) {
            isRemoved = false;
            LOG.error().$("could not remove the directory of an unfinished table in the volume [path=").$(volumeTarget)
                    .$(", errno=").$(ff.errno()).I$();
        }
        path.trimTo(dirLen);
        return isRemoved;
    }
}
