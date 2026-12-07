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

package io.questdb.test.cairo;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableDefinitionExtension;
import io.questdb.cairo.TableStructure;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * A checkpoint hands the table directory's definition files of the engine's {@link TableDefinitionExtension} to
 * the extension, with the transaction of the data it copies, before it copies anything else of the table; the
 * sequencer directory's copies go as they are.
 */
public class CheckpointDefinitionFilesTest extends AbstractCairoTest {
    private static final RecordingExtension EXTENSION = new RecordingExtension();
    private static final String FILE_NAME = "_ext";

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            protected TableDefinitionExtension newTableDefinitionExtension(CairoConfiguration configuration) {
                return EXTENSION;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Before
    public void setUp() {
        // checkpoints need sync(), which Windows does not have
        Assume.assumeTrue(Os.type != Os.WINDOWS);
        super.setUp();
        EXTENSION.clear();
    }

    @Test
    public void testCheckpointCopiesTableAgainWhenExtensionAsks() throws Exception {
        // The extension finds its files ahead of the data the checkpoint holds: the checkpoint copies the table
        // again, its data at a later transaction, and hands the files over with that one.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("t");
            final long dataTxn = engine.getTableSequencerAPI().lastTxn(tableToken);
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:01.000000Z', 2)");
            EXTENSION.copyAgainOnce = true;

            execute("CHECKPOINT CREATE");
            Assert.assertEquals(2, EXTENSION.seqTxns.size());
            Assert.assertEquals(dataTxn, EXTENSION.seqTxns.getQuick(0));
            Assert.assertEquals(dataTxn + 1, EXTENSION.seqTxns.getQuick(1));
            Assert.assertEquals(dataTxn + 1, checkpointSeqTxn(tableToken));
            assertCheckpointHasFile(tableToken, false);
            assertCheckpointHasFile(tableToken, true);
            execute("CHECKPOINT RELEASE");
        });
    }

    @Test
    public void testCheckpointHandsFilesToExtension() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1)");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("t");

            execute("CHECKPOINT CREATE");
            Assert.assertEquals(1, EXTENSION.seqTxns.size());
            Assert.assertEquals(engine.getTableSequencerAPI().lastTxn(tableToken), EXTENSION.seqTxns.getQuick(0));
            Assert.assertEquals(EXTENSION.seqTxns.getQuick(0), checkpointSeqTxn(tableToken));
            // the default copies the files as they are
            assertCheckpointHasFile(tableToken, false);
            assertCheckpointHasFile(tableToken, true);
            execute("CHECKPOINT RELEASE");
        });
    }

    private static void assertCheckpointHasFile(TableToken tableToken, boolean isSequencerDir) {
        try (Path path = new Path()) {
            path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(tableToken);
            if (isSequencerDir) {
                path.concat(WalUtils.SEQ_DIR);
            }
            Assert.assertTrue(path.toString(), configuration.getFilesFacade().exists(path.concat(FILE_NAME).$()));
        }
    }

    // The seqTxn of the table's _txn in the checkpoint.
    private static long checkpointSeqTxn(TableToken tableToken) {
        try (Path path = new Path(); TxReader txReader = new TxReader(configuration.getFilesFacade())) {
            path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).concat(tableToken)
                    .concat(TableUtils.TXN_FILE_NAME);
            txReader.ofRO(path.$(), ColumnType.TIMESTAMP, PartitionBy.DAY);
            Assert.assertTrue(txReader.unsafeLoadAll());
            return txReader.getSeqTxn();
        }
    }

    // Keeps an empty file of its own for each table, and records the transactions a checkpoint hands the files of
    // table t over with. Asked to, it finds those ahead of the data once, after the WAL apply moved the data on.
    private static class RecordingExtension implements TableDefinitionExtension {
        private final ReadOnlyObjList<String> fileNames;
        private final LongList seqTxns = new LongList();
        private volatile boolean copyAgainOnce;

        private RecordingExtension() {
            final ObjList<String> names = new ObjList<>();
            names.add(FILE_NAME);
            this.fileNames = names;
        }

        @Override
        public boolean checkpointDefinitionFiles(
                FilesFacade ff,
                Path srcPath,
                int srcDirLen,
                Path dstPath,
                int dstDirLen,
                TableToken tableToken,
                long seqTxn
        ) {
            // the engine's own tables go through the checkpoint too
            if (!Chars.equals(tableToken.getTableName(), "t")) {
                return TableDefinitionExtension.super.checkpointDefinitionFiles(ff, srcPath, srcDirLen, dstPath, dstDirLen, tableToken, seqTxn);
            }
            seqTxns.add(seqTxn);
            if (copyAgainOnce) {
                copyAgainOnce = false;
                drainWalQueue();
                return false;
            }
            return TableDefinitionExtension.super.checkpointDefinitionFiles(ff, srcPath, srcDirLen, dstPath, dstDirLen, tableToken, seqTxn);
        }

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
            return fileNames;
        }

        @Override
        public ReadOnlyObjList<String> getTablesColumnNames() {
            return TableDefinitionExtension.NONE.getTablesColumnNames();
        }

        @Override
        public boolean isTransactionLogForeign(TableToken tableToken) {
            return false;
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
            try {
                Assert.assertTrue(ff.touch(path.trimTo(dirLen).concat(FILE_NAME).$()));
            } finally {
                path.trimTo(dirLen);
            }
        }

        private void clear() {
            seqTxns.clear();
            copyAgainOnce = false;
        }
    }
}
