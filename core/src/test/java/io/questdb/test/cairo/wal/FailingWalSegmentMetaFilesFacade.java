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

package io.questdb.test.cairo.wal;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;

import java.io.File;

/**
 * Fails, once armed, an open of a segment's {@code _meta} that a WAL writer makes as it applies a column change of its
 * table to itself, which it does once the sequencer has committed the change: the change stands, while the writer
 * fails. See {@link #arm(TableToken, int)} for the writer that made the change, and {@link #armForWal(TableToken, int)}
 * for one that replays it. The table's directory name must be ASCII.
 */
public class FailingWalSegmentMetaFilesFacade extends TestFilesFacadeImpl {
    private String excludedWalDir;
    private int failureCount;
    private boolean isArmed;
    private String metaFileSuffix;
    private int opensToSkip;
    private String walDirPrefix;

    /**
     * Arms the fault for the second open of a {@code _meta} by a writer of the table other than the excluded one, after
     * the one its constructor makes, such as a writer that the pool creates for a change while the test holds the
     * excluded writer with rows it has not committed. A writer with an empty segment opens it as it applies the change.
     */
    public synchronized void arm(TableToken tableToken, int excludedWalId) {
        walDirPrefix = File.separator + tableToken.getDirName() + File.separator + WalUtils.WAL_NAME_BASE;
        excludedWalDir = walDirPrefix + excludedWalId + File.separator;
        metaFileSuffix = File.separator + TableUtils.META_FILE_NAME;
        opensToSkip = 1;
        isArmed = true;
    }

    /**
     * Arms the fault for the next open of a {@code _meta} by the writer of the WAL, such as a writer that the test
     * holds with rows it has not committed while another writer changes the columns: it opens it as it replays the
     * change.
     */
    public synchronized void armForWal(TableToken tableToken, int walId) {
        walDirPrefix = File.separator + tableToken.getDirName() + File.separator
                + WalUtils.WAL_NAME_BASE + walId + File.separator;
        excludedWalDir = null;
        metaFileSuffix = File.separator + TableUtils.META_FILE_NAME;
        opensToSkip = 0;
        isArmed = true;
    }

    public synchronized int getFailureCount() {
        return failureCount;
    }

    @Override
    public long openRW(LPSZ name, int opts) {
        if (isFailing(name)) {
            return -1;
        }
        return super.openRW(name, opts);
    }

    private synchronized boolean isFailing(LPSZ name) {
        if (!isArmed) {
            return false;
        }
        if (!Utf8s.containsAscii(name, walDirPrefix)
                || excludedWalDir != null && Utf8s.containsAscii(name, excludedWalDir)
                || !Utf8s.endsWithAscii(name, metaFileSuffix)) {
            return false;
        }
        if (opensToSkip > 0) {
            opensToSkip--;
            return false;
        }
        isArmed = false;
        failureCount++;
        return true;
    }
}
