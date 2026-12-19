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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.TableToken;
import io.questdb.std.Files;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Once armed, runs an action at the first read-only open of a column file in one base partition.
 * {@link #arm} then fails that open, which is what a bad partition read inside a repair replay
 * looks like: a fault that is not a base metadata change, so the view recovers from it as a
 * mid-drain failure. {@link #runAtTheFirstRead} lets the open go ahead, so the action runs inside
 * the repair's read. Only a reader opens a partition's column files read-only, and the callers arm
 * it once the base has applied what the repair reads and every pooled reader is gone, so the
 * repair's own read is the first to open that partition.
 */
final class LiveViewBasePartitionReadFault extends TestFilesFacadeImpl {
    private final AtomicBoolean hasFired = new AtomicBoolean();
    private final AtomicBoolean isArmed = new AtomicBoolean();
    private volatile boolean isFailingTheRead;
    private volatile Runnable onRead;
    private volatile String partitionPathPart;

    @Override
    public long openRO(LPSZ name) {
        if (isArmed.get()
                && Utf8s.containsAscii(name, partitionPathPart)
                && Utf8s.endsWithAscii(name, ".d")
                && isArmed.compareAndSet(true, false)) {
            onRead.run();
            hasFired.set(true);
            if (isFailingTheRead) {
                return -1;
            }
        }
        return super.openRO(name);
    }

    void arm(TableToken baseToken, String partitionName, Runnable onFault) {
        arm(baseToken, partitionName, onFault, true);
    }

    // Cancels the action arm or runAtTheFirstRead armed, if it has not run.
    void disarm() {
        isArmed.set(false);
    }

    boolean hasFired() {
        return hasFired.get();
    }

    void runAtTheFirstRead(TableToken baseToken, String partitionName, Runnable action) {
        arm(baseToken, partitionName, action, false);
    }

    private void arm(TableToken baseToken, String partitionName, Runnable onRead, boolean isFailingTheRead) {
        this.partitionPathPart = Files.SEPARATOR + baseToken.getDirName() + Files.SEPARATOR + partitionName;
        this.onRead = onRead;
        this.isFailingTheRead = isFailingTheRead;
        hasFired.set(false);
        isArmed.set(true);
    }
}
