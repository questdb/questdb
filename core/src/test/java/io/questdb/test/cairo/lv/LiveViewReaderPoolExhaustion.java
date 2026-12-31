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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.AbstractMultiTenantPool;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;

/**
 * Fills one table's reader pool when run, taking every reader the pool still has to give, so
 * the next acquisition of that table's reader finds the pool full. Installed as the engine's
 * pool listener, it gives them all back the moment the pool refuses that acquisition, before
 * the refused caller can ask again - the way busy readers come back on their own.
 * {@link #close()} gives back whatever it still holds.
 */
final class LiveViewReaderPoolExhaustion implements PoolListener, Runnable, QuietCloseable {
    private final CairoEngine engine;
    private final ObjList<TableReader> heldReaders = new ObjList<>();
    private final TableToken token;
    private boolean isArmed;
    private int refusals;

    LiveViewReaderPoolExhaustion(CairoEngine engine, TableToken token) {
        this.engine = engine;
        this.token = token;
    }

    @Override
    public void close() {
        isArmed = false;
        Misc.freeObjListAndClear(heldReaders);
    }

    @Override
    public void onEvent(byte factoryType, long thread, TableToken tableToken, short event, short segment, short position) {
        if (isArmed
                && factoryType == PoolListener.SRC_READER
                && event == PoolListener.EV_FULL
                && token.equals(tableToken)) {
            refusals++;
            close();
        }
    }

    @Override
    public void run() {
        Assert.assertEquals("the pool must be filled once", 0, heldReaders.size());
        try {
            while (true) {
                heldReaders.add(engine.getReader(token));
            }
        } catch (EntryUnavailableException full) {
            TestUtils.assertContains(full.getFlyweightMessage(), AbstractMultiTenantPool.POOL_SIZE);
        }
        Assert.assertTrue("the pool must have had readers to give", heldReaders.size() > 0);
        isArmed = true;
    }

    int getRefusals() {
        return refusals;
    }
}
