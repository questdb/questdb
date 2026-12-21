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


package io.questdb.test.griffin.engine.functions.conditional;

import io.questdb.griffin.engine.functions.conditional.WideKeyIndex;
import org.junit.Assert;
import org.junit.Test;

public class WideKeyIndexTest {
    private static final int KEY_COUNT = 1_000;

    @Test
    public void testClear() {
        // The binder reuses one index for the keys of every switch it binds: after a clear, no key
        // of the grown index is left, and the keys index from 0 again
        final WideKeyIndex index = new WideKeyIndex();
        for (int i = 0; i < KEY_COUNT; i++) {
            Assert.assertEquals(-1, add(index, 0, i));
        }
        index.clear();
        Assert.assertEquals(0, index.size());
        for (int i = 0; i < KEY_COUNT; i++) {
            Assert.assertEquals(-1, indexOf(index, 0, i));
        }
        Assert.assertEquals(-1, add(index, 0, KEY_COUNT - 1));
        Assert.assertEquals(0, indexOf(index, 0, KEY_COUNT - 1));
        Assert.assertEquals(0, add(index, 0, KEY_COUNT - 1));
        Assert.assertEquals(1, index.size());
    }

    @Test
    public void testKeysThatDifferInOneLong() {
        // Enough keys that the index grows several times and the lookups of most values that are
        // no key probe slots that hold keys differing from them in that long only
        for (int position = 0; position < 4; position++) {
            final WideKeyIndex index = new WideKeyIndex();
            for (int i = 0; i < KEY_COUNT; i++) {
                Assert.assertEquals(-1, add(index, position, 2L * i));
            }
            Assert.assertEquals(KEY_COUNT, index.size());
            for (int i = 0; i < KEY_COUNT; i++) {
                Assert.assertEquals(i, indexOf(index, position, 2L * i));
                Assert.assertEquals(-1, indexOf(index, position, 2L * i + 1));
                Assert.assertEquals(i, add(index, position, 2L * i));
            }
            Assert.assertEquals(KEY_COUNT, index.size());
        }
    }

    private static int add(WideKeyIndex index, int position, long value) {
        return index.add(
                position == 0 ? value : -7,
                position == 1 ? value : -7,
                position == 2 ? value : -7,
                position == 3 ? value : -7
        );
    }

    private static int indexOf(WideKeyIndex index, int position, long value) {
        return index.indexOf(
                position == 0 ? value : -7,
                position == 1 ? value : -7,
                position == 2 ? value : -7,
                position == 3 ? value : -7
        );
    }
}
