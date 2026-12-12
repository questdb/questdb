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

package io.questdb.test.std;

import io.questdb.std.DirectUtf8KeyObjHashMap;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Utf8String;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class DirectUtf8KeyObjHashMapTest {

    @Test
    public void testPutGetRemoveClear() throws Exception {
        // key counts below, at and far past the first growth at 16 keys
        final int[] keyCounts = {0, 1, 16, 17, 200};
        TestUtils.assertMemoryLeak(() -> {
            for (int keyCount : keyCounts) {
                try (DirectUtf8Sink sink = new DirectUtf8Sink(16)) {
                    final int[] ends = new int[keyCount];
                    for (int i = 0; i < keyCount; i++) {
                        sink.put("key").put(i);
                        ends[i] = sink.size();
                    }
                    // views are taken only after the sink stopped growing, so they stay valid
                    final DirectUtf8String[] keys = new DirectUtf8String[keyCount];
                    for (int i = 0; i < keyCount; i++) {
                        keys[i] = new DirectUtf8String().of(sink.ptr() + (i == 0 ? 0 : ends[i - 1]), sink.ptr() + ends[i]);
                    }

                    final DirectUtf8KeyObjHashMap<String> map = new DirectUtf8KeyObjHashMap<>();
                    for (int i = 0; i < keyCount; i++) {
                        map.put(keys[i], "v" + i);
                    }
                    Assert.assertEquals(keyCount, map.size());
                    for (int i = 0; i < keyCount; i++) {
                        Assert.assertEquals("v" + i, map.get(new Utf8String("key" + i)));
                    }
                    Assert.assertNull(map.get(new Utf8String("missing")));

                    // a second put of a key replaces the value and keeps the size
                    if (keyCount > 0) {
                        map.put(keys[0], "replaced");
                        Assert.assertEquals(keyCount, map.size());
                        Assert.assertEquals("replaced", map.get(keys[0]));
                        map.put(keys[0], "v0");
                    }

                    // removal moves colliding keys back into place; every remaining key stays reachable
                    for (int i = 0; i < keyCount; i += 2) {
                        Assert.assertTrue(map.remove(keys[i]) > -1);
                    }
                    for (int i = 0; i < keyCount; i++) {
                        Assert.assertEquals(i % 2 == 0 ? null : "v" + i, map.get(keys[i]));
                    }
                    Assert.assertEquals(keyCount / 2, map.size());

                    map.clear();
                    Assert.assertEquals(0, map.size());
                    for (int i = 0; i < keyCount; i++) {
                        Assert.assertNull(map.get(keys[i]));
                    }
                    for (int i = 0; i < keyCount; i++) {
                        map.put(keys[i], "w" + i);
                    }
                    for (int i = 0; i < keyCount; i++) {
                        Assert.assertEquals("w" + i, map.get(keys[i]));
                    }
                }
            }
        });
    }
}
