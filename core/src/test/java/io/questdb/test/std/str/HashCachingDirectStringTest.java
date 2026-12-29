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

package io.questdb.test.std.str;

import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.HashCachingDirectString;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.tools.TestUtils.assertMemoryLeak;

public class HashCachingDirectStringTest {

    @Test
    public void testHashFollowsBoundChars() throws Exception {
        final String[] values = {"", "a", "ab", "symbol", "\u043F\u0440\u0438\u0432\u0435\u0442", "\uD83D\uDE00", "x".repeat(100)};
        assertMemoryLeak(() -> {
            final long mem = Unsafe.malloc(200, MemoryTag.NATIVE_DEFAULT);
            try {
                final DirectString view = new HashCachingDirectString();
                for (String value : values) {
                    for (int i = 0; i < value.length(); i++) {
                        Unsafe.putChar(mem + 2L * i, value.charAt(i));
                    }
                    // String.hashCode() is the reference: Chars.hashCode() uses the same polynomial.
                    Assert.assertEquals(value.hashCode(), view.of(mem, mem + 2L * value.length()).hashCode());
                    Assert.assertEquals(value.hashCode(), view.of(mem, value.length()).hashCode());
                    Assert.assertEquals(value.hashCode(), Chars.hashCode(view));
                }
                view.clear();
                Assert.assertEquals(new DirectString().hashCode(), view.hashCode());
            } finally {
                Unsafe.free(mem, 200, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testHashesBoundCharsOnce() throws Exception {
        assertMemoryLeak(() -> {
            final long mem = Unsafe.malloc(4, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putChar(mem, 'a');
                Unsafe.putChar(mem + 2, 'b');
                final DirectString view = new HashCachingDirectString().of(mem, 2);
                Assert.assertEquals("ab".hashCode(), view.hashCode());

                // Only a view that reads the chars again can notice the change, which its contract rules out.
                Unsafe.putChar(mem, 'c');
                Assert.assertEquals("ab".hashCode(), view.hashCode());
                Assert.assertEquals("ab".hashCode(), Chars.hashCode(view));

                Assert.assertEquals("cb".hashCode(), view.of(mem, mem + 4).hashCode());
                Unsafe.putChar(mem, 'd');
                Assert.assertEquals("db".hashCode(), view.of(mem, 2).hashCode());
            } finally {
                Unsafe.free(mem, 4, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testIsRawView() {
        Assert.assertTrue(DirectString.isRawView(new HashCachingDirectString()));
    }
}
