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

package io.questdb.test.cutlass.http.processors;

import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpConnectionContext;
import io.questdb.cutlass.http.HttpHeaderParser;
import io.questdb.cutlass.http.processors.JsonQueryProcessorState;
import io.questdb.network.PlainSocketFactory;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjectPool;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.test.AbstractTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

public class JsonQueryProcessorStateTest extends AbstractTest {

    @Test
    public void testResourceGroupIsTheOneOfTheRequest() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration cairoConfiguration = new DefaultTestCairoConfiguration(root);
            try (
                    HttpConnectionContext context = new HttpConnectionContext(
                            new DefaultHttpServerConfiguration(cairoConfiguration),
                            PlainSocketFactory.INSTANCE
                    );
                    JsonQueryProcessorState state = new JsonQueryProcessorState(context, cairoConfiguration.getNanosecondClock(), null)
            ) {
                Assert.assertNull(state.getResourceGroup());
                // the requests of one connection share the state
                assertResourceGroup(state, "&resource_group=dashboards", "dashboards");
                assertResourceGroup(state, "&resource_group=etl", "etl");
                assertResourceGroup(state, "&resource_group=%D0%B3%D1%80%D1%83%D0%BF%D0%BF%D0%B0", "группа");
                assertResourceGroup(state, "", null);
                assertResourceGroup(state, "&resource_group=&count=true", "");
                Assert.assertFalse(parseResourceGroup(state, "&resource_group=%C3%28"));
                assertResourceGroup(state, "&resource_group=etl", "etl");
                state.clear();
                Assert.assertNull(state.getResourceGroup());
            }
        });
    }

    private static void assertResourceGroup(JsonQueryProcessorState state, String params, @Nullable String expected) {
        Assert.assertTrue(parseResourceGroup(state, params));
        if (expected == null) {
            Assert.assertNull(state.getResourceGroup());
        } else {
            TestUtils.assertEquals(expected, state.getResourceGroup());
        }
    }

    private static boolean parseResourceGroup(JsonQueryProcessorState state, String params) {
        final String request = "GET /exec?query=x" + params + " HTTP/1.1\r\n\r\n";
        final long ptr = TestUtils.toMemory(request);
        try (HttpHeaderParser parser = new HttpHeaderParser(1024, new ObjectPool<>(DirectUtf8String.FACTORY, 16))) {
            parser.parse(ptr, ptr + request.length(), true, false);
            return state.parseResourceGroup(parser);
        } finally {
            Unsafe.free(ptr, request.length(), MemoryTag.NATIVE_DEFAULT);
        }
    }
}
