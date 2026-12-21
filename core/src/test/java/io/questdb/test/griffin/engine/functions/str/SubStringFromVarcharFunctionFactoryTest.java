/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
package io.questdb.test.griffin.engine.functions.str;

import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.engine.functions.str.SubStringFromVarcharFunctionFactory;
import io.questdb.std.Numbers;
import io.questdb.std.str.Utf8String;
import io.questdb.test.griffin.engine.AbstractFunctionFactoryTest;
import org.junit.Test;

public class SubStringFromVarcharFunctionFactoryTest extends AbstractFunctionFactoryTest {

    @Test
    public void testMultiByte() throws Exception {
        call(utf8("раз два"), 2).andAssert("аз два");
        call(utf8("раз два"), 7).andAssert("а");
        call(utf8("раз два"), 8).andAssert("");
        // a character of four bytes in UTF-8 is two chars of the result
        call(utf8("a\uD83D\uDE00b"), 2).andAssert("\uD83D\uDE00b");
    }

    @Test
    public void testNull() throws Exception {
        call(null, 2).andAssert(null);
        call(utf8("foo"), Numbers.INT_NULL).andAssert(null);
    }

    @Test
    public void testStart() throws Exception {
        call(utf8("foo"), 2).andAssert("oo");
        call(utf8("foo"), 4).andAssert("");
        call(utf8("foo"), 0).andAssert("foo");
        call(utf8("foo"), -3).andAssert("foo");
        call(Utf8String.EMPTY, 1).andAssert("");
    }

    @Override
    protected FunctionFactory getFunctionFactory() {
        return new SubStringFromVarcharFunctionFactory();
    }
}
