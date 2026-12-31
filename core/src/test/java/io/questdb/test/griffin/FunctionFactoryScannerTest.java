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


package io.questdb.test.griffin;

import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCacheBuilder;
import io.questdb.griffin.FunctionFactoryScanner;
import io.questdb.griffin.engine.functions.bool.AndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;

public class FunctionFactoryScannerTest {

    @Test
    public void testFactoryWithPrivateConstructorIsSkippedSilently() {
        // GuardedFilterFunctionFactory and EagerAndFunctionFactory keep their constructors private: the engine builds
        // them itself and SQL cannot call them, so the scan leaves them out without reporting an error
        final ArrayList<FunctionFactory> factories = new ArrayList<>();
        final ByteArrayOutputStream errors = new ByteArrayOutputStream();
        final PrintStream out = System.out;
        System.setOut(new PrintStream(errors, true, StandardCharsets.UTF_8));
        try {
            FunctionFactoryScanner.scan(factories, "io.questdb.griffin.engine.functions.bool", "function_list.txt", FunctionFactoryCacheBuilder.class, "io.questdb", null);
        } finally {
            System.setOut(out);
        }
        final String printed = errors.toString(StandardCharsets.UTF_8);
        Assert.assertFalse(printed, printed.contains("error loading function"));
        boolean hasAnd = false;
        for (int i = 0, n = factories.size(); i < n; i++) {
            final FunctionFactory factory = factories.get(i);
            Assert.assertFalse(factory.getClass().getName(), factory instanceof GuardedFilterFunctionFactory || factory instanceof EagerAndFunctionFactory);
            hasAnd |= factory instanceof AndFunctionFactory;
        }
        Assert.assertTrue(hasAnd);
    }
}
