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

import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.JUnitCore;
import org.junit.runner.Request;
import org.junit.runner.Result;

/**
 * {@link AbstractLiveViewTest#clearSeedFilter()} ends the filter a test installs through
 * {@link AbstractLiveViewTest#installSeedFilter} with that test, so test_latched_counter() in a later test of the
 * JVM runs without it. AbstractTest shuffles the tests of a class, so this test runs the two tests of
 * {@link FilterThenQuery} one after another through {@link JUnitCore}, the filter first.
 * <p>
 * Not an AbstractTest itself: it runs one through {@link JUnitCore}, and the two would share the static test root.
 */
public class LiveViewSeedFilterCleanupTest {
    // lets FilterThenQuery run its tests; run on their own, they skip them
    private static volatile boolean isEnabled;

    @Test
    public void testLaterTestRunsWithoutEarlierSeedFilter() {
        isEnabled = true;
        try {
            assertPasses(new JUnitCore().run(Request.method(FilterThenQuery.class, "testInstallsSeedFilter")));
            assertPasses(new JUnitCore().run(Request.method(FilterThenQuery.class, "testLatchedCounterWithoutFilter")));
        } finally {
            isEnabled = false;
            // a clearSeedFilter() that leaves the filter in place fails this test, not the later tests of the JVM
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    private static void assertPasses(Result result) {
        Assert.assertEquals(1, result.getRunCount());
        Assert.assertEquals(0, result.getAssumptionFailureCount());
        Assert.assertEquals(result.getFailures().toString(), 0, result.getFailureCount());
    }

    /**
     * Runs only from {@link LiveViewSeedFilterCleanupTest}: run on its own, it skips both tests.
     */
    public static class FilterThenQuery extends AbstractLiveViewTest {

        @Test
        public void testInstallsSeedFilter() {
            Assume.assumeTrue(isEnabled);
            // A filter of a view the next test does not have: left in place, it fails that test's query.
            installSeedFilter("lv", x -> false);
        }

        @Test
        public void testLatchedCounterWithoutFilter() throws Exception {
            Assume.assumeTrue(isEnabled);
            // with no filter installed, test_latched_counter() passes every row
            assertQuery("SELECT x FROM long_sequence(3) WHERE test_latched_counter()").returns("""
                    x
                    1
                    2
                    3
                    """);
        }
    }
}
