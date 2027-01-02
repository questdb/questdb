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

package io.questdb.test.griffin.engine.functions.catalogue;

import io.questdb.PropertyKey;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class SimulateWarningsFunctionTest extends AbstractCairoTest {

    @Test
    public void testSimulateWarningsRejectsNonConstantArguments() throws Exception {
        for (String devMode : new String[]{"false", "true"}) {
            for (String legacy : new String[]{"false", "true"}) {
                setProperty(PropertyKey.DEV_MODE_ENABLED, devMode);
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, legacy);
                assertMemoryLeak(() -> {
                    execute("CREATE TABLE t (s STRING)");
                    execute("INSERT INTO t VALUES ('tag')");
                    assertExceptionNoLeakCheck(
                            "SELECT simulate_warnings(s, 'w') FROM t",
                            25,
                            "expression type mismatch, expected: STRING constant, actual: STRING"
                    );
                    assertExceptionNoLeakCheck(
                            "SELECT simulate_warnings('tag', s) FROM t",
                            32,
                            "expression type mismatch, expected: STRING constant, actual: STRING"
                    );
                    bindVariableService.clear();
                    bindVariableService.setStr("s", "tag");
                    assertExceptionNoLeakCheck(
                            "SELECT simulate_warnings(:s, 'w') FROM t",
                            25,
                            "expression type mismatch, expected: STRING constant, actual: STRING"
                    );
                    execute("DROP TABLE t");
                });
            }
        }
    }

    @Test
    public void testSimulateWarningsDisabled() throws Exception {
        assertMemoryLeak(() -> assertQuery("select simulate_warnings('', '')")
                .noLeakCheck()
                .expectSize()
                .returns("simulate_warnings\n" +
                        "false\n"));
    }

    @Test
    public void testSimulateWarningsEnabled() throws Exception {
        node1.setProperty(PropertyKey.DEV_MODE_ENABLED, true);

        assertMemoryLeak(() -> {
            try (var context = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext())) {
                for (QueryEngine mode : QueryEngine.values()) {
                    context.setQueryEngine(mode);
                    try (var factory = select("select simulate_warnings('DISK FULL', 'Test warning!')", context);
                         var cursor = factory.getCursor(context)) {
                        Assert.assertEquals(1, cursor.size());
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertTrue(cursor.getRecord().getBool(0));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            }
        });
    }
}
