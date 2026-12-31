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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.griffin.QueryEngine;
import io.questdb.test.AbstractBootstrapTest;
import org.junit.Assert;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

/**
 * The bootstrap configuration path from {@link TestQueryEngineSwitchTest}'s javadoc:
 * {@link AbstractBootstrapTest#createDummyConfiguration(String...)} writes {@code cairo.sql.query.engine}
 * into {@code server.conf} so end-to-end server, HTTP, PGWire and QWP suites obey
 * {@code -Dquestdb.test.query.engine}, while explicit {@code extra} overrides still win.
 */
public class BootstrapQueryEngineTest extends AbstractBootstrapTest {

    @Test
    public void testBootstrapServerConfNamesTheSuiteQueryEngine() throws Exception {
        createDummyConfiguration();

        final String propertyPath = PropertyKey.CAIRO_SQL_QUERY_ENGINE.getPropertyPath();
        final String value = readProperty(propertyPath);

        Assert.assertNotNull(
                "the generated server.conf must name " + propertyPath + ", otherwise every "
                        + "AbstractBootstrapTest suite silently runs the SHIPPED default",
                value
        );
        Assert.assertEquals(
                "the generated server.conf must carry the suite query engine",
                Overrides.getTestQueryEngine().getName(),
                value
        );
        Assert.assertEquals(
                "the value must resolve to the active suite query engine, was: " + value,
                Overrides.getTestQueryEngine(),
                QueryEngine.of(value)
        );
    }

    @Test
    public void testExplicitExtraOverridesTheSuiteQueryEngine() throws Exception {
        final String propertyPath = PropertyKey.CAIRO_SQL_QUERY_ENGINE.getPropertyPath();
        final QueryEngine other = Overrides.isBatchTestEngine() ? QueryEngine.LEGACY : QueryEngine.BATCH;
        createDummyConfiguration(propertyPath + "=" + other.getName());

        Assert.assertEquals(
                "an explicit extra must win over the suite default",
                other.getName(),
                readProperty(propertyPath)
        );
    }

    @Test
    public void testBootstrapBatchReadModeProperties() throws Exception {
        final String modeKey = PropertyKey.CAIRO_SQL_BATCH_READ_MODE.getPropertyPath();
        final String directKey = PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED.getPropertyPath();

        createDummyConfiguration();
        Assert.assertEquals(Overrides.getBootstrapBatchReadModeName(), readProperty(modeKey));
        Assert.assertEquals(Overrides.isBootstrapDirectIoEnabled() ? "true" : null, readProperty(directKey));

        createDummyConfiguration(modeKey + "=io");
        Assert.assertEquals("io", readProperty(modeKey));
    }

    private static String readProperty(String propertyPath) throws Exception {
        final Path confFile = Paths.get(root, "conf").resolve("server.conf");
        final List<String> lines = Files.readAllLines(confFile);
        String value = null;
        for (int i = 0, n = lines.size(); i < n; i++) {
            final String line = lines.get(i);
            if (line.startsWith(propertyPath + "=")) {
                // Last occurrence wins, matching the parser: `extra` is written after the defaults.
                value = line.substring(propertyPath.length() + 1).trim();
            }
        }
        return value;
    }
}
