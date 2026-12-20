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

import io.questdb.PropertyKey;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.griffin.SqlException;
import io.questdb.std.Chars;
import io.questdb.std.ObjList;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;

/**
 * Runs {@link LiveViewAnchorResetScopeTest} on the legacy planner, which compiles the ANCHOR from the text the view stores rather than
 * from the plan, see {@link io.questdb.griffin.engine.window.LiveViewLegacyAnchor}.
 */
public class LiveViewAnchorResetScopeLegacyPlannerTest extends LiveViewAnchorResetScopeTest {
    @Before
    public void setUpLegacyPlanner() {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
    }

    // The legacy parser renders a searched CASE anchor as text that it cannot parse back, so CREATE fails at the
    // CASE token and creates nothing. The new planner binds the anchor itself rather than its text.
    @Override
    @Test
    public void testADecreasingAnchorResetsPerRunNotPerValue() throws Exception {
        assertMemoryLeak(() -> {
            execute(DECREASING_ANCHOR_BASE_DDL);
            assertSearchedCaseAnchorRejected("lv", DECREASING_ANCHOR_VIEW_SQL, 1);
        });
    }

    @Override
    @Test
    public void testAnchorWithSearchedCaseAndGeoHashCastResetsOnItsValue() throws Exception {
        assertMemoryLeak(() -> {
            execute(SEARCHED_CASE_ANCHOR_BASE_DDL);
            assertSearchedCaseAnchorRejected("lv", SEARCHED_CASE_ANCHOR_VIEW_SQL, 1);
            assertSearchedCaseAnchorRejected("lv_g", GEOHASH_CASE_ANCHOR_VIEW_SQL, 2);
        });
    }

    // CREATE fails, leaves no view behind, and the base takes its rowCount-th row
    private void assertSearchedCaseAnchorRejected(String viewName, String sql, int rowCount) throws Exception {
        try {
            execute(sql);
            Assert.fail("CREATE must fail: " + sql);
        } catch (SqlException e) {
            Assert.assertEquals("missing arguments", Chars.toString(e.getFlyweightMessage()));
            Assert.assertEquals(sql.indexOf("CASE"), e.getPosition());
        }
        Assert.assertNull(engine.getTableTokenIfExists(viewName));
        Assert.assertNull(engine.getLiveViewRegistry().getViewInstance(viewName));
        final File[] viewDirs = new File(engine.getConfiguration().getDbRoot()).listFiles(
                f -> f.getName().equals(viewName) || f.getName().startsWith(viewName + '~')
        );
        Assert.assertNotNull(viewDirs);
        Assert.assertEquals(0, viewDirs.length);
        final ObjList<LiveViewInstance> views = new ObjList<>();
        engine.getLiveViewRegistry().getViewsForBaseTable("base", views);
        Assert.assertEquals(0, views.size());
        execute("INSERT INTO base (ts, sym) VALUES ('2026-01-01T00:00:00.000000Z', 'a')");
        drainWalQueue();
        assertQuery("SELECT count() FROM base")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + rowCount + "\n");
    }
}
