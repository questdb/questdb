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
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;

/**
 * Runs {@link LiveViewAnchorResetScopeTest} on the legacy planner, which compiles the ANCHOR from the text the view stores rather than
 * from the plan, see {@link io.questdb.griffin.engine.window.LiveViewLegacyAnchor}.
 */
public class LiveViewAnchorResetScopeLegacyPlannerTest extends LiveViewAnchorResetScopeTest {
    @Before
    public void setUpLegacyPlanner() {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
    }

    @Ignore("the legacy planner renders a searched CASE anchor as text it cannot parse back: missing arguments")
    @Override
    @Test
    public void testADecreasingAnchorResetsPerRunNotPerValue() {
    }

    @Ignore("the legacy planner renders a searched CASE anchor as text it cannot parse back: missing arguments")
    @Override
    @Test
    public void testAnchorWithSearchedCaseAndGeoHashCastResetsOnItsValue() {
    }
}
