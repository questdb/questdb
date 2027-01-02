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

import io.questdb.ConfigPropertyKey;
import io.questdb.ConfigPropertyValue;
import io.questdb.ConfigPropertyValueImpl;
import io.questdb.PropertyKey;
import io.questdb.std.ObjObjHashMap;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class ShowParametersTest extends AbstractCairoTest {

    @Test
    public void testExternalValueSourceAndValueLevelSensitivity() throws Exception {
        final ObjObjHashMap<ConfigPropertyKey, ConfigPropertyValue> allPairs = configuration.getAllPairs();
        Assert.assertNotNull(allPairs);
        final ConfigPropertyKey defaultExternalKey = PropertyKey.CAIRO_COMMIT_LAG;
        final ConfigPropertyKey customExternalSecretKey = PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS;
        final ConfigPropertyValue origDefault = allPairs.get(defaultExternalKey);
        final ConfigPropertyValue origCustom = allPairs.get(customExternalSecretKey);
        try {
            allPairs.put(
                    defaultExternalKey,
                    new ConfigPropertyValueImpl("123456", ConfigPropertyValue.VALUE_SOURCE_EXTERNAL, false)
            );
            allPairs.put(
                    customExternalSecretKey,
                    new ConfigPropertyValue() {
                        @Override
                        public String getValue() {
                            return "secret-override";
                        }

                        @Override
                        public int getValueSource() {
                            return VALUE_SOURCE_EXTERNAL;
                        }

                        @Override
                        public CharSequence getValueSourceName() {
                            return "external:scoped";
                        }

                        @Override
                        public boolean isDynamic() {
                            return true;
                        }

                        @Override
                        public boolean isSensitive() {
                            return true;
                        }
                    }
            );

            assertQuery("(show parameters) where property_path in ('cairo.commit.lag', 'cairo.max.uncommitted.rows') order by property_path")
                    .ddl(null)
                    .returns("""
                            property_path\tenv_var_name\tvalue\tvalue_source\tsensitive\treloadable
                            cairo.commit.lag\tQDB_CAIRO_COMMIT_LAG\t123456\texternal\tfalse\tfalse
                            cairo.max.uncommitted.rows\tQDB_CAIRO_MAX_UNCOMMITTED_ROWS\t****\texternal:scoped\ttrue\ttrue
                            """);
        } finally {
            if (origDefault != null) {
                allPairs.put(defaultExternalKey, origDefault);
            } else {
                allPairs.remove(defaultExternalKey);
            }
            if (origCustom != null) {
                allPairs.put(customExternalSecretKey, origCustom);
            } else {
                allPairs.remove(customExternalSecretKey);
            }
        }
    }

    @Test
    public void testSmoke() throws Exception {
        assertQuery("(show parameters) where property_path = 'cairo.commit.lag'")
                .ddl(null)
                .noRandomAccess()
                .returns("""
                        property_path\tenv_var_name\tvalue\tvalue_source\tsensitive\treloadable
                        cairo.commit.lag\tQDB_CAIRO_COMMIT_LAG\t300000000\tconf\tfalse\tfalse
                        """);
    }
}
