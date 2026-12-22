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

package io.questdb.test.cutlass.pgwire;

import org.junit.Assert;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;

/**
 * A prepared statement filters one column of a SYMBOL = VARCHAR join key by a parameter. The
 * optimiser copies the filter onto the other column only when the parameter is text: an INT
 * converts the VARCHAR, which fails on text that is not a number.
 */
public class PGJoinTransitiveFilterTest extends BasePGTest {

    @Test
    public void testParameterFilterOnSymbolVarcharJoinKey() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE l (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("CREATE TABLE r (vk VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO l VALUES ('42', '2024-01-01'), ('s1', '2024-01-01')")) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement("INSERT INTO r VALUES ('42', '2024-01-01'), ('s2', '2024-01-01'), ('s1', '2024-01-01')")) {
                Assert.assertFalse(ps.execute());
            }
            drainWalQueue();

            final String sql = "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = ?";
            final String fortyTwo = """
                    sym[VARCHAR],vk[VARCHAR]
                    42,42
                    """;
            try (PreparedStatement ps = connection.prepareStatement(sql)) {
                // Each statement runs twice, so that the extended protocol reuses the compiled plan.
                for (int i = 0; i < 2; i++) {
                    ps.setInt(1, 42);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertResultSet(fortyTwo, sink, rs);
                    }
                }
            }
            try (PreparedStatement ps = connection.prepareStatement(sql)) {
                for (int i = 0; i < 2; i++) {
                    ps.setString(1, "42");
                    try (ResultSet rs = ps.executeQuery()) {
                        assertResultSet(fortyTwo, sink, rs);
                    }
                    ps.setString(1, "s1");
                    try (ResultSet rs = ps.executeQuery()) {
                        assertResultSet("""
                                sym[VARCHAR],vk[VARCHAR]
                                s1,s1
                                """, sink, rs);
                    }
                }
            }
        });
    }
}
