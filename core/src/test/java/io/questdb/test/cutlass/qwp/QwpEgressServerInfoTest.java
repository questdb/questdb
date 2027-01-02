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

package io.questdb.test.cutlass.qwp;

import io.questdb.PropertyKey;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpRoleMismatchException;
import io.questdb.client.cutlass.qwp.client.QwpServerInfo;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * End-to-end coverage of the {@code SERVER_INFO} frame: boot an embedded
 * OSS server, open a {@link QwpQueryClient}, and verify the first frame
 * received carries the expected standalone role and cluster identity. Covers
 * the routing / failover contracts that don't need a multi-node deployment
 * (role matching, role-mismatch exception).
 */
public class QwpEgressServerInfoTest extends AbstractQwpBootstrapTest {

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testNegotiatesVersion() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                    client.connect();
                    Assert.assertEquals(
                            "server should advertise the protocol version",
                            QwpConstants.VERSION,
                            client.getNegotiatedQwpVersion()
                    );
                    Assert.assertNotNull("SERVER_INFO must surface", client.getServerInfo());
                }
            }
        });
    }

    @Test
    public void testOssServerAdvertisesQueryDetailsCapability() throws Exception {
        // The pinned client takes SERVER_INFO with the bit set without a hitch,
        // as it ignores the capability bits it does not know.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                    client.connect();
                    QwpServerInfo info = client.getServerInfo();
                    Assert.assertNotNull(info);
                    Assert.assertEquals(
                            "OSS server must advertise CAP_QUERY_DETAILS",
                            io.questdb.cutlass.qwp.codec.QwpEgressMsgKind.CAP_QUERY_DETAILS,
                            info.getCapabilities() & io.questdb.cutlass.qwp.codec.QwpEgressMsgKind.CAP_QUERY_DETAILS
                    );
                    final long[] total = {-1};
                    client.execute("SELECT x FROM long_sequence(3)", new io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler() {
                        @Override
                        public void onBatch(io.questdb.client.cutlass.qwp.client.QwpColumnBatch batch) {
                        }

                        @Override
                        public void onEnd(long totalRows) {
                            total[0] = totalRows;
                        }

                        @Override
                        public void onError(byte status, String message) {
                            Assert.fail(message);
                        }
                    });
                    Assert.assertEquals(3, total[0]);
                }
            }
        });
    }

    @Test
    public void testOssServerAdvertisesQueryFlagsCapability() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                    client.connect();
                    QwpServerInfo info = client.getServerInfo();
                    Assert.assertNotNull(info);
                    // The OSS egress processor parses the query_flags trailer, so
                    // it must advertise CAP_QUERY_FLAGS; clients only append the
                    // trailer when this bit is set.
                    Assert.assertNotEquals(
                            "OSS server must advertise CAP_QUERY_FLAGS",
                            0,
                            info.getCapabilities() & io.questdb.cutlass.qwp.codec.QwpEgressMsgKind.CAP_QUERY_FLAGS
                    );
                    // A client that asks for no compression sees only bits the pinned client defines.
                    Assert.assertEquals(
                            QwpEgressMsgKind.CAP_QUERY_DETAILS | QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_TIMEOUT,
                            info.getCapabilities()
                    );
                }
            }
        });
    }

    @Test
    public void testOssServerReportsStandalone() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented()) {
                try (QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)) {
                    client.connect();
                    QwpServerInfo info = client.getServerInfo();
                    Assert.assertNotNull(info);
                    Assert.assertEquals(
                            "OSS default must report STANDALONE role",
                            QwpEgressMsgKind.ROLE_STANDALONE,
                            info.getRole()
                    );
                    Assert.assertEquals("questdb", info.getClusterId());
                    // node_id and epoch are reserved defaults on OSS; spot-check shape rather than value
                    Assert.assertNotNull(info.getNodeId());
                    Assert.assertTrue("wall-clock hint should be positive", info.getServerWallNs() > 0);
                }
            }
        });
    }

    @Test
    public void testQueriesRunOnTheConfiguredEngine() throws Exception {
        // QWP names no engine: every query on a connection runs on cairo.sql.query.engine.
        TestUtils.assertMemoryLeak(() -> {
            final String sql = "explain select x from long_sequence(3) where x > 1";
            for (String engine : new String[]{"legacy", "batch"}) {
                try (
                        TestServerMain ignored = startFragmented(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getEnvVarName(), engine);
                        QwpQueryClient client = QwpQueryClient.newPlainText("127.0.0.1", HTTP_PORT)
                ) {
                    client.connect();
                    for (int pass = 0; pass < 2; pass++) {
                        final String plan = collect(client, sql);
                        if (engine.equals("batch")) {
                            Assert.assertTrue(plan, plan.contains("| Operation"));
                        } else {
                            Assert.assertFalse(plan, plan.contains("| Operation"));
                            Assert.assertTrue(plan, plan.contains("Filter filter: 1<x"));
                        }
                    }
                    Assert.assertEquals("2\n3\n", collect(client, "select x from long_sequence(3) where x > 1"));
                }
            }
        });
    }

    @Test
    public void testTargetAnyAcceptsStandalone() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented()) {
                String conf = "ws::addr=127.0.0.1:" + HTTP_PORT + ";target=any;";
                try (QwpQueryClient client = QwpQueryClient.fromConfig(conf)) {
                    client.connect();
                    Assert.assertTrue(client.isConnected());
                }
            }
        });
    }

    @Test
    public void testTargetPrimaryAcceptsStandalone() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented()) {
                // OSS standalone passes the primary filter so single-node deployments
                // don't get excluded by client configs that default to target=primary.
                String conf = "ws::addr=127.0.0.1:" + HTTP_PORT + ";target=primary;";
                try (QwpQueryClient client = QwpQueryClient.fromConfig(conf)) {
                    client.connect();
                    Assert.assertTrue(client.isConnected());
                    Assert.assertEquals(QwpEgressMsgKind.ROLE_STANDALONE, client.getServerInfo().getRole());
                }
            }
        });
    }

    @Test
    public void testTargetReplicaRejectsStandalone() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented()) {
                String conf = "ws::addr=127.0.0.1:" + HTTP_PORT + ";target=replica;";
                try (QwpQueryClient client = QwpQueryClient.fromConfig(conf)) {
                    try {
                        client.connect();
                        Assert.fail("expected QwpRoleMismatchException for target=replica on standalone server");
                    } catch (QwpRoleMismatchException expected) {
                        Assert.assertEquals("replica", expected.getTargetRole());
                        Assert.assertNotNull("last observed info should be attached", expected.getLastObserved());
                        Assert.assertEquals(
                                QwpEgressMsgKind.ROLE_STANDALONE,
                                expected.getLastObserved().getRole()
                        );
                    }
                    Assert.assertFalse(client.isConnected());
                }
            }
        });
    }

    private static String collect(QwpQueryClient client, String sql) {
        final StringBuilder rows = new StringBuilder();
        final StringBuilder error = new StringBuilder();
        client.execute(sql, new QwpColumnBatchHandler() {
            @Override
            public void onBatch(QwpColumnBatch batch) {
                for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                    if (batch.getColumnCount() == 1 && batch.getColumnWireType(0) == QwpConstants.TYPE_LONG) {
                        rows.append(batch.getLongValue(0, row)).append('\n');
                    } else {
                        rows.append(batch.getString(0, row)).append('\n');
                    }
                }
            }

            @Override
            public void onEnd(long totalRows) {
            }

            @Override
            public void onError(byte status, String message) {
                error.append(message);
            }
        });
        Assert.assertEquals("", error.toString());
        return rows.toString();
    }
}
