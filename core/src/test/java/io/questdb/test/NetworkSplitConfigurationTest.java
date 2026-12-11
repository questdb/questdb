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

package io.questdb.test;

import io.questdb.BuildInformationHolder;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfigurationException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogLevel;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.std.CpuTopology;
import io.questdb.std.Os;
import io.questdb.test.tools.CpuTopologyFixture;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Properties;
import java.util.regex.Pattern;

public class NetworkSplitConfigurationTest {
    @ClassRule
    public static final TemporaryFolder temp = new TemporaryFolder();
    private static final String CONFINED = "worker groups confined to the NIC's CPU socket: ";
    private static final String GROUPS_KEY = PropertyKey.SHARED_NETWORK_WORKER_GROUPS.getPropertyPath();
    private static final String HTTP_GROUPS_KEY = PropertyKey.HTTP_WORKER_GROUPS.getPropertyPath();
    private static final String ILP_GROUPS_KEY = PropertyKey.LINE_TCP_IO_WORKER_GROUPS.getPropertyPath();
    private static final Log LOG = LogFactory.getLog(NetworkSplitConfigurationTest.class);
    private static final String NIC_LOCAL_KEY = PropertyKey.NETWORK_WORKER_GROUPS_NIC_LOCAL.getPropertyPath();
    private static final String NIC_ON_SOCKET_1 = " [nics=eth0 on node 1 of socket 1, interrupts on CPUs 96-97]";
    private static final String NIC_ON_UNALLOWED_SOCKET = "socket 2 has none of the allowed CPUs [nics=eth0 on node 2 of socket 2, interrupts on CPUs 16]";
    private static final String NOT_CONFINED = "worker groups not confined to the NIC's CPU socket: ";
    private static final String PG_GROUPS_KEY = PropertyKey.PG_WORKER_GROUPS.getPropertyPath();
    private static final String TWO_SOCKETS_LAYOUT = " [layout=socket 0: CPUs 0-95 on node 0, socket 1: CPUs 96-191 on node 1]";
    private static String root;

    @AfterClass
    public static void afterClass() {
        TestUtils.removeTestPath(root);
    }

    @BeforeClass
    public static void setUp() throws IOException {
        final File root = new File(temp.getRoot(), "root");
        TestUtils.copyMimeTypes(root.getAbsolutePath());
        NetworkSplitConfigurationTest.root = root.getAbsolutePath();
    }

    @Test
    public void testAffinityKeepsGroupsUnpinned() throws Exception {
        final Properties properties = properties(16, 2);
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_AFFINITY.getPropertyPath(), "0,1,2,3,4,5,6,7,96,97,98,99,100,101,102,103");
        final WorkerPoolConfiguration network = create(
                twoSockets(96),
                properties,
                "network workers split into 2 groups without CPU pinning: "
                        + PropertyKey.SHARED_NETWORK_WORKER_AFFINITY.getPropertyPath() + " sets the workers' CPUs"
        );
        Assert.assertEquals(2, network.getGroupCount());
        Assert.assertNull(network.getGroupCpus());
        Assert.assertArrayEquals(new int[]{0, 1, 2, 3, 4, 5, 6, 7, 96, 97, 98, 99, 100, 101, 102, 103}, network.getWorkerAffinity());
    }

    @Test
    public void testConfinementCountsEverySplitPool() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final Properties properties = new Properties();
            properties.setProperty(NIC_LOCAL_KEY, "true");
            properties.setProperty(HTTP_GROUPS_KEY, "2");
            properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "64");
            properties.setProperty(PG_GROUPS_KEY, "2");
            properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "32");
            PropServerConfiguration configuration = createConfiguration(
                    nicOnSocket(1),
                    properties,
                    CONFINED + "the split pools' 96 workers fit its 96 allowed CPUs" + NIC_ON_SOCKET_1,
                    "http workers split on the NIC's CPU socket: group 0 workers 0-31 on CPUs 96-191 (socket 1),"
                            + " group 1 workers 32-63 on CPUs 96-191 (socket 1)",
                    "pgwire workers split on the NIC's CPU socket: group 0 workers 0-15 on CPUs 96-191 (socket 1),"
                            + " group 1 workers 16-31 on CPUs 96-191 (socket 1)"
            );
            assertGroups(configuration.getHttpServerConfiguration(), range(96, 191), range(96, 191));
            assertGroups(configuration.getPGWireConfiguration(), range(96, 191), range(96, 191));
            assertNotSplit(configuration.getSharedWorkerPoolNetworkConfiguration());

            // each pool fits on its own, but not both together
            properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "33");
            configuration = createConfiguration(
                    nicOnSocket(1),
                    properties,
                    NOT_CONFINED + "the split pools' 97 workers exceed its 96 allowed CPUs" + NIC_ON_SOCKET_1,
                    "http workers split by CPU socket: group 0 workers 0-31 on CPUs 0-95 (socket 0),"
                            + " group 1 workers 32-63 on CPUs 96-191 (socket 1)"
            );
            assertGroups(configuration.getHttpServerConfiguration(), range(0, 95), range(96, 191));
            assertGroups(configuration.getPGWireConfiguration(), range(0, 95), range(96, 191));

            // the CPUs of a pool whose affinity is set don't count
            properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "16");
            properties.setProperty(PropertyKey.HTTP_WORKER_AFFINITY.getPropertyPath(), "0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15");
            properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "90");
            configuration = createConfiguration(
                    nicOnSocket(1),
                    properties,
                    CONFINED + "the split pools' 90 workers fit its 96 allowed CPUs" + NIC_ON_SOCKET_1
            );
            final WorkerPoolConfiguration http = configuration.getHttpServerConfiguration();
            Assert.assertEquals(2, http.getGroupCount());
            Assert.assertNull(http.getGroupCpus());
            assertGroups(configuration.getPGWireConfiguration(), range(96, 191), range(96, 191));
        });
    }

    @Test
    public void testConfinementFollowsBindAddresses() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // eth0 on socket 1 is the only interface; loopback addresses carry no network card's traffic
            final Path fixture = nicOnSocket(1);
            final String confined = CONFINED + "the split pools' 64 workers fit its 96 allowed CPUs" + NIC_ON_SOCKET_1;
            final String loopbackOnly = NOT_CONFINED + "the bind addresses are all loopback addresses";
            final String[] bindKeys = {
                    PropertyKey.HTTP_NET_BIND_TO.getPropertyPath(),
                    PropertyKey.PG_NET_BIND_TO.getPropertyPath(),
                    PropertyKey.LINE_TCP_NET_BIND_TO.getPropertyPath()
            };
            final Properties properties = nicLocalProperties(64, 2);
            for (String key : bindKeys) {
                properties.setProperty(key, "127.0.0.1:9000");
            }
            assertGroups(create(fixture, properties, loopbackOnly), range(0, 95), range(96, 191));

            // each server of the pool that listens on every interface brings in eth0
            for (String key : bindKeys) {
                properties.setProperty(key, "0.0.0.0:9000");
                assertGroups(create(fixture, properties, confined), range(96, 191), range(96, 191));
                properties.setProperty(key, "127.0.0.1:9000");
            }

            // unless the server runs on a pool of its own, or doesn't run
            properties.setProperty(PropertyKey.PG_NET_BIND_TO.getPropertyPath(), "0.0.0.0:9000");
            properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "4");
            assertGroups(create(fixture, properties, loopbackOnly), range(0, 95), range(96, 191));
            properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "0");
            properties.setProperty(PropertyKey.PG_ENABLED.getPropertyPath(), "false");
            assertGroups(create(fixture, properties, loopbackOnly), range(0, 95), range(96, 191));
        });
    }

    @Test
    public void testConfinementLimitedToAllowedCpus() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // the process may use 64 CPUs of each socket
            final Path fixture = nicOnSocket(1);
            CpuTopologyFixture.allowed(fixture, "0-63,96-159");
            final String nics = NIC_ON_SOCKET_1;
            assertGroups(
                    create(fixture, nicLocalProperties(64, 2), CONFINED + "the split pools' 64 workers fit its 64 allowed CPUs" + nics),
                    range(96, 159),
                    range(96, 159)
            );
            assertGroups(
                    create(
                            fixture,
                            nicLocalProperties(65, 2),
                            NOT_CONFINED + "the split pools' 65 workers exceed its 64 allowed CPUs" + nics,
                            "network workers split by CPU socket: group 0 workers 0-32 on CPUs 0-63 (socket 0),"
                                    + " group 1 workers 33-64 on CPUs 96-159 (socket 1)"
                    ),
                    range(0, 63),
                    range(96, 159)
            );
        });
    }

    @Test
    public void testConfinesGroupsToNicSocket() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            assertGroups(
                    create(
                            nicOnSocket(1),
                            nicLocalProperties(64, 2),
                            CONFINED + "the split pools' 64 workers fit its 96 allowed CPUs" + NIC_ON_SOCKET_1,
                            "network workers split on the NIC's CPU socket: group 0 workers 0-31 on CPUs 96-191 (socket 1),"
                                    + " group 1 workers 32-63 on CPUs 96-191 (socket 1)"
                    ),
                    range(96, 191),
                    range(96, 191)
            );
            assertGroups(
                    create(
                            nicOnSocket(0),
                            nicLocalProperties(96, 2),
                            CONFINED + "the split pools' 96 workers fit its 96 allowed CPUs [nics=eth0 on node 0 of socket 0, interrupts on CPUs 0-1]",
                            "network workers split on the NIC's CPU socket: group 0 workers 0-47 on CPUs 0-95 (socket 0),"
                                    + " group 1 workers 48-95 on CPUs 0-95 (socket 0)"
                    ),
                    range(0, 95),
                    range(0, 95)
            );
            // one worker more than the socket's CPUs
            assertGroups(
                    create(
                            nicOnSocket(1),
                            nicLocalProperties(97, 2),
                            NOT_CONFINED + "the split pools' 97 workers exceed its 96 allowed CPUs" + NIC_ON_SOCKET_1,
                            "network workers split by CPU socket: group 0 workers 0-48 on CPUs 0-95 (socket 0),"
                                    + " group 1 workers 49-96 on CPUs 96-191 (socket 1)"
                    ),
                    range(0, 95),
                    range(96, 191)
            );
        });
    }

    @Test
    public void testConfinesUnevenGroupsToNicSocket() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // groups that don't divide evenly over the sockets all fit on one
            assertGroups(
                    create(
                            nicOnSocket(1),
                            nicLocalProperties(24, 3),
                            CONFINED + "the split pools' 24 workers fit its 96 allowed CPUs" + NIC_ON_SOCKET_1,
                            "network workers split on the NIC's CPU socket: group 0 workers 0-7 on CPUs 96-191 (socket 1),"
                                    + " group 1 workers 8-15 on CPUs 96-191 (socket 1), group 2 workers 16-23 on CPUs 96-191 (socket 1)"
                    ),
                    range(96, 191),
                    range(96, 191),
                    range(96, 191)
            );
        });
    }

    @Test
    public void testCopiedHttpConfigurationKeepsGroups() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(HTTP_GROUPS_KEY, "2");
        properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "128");
        final PropServerConfiguration configuration = CpuTopologyFixture.configuration(root, properties, twoSockets(96), LOG);
        // enterprise rebuilds the HTTP configuration from the split one after the constructor ran
        assertGroups(configuration.new PropHttpServerConfiguration(configuration.getHttpServerConfiguration()), range(0, 95), range(96, 191));
        assertNotSplit(configuration.new PropHttpServerConfiguration(configuration.getPGWireConfiguration()));
    }

    @Test
    public void testDedicatedGroupsWithoutPool() throws Exception {
        // each server falls back to the shared network pool, which only the shared group count splits
        final Properties properties = new Properties();
        properties.setProperty(HTTP_GROUPS_KEY, "2");
        properties.setProperty(PG_GROUPS_KEY, "2");
        properties.setProperty(ILP_GROUPS_KEY, "2");
        assertNoneSplit(createConfiguration(
                twoSockets(96),
                properties,
                "http workers not split: http.worker.count=0 runs the HTTP server on the shared network pool, which "
                        + GROUPS_KEY + " splits",
                "pgwire workers not split: pg.worker.count=0 runs the PostgreSQL wire server on the shared network pool, which "
                        + GROUPS_KEY + " splits",
                "ilpio workers not split: line.tcp.io.worker.count=0 runs ILP/TCP on the shared network pool, which "
                        + GROUPS_KEY + " splits"
        ));
    }

    @Test
    public void testDedicatedPoolsSplit() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(HTTP_GROUPS_KEY, "2");
        properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "128");
        properties.setProperty(PG_GROUPS_KEY, "4");
        properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "32");
        properties.setProperty(ILP_GROUPS_KEY, "3");
        properties.setProperty(PropertyKey.LINE_TCP_IO_WORKER_COUNT.getPropertyPath(), "24");
        final PropServerConfiguration configuration = createConfiguration(
                twoSockets(96),
                properties,
                "http workers split by CPU socket: group 0 workers 0-63 on CPUs 0-95 (socket 0),"
                        + " group 1 workers 64-127 on CPUs 96-191 (socket 1)",
                "pgwire workers split by CPU socket: group 0 workers 0-7 on CPUs 0-95 (socket 0),"
                        + " group 1 workers 8-15 on CPUs 0-95 (socket 0), group 2 workers 16-23 on CPUs 96-191 (socket 1),"
                        + " group 3 workers 24-31 on CPUs 96-191 (socket 1)",
                "ilpio workers split into 3 groups without CPU pinning: 3 groups don't divide evenly over 2 sockets"
                        + TWO_SOCKETS_LAYOUT
        );
        assertGroups(configuration.getHttpServerConfiguration(), range(0, 95), range(96, 191));
        assertGroups(configuration.getPGWireConfiguration(), range(0, 95), range(0, 95), range(96, 191), range(96, 191));
        final WorkerPoolConfiguration ilp = configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration();
        Assert.assertEquals(3, ilp.getGroupCount());
        Assert.assertNull(ilp.getGroupCpus());
        assertNotSplit(configuration.getSharedWorkerPoolNetworkConfiguration());
    }

    @Test
    public void testDedicatedPoolsSplitOnlyWithTheirOwnKey() throws Exception {
        final String[] keys = {GROUPS_KEY, HTTP_GROUPS_KEY, PG_GROUPS_KEY, ILP_GROUPS_KEY};
        for (int k = 0; k < keys.length; k++) {
            final Properties properties = new Properties();
            properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_COUNT.getPropertyPath(), "16");
            // the shared network pool hosts HTTP, and the other servers have pools of their own
            properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "16");
            properties.setProperty(PropertyKey.LINE_TCP_IO_WORKER_COUNT.getPropertyPath(), "16");
            if (k == 1) {
                properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "16");
            }
            properties.setProperty(keys[k], "2");
            final PropServerConfiguration configuration = CpuTopologyFixture.configuration(root, properties, twoSockets(96), LOG);
            final WorkerPoolConfiguration[] pools = {
                    configuration.getSharedWorkerPoolNetworkConfiguration(),
                    configuration.getHttpServerConfiguration(),
                    configuration.getPGWireConfiguration(),
                    configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration()
            };
            for (int p = 0; p < pools.length; p++) {
                if (p == k) {
                    assertGroups(pools[p], range(0, 95), range(96, 191));
                } else {
                    assertNotSplit(pools[p]);
                }
            }
        }
    }

    @Test
    public void testDefaultIsNotSplit() throws Exception {
        final WorkerPoolConfiguration byDefault = new PropServerConfiguration(root, new Properties(), null, LOG, new BuildInformationHolder())
                .getSharedWorkerPoolNetworkConfiguration();
        Assert.assertEquals(1, byDefault.getGroupCount());
        Assert.assertNull(byDefault.getGroupCpus());
        final WorkerPoolConfiguration oneGroup = CpuTopologyFixture.configuration(root, properties(190, 1), twoSockets(96), LOG)
                .getSharedWorkerPoolNetworkConfiguration();
        Assert.assertEquals(1, oneGroup.getGroupCount());
        Assert.assertNull(oneGroup.getGroupCpus());
    }

    @Test
    public void testDisabledServersNotSplit() throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(HTTP_GROUPS_KEY, "2");
        properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "16");
        properties.setProperty(PropertyKey.HTTP_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PG_GROUPS_KEY, "2");
        properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "16");
        properties.setProperty(PropertyKey.PG_ENABLED.getPropertyPath(), "false");
        properties.setProperty(ILP_GROUPS_KEY, "2");
        properties.setProperty(PropertyKey.LINE_TCP_IO_WORKER_COUNT.getPropertyPath(), "16");
        properties.setProperty(PropertyKey.LINE_TCP_ENABLED.getPropertyPath(), "false");
        assertNoneSplit(createConfiguration(
                twoSockets(96),
                properties,
                "http workers not split: http.enabled=false",
                "pgwire workers not split: pg.enabled=false",
                "ilpio workers not split: line.tcp.enabled=false"
        ));

        // ILP/TCP doesn't run on a read-only instance
        properties.setProperty(PropertyKey.LINE_TCP_ENABLED.getPropertyPath(), "true");
        properties.setProperty(PropertyKey.READ_ONLY_INSTANCE.getPropertyPath(), "true");
        assertNoneSplit(createConfiguration(
                twoSockets(96),
                properties,
                "ilpio workers not split: ILP/TCP doesn't run on a read-only instance"
        ));
    }

    @Test
    public void testNicLocalFallbacksAreAdvisories() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // the setting is on, so each fallback to the spread over the sockets leaves it without
            // effect
            final Path fixture = nicOnSocket(1);
            assertLoggedAt(
                    LogLevel.INFO_HEADER,
                    fixture,
                    nicLocalProperties(96, 2),
                    CONFINED + "the split pools' 96 workers fit its 96 allowed CPUs" + NIC_ON_SOCKET_1
            );
            assertLoggedAt(
                    LogLevel.ADVISORY_HEADER,
                    fixture,
                    nicLocalProperties(97, 2),
                    NOT_CONFINED + "the split pools' 97 workers exceed its 96 allowed CPUs" + NIC_ON_SOCKET_1
            );
            assertLoggedAt(LogLevel.ADVISORY_HEADER, nicOnUnallowedSocket(), nicLocalProperties(16, 2), NOT_CONFINED + NIC_ON_UNALLOWED_SOCKET);
            CpuTopologyFixture.irq(fixture, "eth0", 102, "0");
            assertLoggedAt(
                    LogLevel.ADVISORY_HEADER,
                    fixture,
                    nicLocalProperties(64, 2),
                    NOT_CONFINED + "interrupt 102 of interface eth0 runs on CPU 0 of socket 0, away from the device's socket 1"
            );
        });
    }

    @Test
    public void testNicLocalIsOptIn() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // without the setting, the groups spread over the sockets even with a proven NIC socket
            final String bySocket = "network workers split by CPU socket: group 0 workers 0-31 on CPUs 0-95 (socket 0),"
                    + " group 1 workers 32-63 on CPUs 96-191 (socket 1)";
            final Properties properties = properties(64, 2);
            for (String value : new String[]{null, "false"}) {
                if (value != null) {
                    properties.setProperty(NIC_LOCAL_KEY, value);
                }
                final LogCapture capture = new LogCapture();
                capture.start();
                try {
                    final PropServerConfiguration configuration = CpuTopologyFixture.configuration(root, properties, nicOnSocket(1), LOG);
                    // pinNetworkPools() logs the outcome of the NIC check before it pins the groups
                    capture.waitFor(bySocket, 10_000);
                    capture.assertNotLogged("NIC's CPU socket");
                    assertGroups(configuration.getSharedWorkerPoolNetworkConfiguration(), range(0, 95), range(96, 191));
                } finally {
                    capture.stop();
                }
            }

            // the setting has nothing to place without a split pool
            final String noEffect = NIC_LOCAL_KEY + " has no effect: no network pool splits into groups without a worker affinity";
            properties.setProperty(NIC_LOCAL_KEY, "true");
            properties.setProperty(GROUPS_KEY, "1");
            assertNoneSplit(createConfiguration(nicOnSocket(1), properties, noEffect));
            // or when the split pool's affinity sets its workers' CPUs
            properties.setProperty(GROUPS_KEY, "2");
            properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_AFFINITY.getPropertyPath(), "96,".repeat(63) + "96");
            final WorkerPoolConfiguration network = create(nicOnSocket(1), properties, noEffect);
            Assert.assertEquals(2, network.getGroupCount());
            Assert.assertNull(network.getGroupCpus());

            // or on a CPU layout that QuestDB doesn't pin groups on
            final Path oneSocket = singleSocket();
            CpuTopologyFixture.node(oneSocket, 0, "0-31");
            CpuTopologyFixture.nic(oneSocket, "eth0", 0);
            CpuTopologyFixture.irq(oneSocket, "eth0", 100, "0");
            final String oneSocketRefusal = "the allowed CPUs 0-31 are all on socket 0";
            final WorkerPoolConfiguration unpinned = create(
                    oneSocket,
                    nicLocalProperties(16, 2),
                    NIC_LOCAL_KEY + " has no effect: " + oneSocketRefusal,
                    "network workers split into 2 groups without CPU pinning: " + oneSocketRefusal
                            + " [layout=socket 0: CPUs 0-31 on node 0]"
            );
            Assert.assertEquals(2, unpinned.getGroupCount());
            Assert.assertNull(unpinned.getGroupCpus());

            // or where worker groups don't apply
            assertNoneSplit(createConfiguration(
                    null,
                    nicLocalProperties(64, 2),
                    "network workers not split: " + GROUPS_KEY + " applies on Linux only",
                    NIC_LOCAL_KEY + " has no effect: it applies on Linux only"
            ));
        });
    }

    @Test
    public void testNicSocketWithoutAllowedCpus() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            assertGroups(
                    create(
                            nicOnUnallowedSocket(),
                            nicLocalProperties(16, 2),
                            NOT_CONFINED + NIC_ON_UNALLOWED_SOCKET,
                            "network workers split by CPU socket: group 0 workers 0-7 on CPUs 0-7 (socket 0),"
                                    + " group 1 workers 8-15 on CPUs 8-15 (socket 1)"
                    ),
                    range(0, 7),
                    range(8, 15)
            );
        });
    }

    @Test
    public void testNotSplitForSmallPool() throws Exception {
        assertNotSplit(twoSockets(96), 15, 2, "network workers not split: 15 network workers cannot fill 2 groups of 8");
        assertNotSplit(singleSocket(), 15, 2, "network workers not split: 15 network workers cannot fill 2 groups of 8");
        assertNotSplit(singleSocket(), 15, 4, "network workers not split: 15 network workers cannot fill 2 groups of 8");
    }

    @Test
    public void testNotSplitWhereUnsupported() throws Exception {
        assertNotSplit(
                null,
                190,
                2,
                "network workers not split: " + GROUPS_KEY + " applies on Linux only"
        );
    }

    @Test
    public void testRealTopology() throws Exception {
        Assume.assumeTrue("the split reads the topology on Linux only", Os.isLinux());
        final Properties properties = new Properties();
        properties.setProperty(GROUPS_KEY, "2");
        final WorkerPoolConfiguration network = new PropServerConfiguration(root, properties, null, LOG, new BuildInformationHolder())
                .getSharedWorkerPoolNetworkConfiguration();
        final int workerCount = network.getWorkerCount();
        final CpuTopology.Layout layout = new CpuTopology().read();
        LOG.info().$("real topology [workers=").$(workerCount)
                .$(", accepted=").$(layout.isAccepted())
                .$(", refusal=").$(layout.getRefusal())
                .$(", layout=").$(layout.getDescription())
                .I$();
        final int[][] socketCpus = layout.getSocketCpus();
        if (workerCount < 2 * PropServerConfiguration.MIN_NETWORK_GROUP_WORKERS) {
            Assert.assertEquals(1, network.getGroupCount());
            Assert.assertNull(network.getGroupCpus());
        } else if (socketCpus == null || 2 % socketCpus.length != 0) {
            Assert.assertEquals(2, network.getGroupCount());
            Assert.assertNull(network.getGroupCpus());
        } else {
            Assert.assertEquals(2, network.getGroupCount());
            Assert.assertNotNull(network.getGroupCpus());
            for (int g = 0; g < 2; g++) {
                Assert.assertArrayEquals(socketCpus[g], network.getGroupCpus()[g]);
            }
        }
    }

    @Test
    public void testReducesGroupsToFitWorkers() throws Exception {
        final WorkerPoolConfiguration network = create(
                singleSocket(),
                properties(32, 6),
                GROUPS_KEY + "=6 reduced to 4: 32 network workers fill 4 groups of 8",
                "network workers split into 4 groups without CPU pinning: the allowed CPUs 0-31 are all on socket 0"
                        + " [layout=socket 0: CPUs 0-31 on node 0]"
        );
        Assert.assertEquals(4, network.getGroupCount());
        Assert.assertNull(network.getGroupCpus());

        // the workers bind before the cap does
        final WorkerPoolConfiguration fewWorkers = create(
                singleSocket(),
                properties(64, 20),
                GROUPS_KEY + "=20 reduced to 8: 64 network workers fill 8 groups of 8"
        );
        Assert.assertEquals(8, fewWorkers.getGroupCount());

        // the cap binds before the workers do
        final WorkerPoolConfiguration manyWorkers = create(
                singleSocket(),
                properties(256, 20),
                GROUPS_KEY + "=20 reduced to 16, the most groups a network pool splits into",
                "network workers split into 16 groups without CPU pinning: the allowed CPUs 0-31 are all on socket 0"
                        + " [layout=socket 0: CPUs 0-31 on node 0]"
        );
        Assert.assertEquals(16, manyWorkers.getGroupCount());
        Assert.assertNull(manyWorkers.getGroupCpus());

        // the cap applies to a dedicated pool too
        final Properties properties = new Properties();
        properties.setProperty(HTTP_GROUPS_KEY, "17");
        properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "256");
        final PropServerConfiguration configuration = createConfiguration(
                singleSocket(),
                properties,
                HTTP_GROUPS_KEY + "=17 reduced to 16, the most groups a network pool splits into"
        );
        Assert.assertEquals(16, configuration.getHttpServerConfiguration().getGroupCount());
    }

    @Test
    public void testRejectsInvalidGroupCount() throws Exception {
        for (String key : new String[]{GROUPS_KEY, HTTP_GROUPS_KEY, PG_GROUPS_KEY, ILP_GROUPS_KEY}) {
            assertRejected(key, "0", "invalid configuration value [key=" + key + ", value=0, expected 1 or more]");
            assertRejected(key, "-1", "invalid configuration value [key=" + key + ", value=-1, expected 1 or more]");
            assertRejected(key, "two", "invalid configuration value [key=" + key + ", value=two]");
        }
    }

    @Test
    public void testSharedGroupsNameDedicatedKeys() throws Exception {
        // every server has a pool of its own, which the shared group count doesn't reach
        final Properties properties = properties(128, 2);
        properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "4");
        properties.setProperty(PropertyKey.PG_WORKER_COUNT.getPropertyPath(), "4");
        properties.setProperty(PropertyKey.LINE_TCP_IO_WORKER_COUNT.getPropertyPath(), "4");
        final String pgNote = "pgwire workers not split: " + GROUPS_KEY
                + " doesn't reach the PostgreSQL wire server's own pool, which " + PG_GROUPS_KEY + " splits";
        final String ilpNote = "ilpio workers not split: " + GROUPS_KEY
                + " doesn't reach the ILP/TCP server's own IO pool, which " + ILP_GROUPS_KEY + " splits";
        assertNoneSplit(createConfiguration(
                twoSockets(96),
                properties,
                "network workers not split: the shared network pool hosts no HTTP, PostgreSQL wire or ILP/TCP server",
                "http workers not split: " + GROUPS_KEY + " doesn't reach the HTTP server's own pool, which "
                        + HTTP_GROUPS_KEY + " splits",
                pgNote,
                ilpNote
        ));

        // with HTTP back on the shared pool, the shared pool splits and the notes name the rest
        properties.setProperty(PropertyKey.HTTP_WORKER_COUNT.getPropertyPath(), "0");
        final PropServerConfiguration configuration = createConfiguration(
                twoSockets(96),
                properties,
                "network workers split by CPU socket: group 0 workers 0-63 on CPUs 0-95 (socket 0),"
                        + " group 1 workers 64-127 on CPUs 96-191 (socket 1)",
                pgNote,
                ilpNote
        );
        assertGroups(configuration.getSharedWorkerPoolNetworkConfiguration(), range(0, 95), range(96, 191));
        assertNotSplit(configuration.getPGWireConfiguration());
    }

    @Test
    public void testSharedPoolHostingNoServerNotSplit() throws Exception {
        final Properties properties = properties(64, 2);
        properties.setProperty(PropertyKey.HTTP_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PropertyKey.PG_ENABLED.getPropertyPath(), "false");
        properties.setProperty(PropertyKey.LINE_TCP_ENABLED.getPropertyPath(), "false");
        assertNoneSplit(createConfiguration(
                twoSockets(96),
                properties,
                "network workers not split: the shared network pool hosts no HTTP, PostgreSQL wire or ILP/TCP server"
        ));
    }

    @Test
    public void testSplitIgnoresAffinityOfMinusOne() throws Exception {
        final Properties properties = properties(64, 2);
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_AFFINITY.getPropertyPath(), "-1,".repeat(63) + "-1");
        final WorkerPoolConfiguration network = CpuTopologyFixture.configuration(root, properties, twoSockets(96), LOG).getSharedWorkerPoolNetworkConfiguration();
        Assert.assertEquals(2, network.getGroupCount());
        Assert.assertNotNull(network.getGroupCpus());
    }

    @Test
    public void testSplitsOnTwoSockets() throws Exception {
        final PropServerConfiguration configuration = createConfiguration(
                twoSockets(96),
                properties(190, 2),
                "network workers split by CPU socket: group 0 workers 0-94 on CPUs 0-95 (socket 0),"
                        + " group 1 workers 95-189 on CPUs 96-191 (socket 1)"
        );
        final WorkerPoolConfiguration network = configuration.getSharedWorkerPoolNetworkConfiguration();
        Assert.assertEquals(2, network.getGroupCount());
        final int[][] cpus = network.getGroupCpus();
        Assert.assertNotNull(cpus);
        Assert.assertEquals(2, cpus.length);
        Assert.assertArrayEquals(range(0, 95), cpus[0]);
        Assert.assertArrayEquals(range(96, 191), cpus[1]);
        // the split belongs to the network pool only
        final WorkerPoolConfiguration query = configuration.getSharedWorkerPoolQueryConfiguration();
        Assert.assertEquals(1, query.getGroupCount());
        Assert.assertNull(query.getGroupCpus());
    }

    @Test
    public void testSplitsSmallestPoolOnTwoSockets() throws Exception {
        final WorkerPoolConfiguration network = create(
                twoSockets(96),
                properties(16, 2),
                "network workers split by CPU socket: group 0 workers 0-7 on CPUs 0-95 (socket 0),"
                        + " group 1 workers 8-15 on CPUs 96-191 (socket 1)"
        );
        Assert.assertEquals(2, network.getGroupCount());
        final int[][] cpus = network.getGroupCpus();
        Assert.assertNotNull(cpus);
        Assert.assertArrayEquals(range(0, 95), cpus[0]);
        Assert.assertArrayEquals(range(96, 191), cpus[1]);
    }

    @Test
    public void testSplitsTwoGroupsPerSocket() throws Exception {
        final WorkerPoolConfiguration network = create(
                twoSockets(96),
                properties(32, 4),
                "network workers split by CPU socket: group 0 workers 0-7 on CPUs 0-95 (socket 0),"
                        + " group 1 workers 8-15 on CPUs 0-95 (socket 0), group 2 workers 16-23 on CPUs 96-191 (socket 1),"
                        + " group 3 workers 24-31 on CPUs 96-191 (socket 1)"
        );
        Assert.assertEquals(4, network.getGroupCount());
        final int[][] cpus = network.getGroupCpus();
        Assert.assertNotNull(cpus);
        Assert.assertArrayEquals(range(0, 95), cpus[0]);
        Assert.assertArrayEquals(range(0, 95), cpus[1]);
        Assert.assertArrayEquals(range(96, 191), cpus[2]);
        Assert.assertArrayEquals(range(96, 191), cpus[3]);
    }

    @Test
    public void testSplitsUnpinnedOnRefusedLayout() throws Exception {
        // two sockets on one NUMA node don't look like real hardware, so the groups aren't pinned
        final Path fixture = fixture("0-191");
        for (int cpu = 0; cpu < 192; cpu++) {
            CpuTopologyFixture.cpu(fixture, cpu, cpu / 96, 0);
        }
        assertSplitUnpinned(
                fixture,
                190,
                2,
                "network workers split into 2 groups without CPU pinning: NUMA node 0 holds CPUs of sockets 0 and 1"
                        + " [layout=socket 0: CPUs 0-95 on node 0, socket 1: CPUs 96-191 on node 0]"
        );
    }

    @Test
    public void testSplitsUnpinnedOnSingleSocket() throws Exception {
        final String layout = " [layout=socket 0: CPUs 0-31 on node 0]";
        assertSplitUnpinned(
                singleSocket(),
                16,
                2,
                "network workers split into 2 groups without CPU pinning: the allowed CPUs 0-31 are all on socket 0" + layout
        );
        assertSplitUnpinned(
                singleSocket(),
                64,
                2,
                "network workers split into 2 groups without CPU pinning: the allowed CPUs 0-31 are all on socket 0" + layout
        );
        assertSplitUnpinned(
                singleSocket(),
                24,
                3,
                "network workers split into 3 groups without CPU pinning: the allowed CPUs 0-31 are all on socket 0" + layout
        );
    }

    @Test
    public void testSplitsUnpinnedWhenGroupsDoNotDivideOverSockets() throws Exception {
        assertSplitUnpinned(
                twoSockets(96),
                24,
                3,
                "network workers split into 3 groups without CPU pinning: 3 groups don't divide evenly over 2 sockets"
                        + TWO_SOCKETS_LAYOUT
        );
        final Path threeSockets = fixture("0-23");
        for (int cpu = 0; cpu < 24; cpu++) {
            CpuTopologyFixture.cpu(threeSockets, cpu, cpu / 8, cpu / 8);
        }
        assertSplitUnpinned(
                threeSockets,
                16,
                2,
                "network workers split into 2 groups without CPU pinning: 2 groups don't divide evenly over 3 sockets"
                        + " [layout=socket 0: CPUs 0-7 on node 0, socket 1: CPUs 8-15 on node 1, socket 2: CPUs 16-23 on node 2]"
        );
        final WorkerPoolConfiguration network = create(
                threeSockets,
                properties(24, 3),
                "network workers split by CPU socket: group 0 workers 0-7 on CPUs 0-7 (socket 0),"
                        + " group 1 workers 8-15 on CPUs 8-15 (socket 1), group 2 workers 16-23 on CPUs 16-23 (socket 2)"
        );
        Assert.assertEquals(3, network.getGroupCount());
        final int[][] cpus = network.getGroupCpus();
        Assert.assertNotNull(cpus);
        Assert.assertArrayEquals(range(0, 7), cpus[0]);
        Assert.assertArrayEquals(range(8, 15), cpus[1]);
        Assert.assertArrayEquals(range(16, 23), cpus[2]);
    }

    @Test
    public void testSpreadsGroupsWithoutProvenNicSocket() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            assertGroups(
                    create(
                            twoSockets(96),
                            nicLocalProperties(64, 2),
                            NOT_CONFINED + "no interface that is up has a device behind it",
                            "network workers split by CPU socket: group 0 workers 0-31 on CPUs 0-95 (socket 0),"
                                    + " group 1 workers 32-63 on CPUs 96-191 (socket 1)"
                    ),
                    range(0, 95),
                    range(96, 191)
            );
            // an interrupt on the other socket
            final Path fixture = nicOnSocket(1);
            CpuTopologyFixture.irq(fixture, "eth0", 102, "0");
            final String interruptAway = NOT_CONFINED
                    + "interrupt 102 of interface eth0 runs on CPU 0 of socket 0, away from the device's socket 1";
            assertGroups(create(fixture, nicLocalProperties(64, 2), interruptAway), range(0, 95), range(96, 191));
            // groups that don't divide evenly over the sockets then run on all the allowed CPUs
            final WorkerPoolConfiguration network = create(
                    fixture,
                    nicLocalProperties(24, 3),
                    interruptAway,
                    "network workers split into 3 groups without CPU pinning: 3 groups don't divide evenly over 2 sockets"
                            + TWO_SOCKETS_LAYOUT
            );
            Assert.assertEquals(3, network.getGroupCount());
            Assert.assertNull(network.getGroupCpus());
        });
    }

    private static void assertGroups(WorkerPoolConfiguration pool, int[]... expectedCpus) {
        Assert.assertEquals(pool.getPoolName(), expectedCpus.length, pool.getGroupCount());
        final int[][] cpus = pool.getGroupCpus();
        Assert.assertNotNull(pool.getPoolName(), cpus);
        Assert.assertEquals(pool.getPoolName(), expectedCpus.length, cpus.length);
        for (int g = 0; g < expectedCpus.length; g++) {
            Assert.assertArrayEquals(pool.getPoolName() + " group " + g, expectedCpus[g], cpus[g]);
        }
    }

    // creates the configuration and waits for log line message at the level of levelHeader
    private static void assertLoggedAt(String levelHeader, Path fixture, Properties properties, String message) throws Exception {
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            CpuTopologyFixture.configuration(root, properties, fixture, LOG);
            // a log line starts with the timestamp, the level and the logger's name
            capture.waitForRegex("(?m)^\\S+" + Pattern.quote(levelHeader) + "\\S+\\s?" + Pattern.quote(message));
        } finally {
            capture.stop();
        }
    }

    private static void assertNoneSplit(PropServerConfiguration configuration) {
        assertNotSplit(configuration.getSharedWorkerPoolNetworkConfiguration());
        assertNotSplit(configuration.getHttpServerConfiguration());
        assertNotSplit(configuration.getPGWireConfiguration());
        assertNotSplit(configuration.getLineTcpReceiverConfiguration().getNetworkWorkerPoolConfiguration());
    }

    private static void assertNotSplit(WorkerPoolConfiguration pool) {
        Assert.assertEquals(pool.getPoolName(), 1, pool.getGroupCount());
        Assert.assertNull(pool.getPoolName(), pool.getGroupCpus());
    }

    private static void assertNotSplit(@Nullable Path fixture, int workerCount, int groupCount, String expectedLog) throws Exception {
        final WorkerPoolConfiguration network = create(fixture, properties(workerCount, groupCount), expectedLog);
        Assert.assertEquals(1, network.getGroupCount());
        Assert.assertNull(network.getGroupCpus());
    }

    private static void assertRejected(String key, String groupCount, String expectedMessage) throws Exception {
        final Properties properties = new Properties();
        properties.setProperty(key, groupCount);
        try {
            CpuTopologyFixture.configuration(root, properties, twoSockets(96), LOG);
            Assert.fail();
        } catch (ServerConfigurationException e) {
            TestUtils.assertContains(e.getMessage(), expectedMessage);
        }
    }

    private static void assertSplitUnpinned(Path fixture, int workerCount, int groupCount, String expectedLog) throws Exception {
        final WorkerPoolConfiguration network = create(fixture, properties(workerCount, groupCount), expectedLog);
        Assert.assertEquals(groupCount, network.getGroupCount());
        Assert.assertNull(network.getGroupCpus());
    }

    private static WorkerPoolConfiguration create(@Nullable Path fixture, Properties properties, String... expectedLogs) throws Exception {
        return createConfiguration(fixture, properties, expectedLogs).getSharedWorkerPoolNetworkConfiguration();
    }

    // creates the configuration and waits for the log lines of the split's outcome
    private static PropServerConfiguration createConfiguration(
            @Nullable Path fixture,
            Properties properties,
            String... expectedLogs
    ) throws Exception {
        final LogCapture capture = new LogCapture();
        capture.start();
        try {
            final PropServerConfiguration configuration = CpuTopologyFixture.configuration(root, properties, fixture, LOG);
            for (String expectedLog : expectedLogs) {
                capture.waitFor(expectedLog, 10_000);
            }
            final String workerCount = properties.getProperty(PropertyKey.SHARED_NETWORK_WORKER_COUNT.getPropertyPath());
            if (workerCount != null) {
                Assert.assertEquals(workerCount, Integer.toString(configuration.getSharedWorkerPoolNetworkConfiguration().getWorkerCount()));
            }
            return configuration;
        } finally {
            capture.stop();
        }
    }

    // the allowed CPUs are all online
    private static Path fixture(String allowed) throws IOException {
        return CpuTopologyFixture.create(temp.newFolder().toPath(), allowed, allowed);
    }

    // the properties of a shared network pool split into groups that may run on the NIC's CPU socket
    private static Properties nicLocalProperties(int workerCount, int groupCount) {
        final Properties properties = properties(workerCount, groupCount);
        properties.setProperty(NIC_LOCAL_KEY, "true");
        return properties;
    }

    // two sockets of 96 CPUs, with interface eth0 on the NUMA node of the given socket, taking its
    // interrupts on the socket's first two CPUs
    private static Path nicOnSocket(int socket) throws IOException {
        final Path fixture = twoSockets(96);
        CpuTopologyFixture.nic(fixture, "eth0", socket);
        CpuTopologyFixture.irq(fixture, "eth0", 100, Integer.toString(96 * socket));
        CpuTopologyFixture.irq(fixture, "eth0", 101, Integer.toString(96 * socket + 1));
        return fixture;
    }

    // three sockets of 8 CPUs, of which the process may use the first two, with interface eth0 on
    // the NUMA node of the third, taking its interrupts on the third's first CPU
    private static Path nicOnUnallowedSocket() throws IOException {
        final Path fixture = fixture("0-23");
        for (int cpu = 0; cpu < 24; cpu++) {
            CpuTopologyFixture.cpu(fixture, cpu, cpu / 8, cpu / 8);
        }
        CpuTopologyFixture.node(fixture, 0, "0-7");
        CpuTopologyFixture.node(fixture, 1, "8-15");
        CpuTopologyFixture.node(fixture, 2, "16-23");
        CpuTopologyFixture.allowed(fixture, "0-15");
        CpuTopologyFixture.nic(fixture, "eth0", 2);
        CpuTopologyFixture.irq(fixture, "eth0", 100, "16");
        return fixture;
    }

    private static Properties properties(int workerCount, int groupCount) {
        final Properties properties = new Properties();
        properties.setProperty(PropertyKey.SHARED_NETWORK_WORKER_COUNT.getPropertyPath(), Integer.toString(workerCount));
        properties.setProperty(GROUPS_KEY, Integer.toString(groupCount));
        return properties;
    }

    private static int[] range(int first, int last) {
        final int[] cpus = new int[last - first + 1];
        for (int i = 0; i < cpus.length; i++) {
            cpus[i] = first + i;
        }
        return cpus;
    }

    private static Path singleSocket() throws IOException {
        final Path fixture = fixture("0-31");
        for (int cpu = 0; cpu < 32; cpu++) {
            CpuTopologyFixture.cpu(fixture, cpu, 0, 0);
        }
        return fixture;
    }

    private static Path twoSockets(int cpusPerSocket) throws IOException {
        return CpuTopologyFixture.twoSockets(temp.newFolder().toPath(), cpusPerSocket);
    }
}
