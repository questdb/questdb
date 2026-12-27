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

package io.questdb.test.network;

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.NicLocality;
import io.questdb.std.CpuTopology;
import io.questdb.std.IntList;
import io.questdb.std.Os;
import io.questdb.test.tools.CpuTopologyFixture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

import static io.questdb.test.tools.CpuTopologyFixture.cutKernelThread;
import static io.questdb.test.tools.CpuTopologyFixture.down;
import static io.questdb.test.tools.CpuTopologyFixture.freeIrq;
import static io.questdb.test.tools.CpuTopologyFixture.irq;
import static io.questdb.test.tools.CpuTopologyFixture.lower;
import static io.questdb.test.tools.CpuTopologyFixture.nic;
import static io.questdb.test.tools.CpuTopologyFixture.node;
import static io.questdb.test.tools.CpuTopologyFixture.platformNic;
import static io.questdb.test.tools.CpuTopologyFixture.process;
import static io.questdb.test.tools.CpuTopologyFixture.rps;
import static io.questdb.test.tools.CpuTopologyFixture.threaded;
import static io.questdb.test.tools.CpuTopologyFixture.unrequestedIrq;
import static io.questdb.test.tools.CpuTopologyFixture.virtioNic;
import static io.questdb.test.tools.CpuTopologyFixture.virtualNic;

public class NicLocalityTest {
    // 10.0.0.1 to 10.0.0.7, owned by the interfaces that read() names
    private static final int ADDRESS_BOND = 10 << 24 | 5;
    private static final int ADDRESS_BRIDGE = 10 << 24 | 7;
    private static final int ADDRESS_ETH1 = 10 << 24 | 1;
    private static final int ADDRESS_FAILING = 10 << 24 | 4;
    private static final int ADDRESS_LO = 10 << 24 | 2;
    private static final int ADDRESS_UNOWNED = 10 << 24 | 3;
    private static final int ADDRESS_VLAN = 10 << 24 | 6;
    private static final Log LOG = LogFactory.getLog(NicLocalityTest.class);
    @Rule
    public final TemporaryFolder temp = new TemporaryFolder();
    // two sockets of 8 CPUs: CPUs 0-7 on socket 0 and node 0, CPUs 8-15 on socket 1 and node 1
    private Path fixture;

    @Before
    public void setUp() throws IOException {
        fixture = CpuTopologyFixture.twoSockets(temp.newFolder().toPath(), 8);
    }

    @Test
    public void testAllInterfacesSkipDownAndVirtual() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        nic(fixture, "eth1", 0);
        irq(fixture, "eth1", 110, "0");
        down(fixture, "eth1");
        virtualNic(fixture, "lo");
        virtualNic(fixture, "docker0");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
    }

    @Test
    public void testBindAddressOfLoopback() throws IOException {
        // the kernel never accepts a loopback address from a network card, so no interface owns one
        final int localhost = 127 << 24 | 1;
        // 127.1.2.3
        final int otherLoopback = 127 << 24 | 1 << 16 | 2 << 8 | 3;
        assertUnproven("the bind addresses are all loopback addresses", read(localhost, otherLoopback));
        assertUnproven("no interface that is up has a device behind it", read(localhost, 0));
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        assertUnproven("the bind addresses are all loopback addresses", read(localhost, otherLoopback));
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(localhost, 0));
        assertUnproven("no interface owns the bind address 10.0.0.3", read(localhost, ADDRESS_UNOWNED));
    }

    @Test
    public void testBindAddressOfRealInterface() throws IOException {
        // the interfaces of the process's network stack own the bind addresses
        final NicLocality locality = new NicLocality(CpuTopologyFixture.topology(fixture));
        final IntList addresses = new IntList();
        // 192.0.2.1 is a documentation address, which no interface owns
        addresses.add(192 << 24 | 2 << 8 | 1);
        assertUnproven("no interface owns the bind address 192.0.2.1", locality.read(addresses));

        final Inet4Address owned = findOwnedAddress();
        Assume.assumeTrue("no interface that is up owns an IPv4 address outside loopback", owned != null);
        final String owner = NetworkInterface.getByInetAddress(owned).getName();
        addresses.setQuick(0, ByteBuffer.wrap(owned.getAddress()).getInt());
        nic(fixture, owner, 1);
        irq(fixture, owner, 100, "8");
        assertProven(1, owner + " on node 1 of socket 1, interrupts on CPUs 8", locality.read(addresses));
    }

    @Test
    public void testBindAddressOnLowerInterfaces() throws IOException {
        // bond0 over eth0 and eth1, both on socket 1, and VLAN bond0.100 over bond0
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        nic(fixture, "eth1", 1);
        irq(fixture, "eth1", 110, "9");
        virtualNic(fixture, "bond0");
        lower(fixture, "bond0", "eth0");
        lower(fixture, "bond0", "eth1");
        virtualNic(fixture, "bond0.100");
        lower(fixture, "bond0.100", "bond0");
        final String bothSlaves = "eth0 on node 1 of socket 1, interrupts on CPUs 8, eth1 on node 1 of socket 1, interrupts on CPUs 9";
        assertProven(1, bothSlaves, read(ADDRESS_BOND));
        assertProven(1, bothSlaves, read(ADDRESS_VLAN));

        // bridge br0 reaches eth0 directly and through the VLAN
        virtualNic(fixture, "br0");
        lower(fixture, "br0", "eth0");
        lower(fixture, "br0", "bond0.100");
        assertProven(1, bothSlaves, read(ADDRESS_BRIDGE));

        // a port on the other socket
        nic(fixture, "eth2", 0);
        irq(fixture, "eth2", 120, "0");
        lower(fixture, "br0", "eth2");
        assertUnproven("interface eth1 sits on socket 1 and interface eth2 on socket 0", read(ADDRESS_BRIDGE));

        // a port without a device, whose traffic may come through any network card
        virtualNic(fixture, "veth0");
        lower(fixture, "br0", "veth0");
        assertUnproven("interface veth0 of the bind address 10.0.0.7 has no device behind it", read(ADDRESS_BRIDGE));

        // a slave that is down carries no traffic
        down(fixture, "eth1");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(ADDRESS_BOND));
        down(fixture, "eth0");
        assertUnproven("no interface that is up has a device behind it", read(ADDRESS_BOND));
    }

    @Test
    public void testBindAddressSelectsInterface() throws IOException {
        nic(fixture, "eth0", 0);
        irq(fixture, "eth0", 100, "0");
        nic(fixture, "eth1", 1);
        irq(fixture, "eth1", 110, "9");
        virtualNic(fixture, "lo");
        assertProven(1, "eth1 on node 1 of socket 1, interrupts on CPUs 9", read(ADDRESS_ETH1));
        // the same address twice names the interface once
        assertProven(1, "eth1 on node 1 of socket 1, interrupts on CPUs 9", read(ADDRESS_ETH1, ADDRESS_ETH1));
        // 0.0.0.0 adds every interface
        assertUnproven("interface eth0 sits on socket 0 and interface eth1 on socket 1", read(ADDRESS_ETH1, 0));
        assertUnproven("interface lo of the bind address 10.0.0.2 has no device behind it", read(ADDRESS_LO));
        assertUnproven("no interface owns the bind address 10.0.0.3", read(ADDRESS_UNOWNED));
        assertUnproven("could not read the network interfaces: java.net.SocketException: lookup failed", read(ADDRESS_FAILING));
    }

    @Test
    public void testBindAddressToDownInterface() throws IOException {
        // an address the interface owns names it even while it is down
        nic(fixture, "eth1", 1);
        irq(fixture, "eth1", 110, "9");
        down(fixture, "eth1");
        assertProven(1, "eth1 on node 1 of socket 1, interrupts on CPUs 9", read(ADDRESS_ETH1));
        assertUnproven("no interface that is up has a device behind it", read(0));
    }

    @Test
    public void testDeviceOutsideSysDevices() throws IOException {
        // only a device below /sys/devices, or its parents there, give a NUMA node
        nic(fixture, "eth0", 1);
        final Path elsewhere = fixture.resolve("elsewhere/eth0-pci");
        Files.createDirectories(elsewhere.resolve("msi_irqs"));
        Files.writeString(elsewhere.resolve("numa_node"), "1\n");
        final Path link = fixture.resolve("sys/class/net/eth0/device");
        Files.delete(link);
        Files.createSymbolicLink(link, elsewhere);
        assertUnproven("the device of interface eth0 lists no NUMA node", read(0));
    }

    @Test
    public void testDeviceReportsNoNumaNode() throws IOException {
        nic(fixture, "eth0", -1);
        irq(fixture, "eth0", 100, "8");
        assertUnproven("the kernel reports no NUMA node for the device of interface eth0", read(0));
    }

    @Test
    public void testDeviceWithoutNumaNode() throws IOException {
        nic(fixture, "eth0", 1);
        Files.delete(fixture.resolve("sys/class/net/eth0/device/numa_node"));
        assertUnproven("the device of interface eth0 lists no NUMA node", read(0));
    }

    @Test
    public void testInterfacesOnOneSocket() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        irq(fixture, "eth0", 101, "9-10");
        nic(fixture, "eth1", 1);
        irq(fixture, "eth1", 110, "15");
        assertProven(
                1,
                "eth0 on node 1 of socket 1, interrupts on CPUs 8-10, eth1 on node 1 of socket 1, interrupts on CPUs 15",
                read(0)
        );
    }

    @Test
    public void testInterfacesOnTwoSockets() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        nic(fixture, "eth1", 0);
        irq(fixture, "eth1", 110, "0");
        assertUnproven("interface eth0 sits on socket 1 and interface eth1 on socket 0", read(0));
    }

    @Test
    public void testInterruptListsNoCpus() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        irq(fixture, "eth0", 101, "");
        assertUnproven("interrupt 101 of interface eth0 lists no CPUs", read(0));
    }

    @Test
    public void testInterruptOnCpuWithoutSocket() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "16");
        assertUnproven("interrupt 100 of interface eth0 runs on CPU 16, which has no valid socket id, away from the device's socket 1", read(0));
    }

    @Test
    public void testInterruptOnOtherSocket() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        irq(fixture, "eth0", 101, "3");
        irq(fixture, "eth0", 102, "9");
        assertUnproven("interrupt 101 of interface eth0 runs on CPU 3 of socket 0, away from the device's socket 1", read(0));

        // an interrupt that may run on either socket
        nic(fixture, "eth1", 0);
        irq(fixture, "eth1", 110, "6-9");
        assertUnproven("interrupt 110 of interface eth1 runs on CPU 8 of socket 1, away from the device's socket 0", read(ADDRESS_ETH1));
    }

    @Test
    public void testInterruptsOutsideAllowedCpus() throws IOException {
        // the CPUs that take the interrupts count whether the process may use them or not
        CpuTopologyFixture.allowed(fixture, "12-15");
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        irq(fixture, "eth0", 101, "9");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8-9", read(0));
    }

    @Test
    public void testMalformedFiles() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        final Path numaNode = fixture.resolve("sys/class/net/eth0/device/numa_node");
        Files.writeString(numaNode, "one\n");
        assertUnproven("could not read the network interfaces: java.lang.NumberFormatException: For input string: \"one\"", read(0));
        Files.writeString(numaNode, "1\n");

        final Path flags = fixture.resolve("sys/class/net/eth0/flags");
        Files.writeString(flags, "up\n");
        assertUnproven("could not read the network interfaces: java.lang.NumberFormatException: For input string: \"up\" under radix 16", read(0));
        Files.writeString(flags, "0x1003\n");

        rps(fixture, "eth0", 0, "0000ff0g");
        assertUnproven("could not read the network interfaces: java.lang.IllegalArgumentException: malformed CPU mask: 0000ff0g", read(0));
        rps(fixture, "eth0", 0, "0");

        Files.writeString(fixture.resolve("proc/irq/100/effective_affinity_list"), "8-a\n");
        assertUnproven("could not read the network interfaces: java.lang.IllegalArgumentException: malformed CPU list: 8-a", read(0));
        Files.writeString(fixture.resolve("proc/irq/100/effective_affinity_list"), "8\n");

        Files.delete(fixture.resolve("sys/devices/system/node/node1/cpulist"));
        final NicLocality.Result result = read(0);
        Assert.assertFalse(result.isProven());
        TestUtils.assertContains(result.getReason(), "could not read the network interfaces: java.nio.file.NoSuchFileException: ");
        TestUtils.assertContains(result.getReason(), "node1");
    }

    @Test
    public void testNoInterfaces() throws IOException {
        assertUnproven("no interface that is up has a device behind it", read(0));
        virtualNic(fixture, "lo");
        nic(fixture, "eth0", 1);
        down(fixture, "eth0");
        assertUnproven("no interface that is up has a device behind it", read(0));
        assertUnproven("no interface that is up has a device behind it", read());
    }

    @Test
    public void testNoMsiInterrupts() throws IOException {
        nic(fixture, "eth0", 1);
        Files.delete(fixture.resolve("sys/class/net/eth0/device/msi_irqs"));
        assertUnproven("the device of interface eth0 has no MSI interrupts", read(0));
    }

    @Test
    public void testNumaNodeCpus() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        node(fixture, 1, "7-8");
        assertUnproven("NUMA node 1 of interface eth0 holds CPUs of sockets 0 and 1", read(0));
        node(fixture, 1, "");
        assertUnproven("NUMA node 1 of interface eth0 has no CPUs", read(0));
        node(fixture, 1, "8,16");
        assertUnproven("CPU 16 of NUMA node 1 has no valid socket id", read(0));
        node(fixture, 1, "8-15");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
    }

    @Test
    public void testOnlyRequestedVectorsCount() throws IOException {
        nic(fixture, "eth0", 1);
        unrequestedIrq(fixture, "eth0", 99);
        assertUnproven("the device of interface eth0 has no requested interrupts", read(0));
        // an unrequested vector has no CPUs to check
        irq(fixture, "eth0", 100, "8");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
        // a vector whose handler the driver freed keeps its files but carries no traffic
        irq(fixture, "eth0", 101, "3");
        assertUnproven("interrupt 101 of interface eth0 runs on CPU 3 of socket 0, away from the device's socket 1", read(0));
        freeIrq(fixture, 101);
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
    }

    @Test
    public void testPlatformDeviceInterrupts() throws IOException {
        // the device's own vectors count, not those of the bus device that lists the NUMA node
        platformNic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        Files.writeString(fixture.resolve("sys/devices/platform/eth0-bus/msi_irqs/200"), "msi\n");
        final Path busIrq = fixture.resolve("proc/irq/200");
        Files.createDirectories(busIrq.resolve("bus-200"));
        Files.writeString(busIrq.resolve("effective_affinity_list"), "0\n");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
    }

    @Test
    public void testReadsRealInterfaces() {
        Assume.assumeTrue("the interfaces are read on Linux only", Os.isLinux());
        final IntList all = new IntList();
        all.add(0);
        final NicLocality.Result result = new NicLocality(new CpuTopology()).read(all);
        LOG.info().$("real interfaces [socket=").$(result.getSocketId())
                .$(", reason=").$(result.getReason())
                .$(", nics=").$(result.getDescription())
                .I$();
        if (result.isProven()) {
            Assert.assertTrue(result.getSocketId() >= 0);
            Assert.assertFalse(result.getDescription().isEmpty());
        } else {
            // the reader understands the real files, whatever it concludes from them
            Assert.assertNotNull(result.getReason());
            Assert.assertFalse(result.getReason(), result.getReason().startsWith("could not read"));
            Assert.assertEquals(-1, result.getSocketId());
        }
    }

    @Test
    public void testRps() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        rps(fixture, "eth0", 0, "00000000,0000ff00");
        rps(fixture, "eth0", 1, "00000000,00000000");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8, RPS on CPUs 8-15", read(0));

        // a kernel built without RPS lists no rps_cpus
        Files.createDirectories(fixture.resolve("sys/class/net/eth0/queues/rx-2"));
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8, RPS on CPUs 8-15", read(0));

        rps(fixture, "eth0", 1, "00000000,00000180");
        assertUnproven("RPS of receive queue rx-1 of interface eth0 runs on CPU 7 of socket 0, away from the device's socket 1", read(0));

        // an interface without queues has no RPS
        rps(fixture, "eth0", 1, "0");
        TestUtils.removeTestPath(fixture.resolve("sys/class/net/eth0/queues").toString());
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
    }

    @Test
    public void testRpsOfUpperInterfaces() throws IOException {
        // eth0 is a port of bridge br0, directly and through VLAN eth0.100
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        virtualNic(fixture, "br0");
        virtualNic(fixture, "eth0.100");
        lower(fixture, "br0", "eth0");
        lower(fixture, "eth0.100", "eth0");
        lower(fixture, "br0", "eth0.100");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));

        // the bridge steers the packets it passes up to the host with its own RPS map
        rps(fixture, "br0", 0, "00000000,0000ff00");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8, RPS on CPUs 8-15", read(0));
        // CPUs 0 and 8
        rps(fixture, "br0", 0, "00000000,00000101");
        assertUnproven("RPS of receive queue rx-0 of interface br0 runs on CPU 0 of socket 0, away from the device's socket 1", read(0));

        // a bridge that is down passes no packets up
        down(fixture, "br0");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
    }

    @Test
    public void testSmpAffinityWithoutEffectiveAffinity() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        Files.delete(fixture.resolve("proc/irq/100/effective_affinity_list"));
        Files.writeString(fixture.resolve("proc/irq/100/smp_affinity_list"), "8-11\n");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8-11", read(0));
        // the kernel's default affinity covers every CPU
        Files.writeString(fixture.resolve("proc/irq/100/smp_affinity_list"), "0-15\n");
        assertUnproven("interrupt 100 of interface eth0 runs on CPU 0 of socket 0, away from the device's socket 1", read(0));
    }

    @Test
    public void testThreadedNapi() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        Files.writeString(fixture.resolve("sys/class/net/eth0/threaded"), "0\n");
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
        threaded(fixture, "eth0");
        assertUnproven("interface eth0 runs threaded NAPI, whose kernel threads may process its packets on any CPU", read(0));
    }

    @Test
    public void testThreadedNapiInstances() throws IOException {
        nic(fixture, "eth0", 1);
        irq(fixture, "eth0", 100, "8");
        // other processes, the NAPI thread of another interface and a process that exits during the
        // scan don't count
        process(fixture, 1, "systemd");
        process(fixture, 2, "napi/eth01-8193");
        Files.createDirectories(fixture.resolve("proc/3"));
        assertProven(1, "eth0 on node 1 of socket 1, interrupts on CPUs 8", read(0));
        // netlink makes a single NAPI instance threaded, which leaves the interface's threaded file
        // at 0
        Files.writeString(fixture.resolve("sys/class/net/eth0/threaded"), "0\n");
        process(fixture, 4, "napi/eth0-8194");
        assertUnproven("interface eth0 runs threaded NAPI in kernel thread napi/eth0-8194, which may process its packets on any CPU", read(0));

        // Linux 5.17 and later show a kernel thread's full name, so the thread of an interface whose
        // name starts with the same characters doesn't count
        down(fixture, "eth0");
        nic(fixture, "enp129s0f0np0", 1);
        irq(fixture, "enp129s0f0np0", 101, "9");
        process(fixture, 5, "napi/enp129s0f0np1-8195");
        assertProven(1, "enp129s0f0np0 on node 1 of socket 1, interrupts on CPUs 9", read(0));
        process(fixture, 6, "napi/enp129s0f0np0-8196");
        assertUnproven("interface enp129s0f0np0 runs threaded NAPI in kernel thread napi/enp129s0f0np0-8196, which may process its packets on any CPU", read(0));

        // earlier kernels show 15 characters, which can cut into a long interface name
        down(fixture, "enp129s0f0np0");
        nic(fixture, "enp130s0f0np0", 1);
        irq(fixture, "enp130s0f0np0", 102, "10");
        cutKernelThread(fixture, 7, "napi/enp130s0f1np0-8197");
        assertProven(1, "enp130s0f0np0 on node 1 of socket 1, interrupts on CPUs 10", read(0));
        // so the thread of an interface whose name starts with the same characters counts too
        cutKernelThread(fixture, 8, "napi/enp130s0f0np1-8198");
        assertUnproven("interface enp130s0f0np0 runs threaded NAPI in kernel thread napi/enp130s0f0, which may process its packets on any CPU", read(0));
        // and a cut that keeps the whole interface name
        down(fixture, "enp130s0f0np0");
        nic(fixture, "eth12345", 1);
        irq(fixture, "eth12345", 103, "11");
        assertProven(1, "eth12345 on node 1 of socket 1, interrupts on CPUs 11", read(0));
        cutKernelThread(fixture, 9, "napi/eth12345-8199");
        assertUnproven("interface eth12345 runs threaded NAPI in kernel thread napi/eth12345-8, which may process its packets on any CPU", read(0));
    }

    @Test
    public void testVirtio() throws IOException {
        // the PCI function above the virtio device lists the NUMA node and the interrupts
        virtioNic(fixture, "eth0", 0);
        irq(fixture, "eth0", 100, "1");
        irq(fixture, "eth0", 101, "2");
        assertProven(0, "eth0 on node 0 of socket 0, interrupts on CPUs 1-2", read(0));
    }

    private static void assertProven(int expectedSocket, String expectedDescription, NicLocality.Result result) {
        Assert.assertNull(result.getReason());
        Assert.assertTrue(result.isProven());
        Assert.assertEquals(expectedSocket, result.getSocketId());
        Assert.assertEquals(expectedDescription, result.getDescription());
    }

    private static void assertUnproven(String expectedReason, NicLocality.Result result) {
        Assert.assertEquals(expectedReason, result.getReason());
        Assert.assertFalse(result.isProven());
        Assert.assertEquals(-1, result.getSocketId());
        Assert.assertEquals("", result.getDescription());
    }

    // an IPv4 address outside loopback that an interface that is up owns, or null
    private static @Nullable Inet4Address findOwnedAddress() throws SocketException {
        for (NetworkInterface nif : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            if (nif.isUp() && !nif.isLoopback()) {
                for (InetAddress address : Collections.list(nif.getInetAddresses())) {
                    if (address instanceof Inet4Address ipv4) {
                        return ipv4;
                    }
                }
            }
        }
        return null;
    }

    private NicLocality.Result read(int... bindAddresses) {
        final NicLocality.InterfaceLookup interfaceOfAddress = address -> switch (address) {
            case ADDRESS_BOND -> "bond0";
            case ADDRESS_BRIDGE -> "br0";
            case ADDRESS_ETH1 -> "eth1";
            case ADDRESS_LO -> "lo";
            case ADDRESS_VLAN -> "bond0.100";
            case ADDRESS_FAILING -> throw new SocketException("lookup failed");
            default -> null;
        };
        final IntList addresses = new IntList();
        for (int address : bindAddresses) {
            addresses.add(address);
        }
        return new NicLocality(CpuTopologyFixture.topology(fixture), interfaceOfAddress).read(addresses);
    }
}
