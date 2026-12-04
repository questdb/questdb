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

package io.questdb.test.tools;

import io.questdb.BuildInformationHolder;
import io.questdb.PropServerConfiguration;
import io.questdb.log.Log;
import io.questdb.std.CpuTopology;
import io.questdb.std.Os;
import org.jetbrains.annotations.Nullable;
import org.junit.Assume;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Fixture {@code /proc} and {@code /sys} trees for {@link CpuTopology} and
 * {@link io.questdb.network.NicLocality}, and a server configuration that reads its CPU layout from
 * one.
 */
public final class CpuTopologyFixture {

    private CpuTopologyFixture() {
    }

    /**
     * Sets the CPUs the process may use to the kernel CPU list {@code list}.
     */
    public static Path allowed(Path fixture, String list) throws IOException {
        Files.writeString(fixture.resolve("proc/self/status"), "Name:\tjava\nCpus_allowed_list:\t" + list + "\n");
        return fixture;
    }

    /**
     * Creates a server configuration that reads the CPU layout from {@code fixture}, or reports
     * CPU socket placement as unsupported when it is null.
     */
    public static PropServerConfiguration configuration(
            String root,
            Properties properties,
            @Nullable Path fixture,
            Log log
    ) throws Exception {
        return FixtureConfiguration.create(root, properties, fixture, log);
    }

    /**
     * Adds CPU {@code cpu} on CPU socket {@code socket} and NUMA node {@code node}.
     */
    public static void cpu(Path fixture, int cpu, int socket, int node) throws IOException {
        final Path dir = fixture.resolve("sys/devices/system/cpu/cpu" + cpu);
        Files.createDirectories(dir.resolve("topology"));
        Files.writeString(dir.resolve("topology/physical_package_id"), socket + "\n");
        // sysfs has a symlink to the node's directory here; an empty directory reads the same
        Files.createDirectories(dir.resolve("node" + node));
    }

    /**
     * Starts a fixture in the empty directory {@code dir} with the given allowed and online CPU
     * lists and no CPUs yet.
     */
    public static Path create(Path dir, String allowed, String online) throws IOException {
        Files.createDirectories(dir.resolve("proc/self"));
        Files.createDirectories(dir.resolve("sys/devices/system/cpu"));
        allowed(dir, allowed);
        return online(dir, online);
    }

    /**
     * Adds kernel thread {@code pid} named {@code name}, which {@code /proc/<pid>/comm} shows cut to
     * its first 15 characters, as kernels before Linux 5.17 do.
     */
    public static void cutKernelThread(Path fixture, int pid, String name) throws IOException {
        process(fixture, pid, name.substring(0, Math.min(name.length(), 15)));
    }

    /**
     * Takes interface {@code name} down.
     */
    public static void down(Path fixture, String name) throws IOException {
        Files.writeString(fixture.resolve("sys/class/net").resolve(name).resolve("flags"), "0x1002\n");
    }

    /**
     * Frees the handler of interrupt {@code irq}, as {@code free_irq()} does, which leaves its
     * {@code /proc/irq/<n>/} files in place.
     */
    public static void freeIrq(Path fixture, int irq) throws IOException {
        final Path dir = fixture.resolve("proc/irq").resolve(Integer.toString(irq));
        try (DirectoryStream<Path> handlers = Files.newDirectoryStream(dir, Files::isDirectory)) {
            for (Path handler : handlers) {
                Files.delete(handler);
            }
        }
    }

    /**
     * Adds a vector that the device of interface {@code name} requested, with a handler attached
     * and the kernel CPU list {@code cpuList} as its effective affinity.
     */
    public static void irq(Path fixture, String name, int irq, String cpuList) throws IOException {
        unrequestedIrq(fixture, name, irq);
        final Path dir = fixture.resolve("proc/irq").resolve(Integer.toString(irq));
        Files.createDirectories(dir.resolve(name + "-TxRx-" + irq));
        Files.writeString(dir.resolve("smp_affinity_list"), "0-1023\n");
        Files.writeString(dir.resolve("effective_affinity_list"), cpuList + "\n");
    }

    /**
     * Links interface {@code upper} to interface {@code lower} below it and back, as the kernel links
     * a bond and its slaves, a VLAN and its parent, or a bridge and its ports.
     */
    public static void lower(Path fixture, String upper, String lower) throws IOException {
        assumeSysfsPaths();
        final Path classNet = fixture.resolve("sys/class/net");
        Files.createSymbolicLink(classNet.resolve(upper).resolve("lower_" + lower), classNet.resolve(lower));
        Files.createSymbolicLink(classNet.resolve(lower).resolve("upper_" + upper), classNet.resolve(upper));
    }

    /**
     * Adds physical interface {@code name}, up, with one receive queue without RPS, and a PCI
     * device on NUMA node {@code node} without interrupt vectors yet.
     */
    public static void nic(Path fixture, String name, int node) throws IOException {
        assumeSysfsPaths();
        final Path device = fixture.resolve("sys/devices/pci0000:00").resolve(name + "-pci");
        Files.createDirectories(device.resolve("msi_irqs"));
        Files.writeString(device.resolve("numa_node"), node + "\n");
        interfaceOn(fixture, name, device);
    }

    /**
     * Sets the CPUs of NUMA node {@code node} to the kernel CPU list {@code cpuList}.
     */
    public static void node(Path fixture, int node, String cpuList) throws IOException {
        final Path dir = fixture.resolve("sys/devices/system/node/node" + node);
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("cpulist"), cpuList + "\n");
    }

    /**
     * Sets the online CPUs to the kernel CPU list {@code list}.
     */
    public static Path online(Path fixture, String list) throws IOException {
        Files.writeString(fixture.resolve("sys/devices/system/cpu/online"), list + "\n");
        return fixture;
    }

    /**
     * Adds interface {@code name}, up, with one receive queue without RPS, and a platform device
     * with interrupt vectors of its own but no NUMA node, below a bus device on NUMA node
     * {@code node}, which lists vectors of its own too. {@link #irq} adds vectors to the interface's
     * device.
     */
    public static void platformNic(Path fixture, String name, int node) throws IOException {
        assumeSysfsPaths();
        final Path bus = fixture.resolve("sys/devices/platform").resolve(name + "-bus");
        Files.createDirectories(bus.resolve("msi_irqs"));
        Files.writeString(bus.resolve("numa_node"), node + "\n");
        final Path device = bus.resolve(name + "-mac");
        Files.createDirectories(device.resolve("msi_irqs"));
        interfaceOn(fixture, name, device);
    }

    /**
     * Adds process {@code pid} named {@code name}, such as the kernel thread
     * {@code napi/<interface>-<NAPI id>} of a threaded NAPI instance. {@code /proc/<pid>/comm}
     * shows the full name, as Linux 5.17 and later show the name of a kernel thread.
     */
    public static void process(Path fixture, int pid, String name) throws IOException {
        final Path dir = fixture.resolve("proc").resolve(Integer.toString(pid));
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("comm"), name + "\n");
    }

    /**
     * Sets the RPS CPUs of receive queue {@code queue} of interface {@code name} to the kernel CPU
     * mask {@code mask}.
     */
    public static void rps(Path fixture, String name, int queue, String mask) throws IOException {
        final Path dir = fixture.resolve("sys/class/net").resolve(name).resolve("queues/rx-" + queue);
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("rps_cpus"), mask + "\n");
    }

    /**
     * Turns threaded NAPI on for interface {@code name}.
     */
    public static void threaded(Path fixture, String name) throws IOException {
        Files.writeString(fixture.resolve("sys/class/net").resolve(name).resolve("threaded"), "1\n");
    }

    /**
     * A {@link CpuTopology} that reads {@code fixture}.
     */
    public static CpuTopology topology(Path fixture) {
        return new CpuTopology(fixture.resolve("proc"), fixture.resolve("sys"));
    }

    /**
     * A fixture of two CPU sockets of {@code cpusPerSocket} CPUs, all allowed and online: CPU socket
     * 0 and NUMA node 0 hold the first half, CPU socket 1 and NUMA node 1 the second.
     */
    public static Path twoSockets(Path dir, int cpusPerSocket) throws IOException {
        final int cpuCount = 2 * cpusPerSocket;
        final String all = "0-" + (cpuCount - 1);
        create(dir, all, all);
        for (int cpu = 0; cpu < cpuCount; cpu++) {
            cpu(dir, cpu, cpu / cpusPerSocket, cpu / cpusPerSocket);
        }
        node(dir, 0, "0-" + (cpusPerSocket - 1));
        node(dir, 1, cpusPerSocket + "-" + (cpuCount - 1));
        return dir;
    }

    /**
     * Adds a vector to the device of interface {@code name} that the driver didn't request, so it
     * has no {@code /proc/irq/<n>/}.
     */
    public static void unrequestedIrq(Path fixture, String name, int irq) throws IOException {
        Path device = fixture.resolve("sys/class/net").resolve(name).resolve("device").toRealPath();
        if (!Files.isDirectory(device.resolve("msi_irqs"))) {
            // a virtio device, whose vectors belong to its PCI function
            device = device.getParent();
        }
        Files.writeString(device.resolve("msi_irqs").resolve(Integer.toString(irq)), "msix\n");
    }

    /**
     * Adds virtio-net interface {@code name}, up, with one receive queue without RPS. The virtio
     * device lists no NUMA node or interrupt vectors; its PCI function, on NUMA node {@code node},
     * lists both.
     */
    public static void virtioNic(Path fixture, String name, int node) throws IOException {
        assumeSysfsPaths();
        final Path function = fixture.resolve("sys/devices/pci0000:00").resolve(name + "-virtio-pci");
        Files.createDirectories(function.resolve("msi_irqs"));
        Files.writeString(function.resolve("numa_node"), node + "\n");
        final Path device = function.resolve("virtio0");
        Files.createDirectories(device);
        interfaceOn(fixture, name, device);
    }

    /**
     * Adds interface {@code name}, up, without a device behind it, such as loopback, a bridge or a
     * bond.
     */
    public static void virtualNic(Path fixture, String name) throws IOException {
        final Path dir = fixture.resolve("sys/class/net").resolve(name);
        Files.createDirectories(dir.resolve("queues/rx-0"));
        Files.writeString(dir.resolve("flags"), "0x1003\n");
    }

    // Windows rejects the ':' of a PCI device directory and needs special privileges to create the
    // symbolic links that sysfs consists of
    private static void assumeSysfsPaths() {
        Assume.assumeFalse("the NIC fixture needs sysfs paths and symbolic links", Os.isWindows());
    }

    private static void interfaceOn(Path fixture, String name, Path device) throws IOException {
        final Path dir = fixture.resolve("sys/class/net").resolve(name);
        Files.createDirectories(dir.resolve("queues/rx-0"));
        Files.createSymbolicLink(dir.resolve("device"), device);
        Files.writeString(dir.resolve("flags"), "0x1003\n");
        Files.writeString(dir.resolve("queues/rx-0/rps_cpus"), "00000000,00000000\n");
    }

    private static class FixtureConfiguration extends PropServerConfiguration {
        // createCpuTopology() runs inside the super constructor, before this class's own fields
        // are set, so the fixture travels in a static field; a test creates one configuration at a
        // time
        private static volatile Path fixture;

        private FixtureConfiguration(String root, Properties properties, Log log) throws Exception {
            super(root, properties, null, log, new BuildInformationHolder());
        }

        static PropServerConfiguration create(String root, Properties properties, @Nullable Path fixture, Log log) throws Exception {
            FixtureConfiguration.fixture = fixture;
            return new FixtureConfiguration(root, properties, log);
        }

        @Override
        protected @Nullable CpuTopology createCpuTopology() {
            final Path fixture = FixtureConfiguration.fixture;
            return fixture != null ? topology(fixture) : null;
        }
    }
}
