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

package io.questdb.network;

import io.questdb.std.CpuTopology;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.TreeSet;

/**
 * Finds the CPU socket where the kernel receives the traffic of a set of bind addresses, from the
 * Linux {@code /sys} and {@code /proc} trees, when the trees prove that one socket receives all of
 * it.
 * <p>
 * The interfaces are the ones with a device behind them ({@code /sys/class/net/<if>/device}) that
 * receive the traffic of the bind addresses. For {@code 0.0.0.0}, they are all the interfaces that
 * are up and have a device. For another address, the interface that owns it, or, when that one has
 * no device, as a bond, a VLAN, a macvlan or a bridge has none, the interfaces that are up below it
 * ({@code /sys/class/net/<if>/lower_<name>}), down to those with a device. An interface without a
 * device or lower interfaces, such as a veth, a tun or the loopback interface, stops the check: its
 * traffic may come through any network card. A loopback address (127.0.0.0/8) adds no interface,
 * since the kernel never accepts one from a network card.
 * <p>
 * An interface sits on the socket of its device's NUMA node: {@code numa_node} of the device, or of
 * its nearest parent that lists one, such as the PCI function of a virtio device. The kernel
 * processes the interface's packets on the CPUs that take the interrupts of the device, or of its
 * nearest parent that lists them ({@code /proc/irq/<n>/effective_affinity_list}, or
 * {@code smp_affinity_list} where that doesn't exist, for each vector of {@code msi_irqs/} with a
 * handler attached), and with RPS on the CPUs of each receive queue's {@code rps_cpus}, both its own
 * and those of the interfaces that are up above it ({@code /sys/class/net/<if>/upper_<name>}): a
 * bridge applies its own RPS map to the packets it passes up to the host.
 * <p>
 * One socket receives all the traffic when every interface sits on it and every interrupt and RPS
 * CPU of every interface lies on it. A device without a NUMA node ({@code numa_node} -1, common on
 * virtual machines) gives irqbalance no node to keep its interrupts on, so it may move them to
 * another socket at any time, and the check proves no socket. Neither does it under threaded NAPI,
 * whose kernel threads may process packets on any CPU: when the interface's {@code threaded} file
 * reads 1, or, since netlink can make single NAPI instances threaded and leave that file at 0, when
 * {@code /proc} lists a kernel thread {@code napi/<if>-<NAPI id>}. A kernel may keep such a thread
 * after threaded NAPI goes off, and the check then proves no socket either. A PID namespace, such as
 * a container's, lists no kernel threads, which leaves the {@code threaded} file as the only sign.
 * <p>
 * The check rests on two assumptions:
 * <ul>
 *     <li>The traffic of a bind address arrives through the interfaces that carry the address.
 *     Linux follows the weak host model, under which packets for one interface's address can
 *     arrive through another: with two interfaces on one subnet and the default ARP settings
 *     ({@code arp_ignore} 0), or with asymmetric routing. Such a host has to bind its servers to
 *     {@code 0.0.0.0}, which brings in every interface.</li>
 *     <li>The layout stays as the check read it. irqbalance keeps a device's interrupts on the
 *     device's NUMA node, but an interface that comes up after the check, or interrupts that an
 *     operator moves to another socket, change where the traffic arrives.</li>
 * </ul>
 */
public final class NicLocality {
    // the IFF_UP bit of an interface's flags: the interface is up
    private static final int IFF_UP = 0x1;
    // the first octet of the loopback network 127.0.0.0/8
    private static final int LOOPBACK_NET = 127;
    // the prefix of the links in /sys/class/net/<if>/ to the interfaces below it
    private static final String LOWER_PREFIX = "lower_";
    // the start of the name of a threaded NAPI instance's kernel thread, napi/<if>-<NAPI id>
    private static final String NAPI_THREAD_PREFIX = "napi/";
    // the characters of a kernel thread's name that /proc/<pid>/comm shows before Linux 5.17:
    // TASK_COMM_LEN less the closing NUL
    private static final int THREAD_NAME_LENGTH = 15;
    // the prefix of the links in /sys/class/net/<if>/ to the interfaces above it
    private static final String UPPER_PREFIX = "upper_";
    private final InterfaceLookup interfaceOfAddress;
    // CPU -> its socket, or -1
    private final HashMap<Integer, Integer> socketOfCpu = new HashMap<>();
    private final CpuTopology topology;

    /**
     * Reads the trees that {@code topology} reads, and finds the interface of a bind address
     * through {@link NetworkInterface}.
     */
    public NicLocality(CpuTopology topology) {
        this(topology, NicLocality::findInterface);
    }

    /**
     * @param interfaceOfAddress finds the interface that owns a bind address
     */
    public NicLocality(CpuTopology topology, InterfaceLookup interfaceOfAddress) {
        this.topology = topology;
        this.interfaceOfAddress = interfaceOfAddress;
    }

    /**
     * Finds the socket that receives the traffic of the bind addresses, 0 standing for every
     * interface.
     */
    public Result read(IntList bindIPv4Addresses) {
        final StringBuilder description = new StringBuilder();
        try {
            int socket = -1;
            String socketInterface = null;
            final TreeSet<String> names = findInterfaces(bindIPv4Addresses);
            final ObjList<String> napiThreads = readNapiThreads();
            for (String name : names) {
                final int interfaceSocket = readInterface(name, napiThreads, description);
                if (socketInterface != null && interfaceSocket != socket) {
                    throw new Unproven("interface " + socketInterface + " sits on socket " + socket
                            + " and interface " + name + " on socket " + interfaceSocket);
                }
                socket = interfaceSocket;
                socketInterface = name;
            }
            return new Result(socket, null, description.toString());
        } catch (Unproven e) {
            return new Result(-1, e.getMessage(), "");
        } catch (IOException | IllegalArgumentException | DirectoryIteratorException e) {
            return new Result(-1, "could not read the network interfaces: " + e, "");
        }
    }

    private static void addDeviceInterfaces(Path classNet, TreeSet<String> names) throws IOException {
        if (!Files.isDirectory(classNet)) {
            return;
        }
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(classNet)) {
            for (Path entry : entries) {
                if (Files.exists(entry.resolve("device")) && (readHex(entry.resolve("flags")) & IFF_UP) != 0) {
                    names.add(entry.getFileName().toString());
                }
            }
        }
    }

    private static @Nullable String findInterface(int ipv4) throws IOException {
        final InetAddress address = InetAddress.getByAddress(new byte[]{
                (byte) (ipv4 >>> 24), (byte) (ipv4 >>> 16), (byte) (ipv4 >>> 8), (byte) ipv4
        });
        final NetworkInterface nif = NetworkInterface.getByInetAddress(address);
        return nif != null ? nif.getName() : null;
    }

    // The NAPI thread of interface name in napiThreads, or null. The kernel names the thread
    // napi/<if>-<NAPI id>. /proc/<pid>/comm shows the full name since Linux 5.17, and its first 15
    // characters before. A name of 15 characters may be such a cut: it matches when the interface's
    // prefix starts with it, so when the cut falls inside the interface's name, the threads of every
    // interface whose name starts with the same characters match too.
    private static @Nullable String findNapiThread(String name, ObjList<String> napiThreads) {
        final String prefix = NAPI_THREAD_PREFIX + name + '-';
        for (int i = 0, n = napiThreads.size(); i < n; i++) {
            final String thread = napiThreads.getQuick(i);
            if (thread.startsWith(prefix) || thread.length() == THREAD_NAME_LENGTH && prefix.startsWith(thread)) {
                return thread;
            }
        }
        return null;
    }

    private static String formatCpus(BitSet cpus) {
        return CpuTopology.formatCpuList(cpus.stream().toArray());
    }

    private static String formatIPv4(int ipv4) {
        final StringSink sink = new StringSink();
        Numbers.intToIPv4Sink(sink, ipv4);
        return sink.toString();
    }

    // Whether a driver has requested the interrupt: /proc/irq/<n>/ holds a directory for each of its
    // handlers next to its own files, and keeps the files after free_irq() removes the last handler.
    private static boolean hasHandler(Path irqDir) throws IOException {
        if (!Files.isDirectory(irqDir)) {
            return false;
        }
        try (DirectoryStream<Path> handlers = Files.newDirectoryStream(irqDir, Files::isDirectory)) {
            return handlers.iterator().hasNext();
        }
    }

    // whether a /proc entry is the directory of a process, named after its pid
    private static boolean isProcess(Path entry) {
        final String name = entry.getFileName().toString();
        for (int i = 0, n = name.length(); i < n; i++) {
            if (!Character.isDigit(name.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    // a kernel CPU mask such as 00000000,0000ff00, most significant word first
    private static int[] parseCpuMask(String mask) {
        final BitSet cpus = new BitSet();
        final String digits = mask.trim().replace(",", "");
        for (int i = digits.length() - 1, bit = 0; i >= 0; i--, bit += 4) {
            final int value = Character.digit(digits.charAt(i), 16);
            if (value < 0) {
                throw new IllegalArgumentException("malformed CPU mask: " + mask.trim());
            }
            for (int b = 0; b < 4; b++) {
                if ((value & 1 << b) != 0) {
                    cpus.set(bit + b);
                }
            }
        }
        return cpus.stream().toArray();
    }

    private static long readHex(Path file) throws IOException {
        String text = Files.readString(file).trim();
        if (text.startsWith("0x")) {
            text = text.substring(2);
        }
        return Long.parseLong(text, 16);
    }

    private static int readInt(Path file) throws IOException {
        return Integer.parseInt(Files.readString(file).trim());
    }

    // Adds interface name, which carries the bind address, when it has a device, and otherwise the
    // interfaces with a device that are up below it. visited holds the interfaces already added or
    // descended into.
    private void addCarrierInterfaces(
            Path classNet,
            String name,
            String address,
            TreeSet<String> names,
            HashSet<String> visited
    ) throws IOException, Unproven {
        if (!visited.add(name)) {
            return;
        }
        final Path dir = classNet.resolve(name);
        if (Files.exists(dir.resolve("device"))) {
            names.add(name);
            return;
        }
        boolean hasLower = false;
        try (DirectoryStream<Path> lowers = Files.newDirectoryStream(dir, LOWER_PREFIX + "*")) {
            for (Path lower : lowers) {
                hasLower = true;
                final String lowerName = lower.getFileName().toString().substring(LOWER_PREFIX.length());
                if ((readHex(classNet.resolve(lowerName).resolve("flags")) & IFF_UP) != 0) {
                    addCarrierInterfaces(classNet, lowerName, address, names, visited);
                }
            }
        }
        if (!hasLower) {
            throw new Unproven("interface " + name + " of the bind address " + address + " has no device behind it");
        }
    }

    private void checkCpu(int cpu, int socket, String what) throws Unproven {
        final int cpuSocket = socketOf(cpu);
        if (cpuSocket != socket) {
            throw new Unproven(what + " runs on CPU " + cpu
                    + (cpuSocket < 0 ? ", which has no valid socket id" : " of socket " + cpuSocket)
                    + ", away from the device's socket " + socket);
        }
    }

    // the interfaces with a device that receive the traffic of the bind addresses, in name order
    private TreeSet<String> findInterfaces(IntList bindIPv4Addresses) throws IOException, Unproven {
        final Path classNet = topology.getSysRoot().resolve("class/net");
        final TreeSet<String> names = new TreeSet<>();
        int loopbackCount = 0;
        for (int i = 0, n = bindIPv4Addresses.size(); i < n; i++) {
            final int address = bindIPv4Addresses.getQuick(i);
            if (address == 0) {
                addDeviceInterfaces(classNet, names);
            } else if (address >>> 24 == LOOPBACK_NET) {
                loopbackCount++;
            } else {
                final String name = interfaceOfAddress.find(address);
                if (name == null) {
                    throw new Unproven("no interface owns the bind address " + formatIPv4(address));
                }
                addCarrierInterfaces(classNet, name, formatIPv4(address), names, new HashSet<>());
            }
        }
        if (names.isEmpty()) {
            throw new Unproven(loopbackCount > 0 && loopbackCount == bindIPv4Addresses.size()
                    ? "the bind addresses are all loopback addresses"
                    : "no interface that is up has a device behind it");
        }
        return names;
    }

    // the device, or its nearest parent below /sys/devices, that lists a NUMA node
    private Path findNumaDevice(Path device, String name) throws IOException, Unproven {
        final Path devicesRoot = topology.getSysRoot().resolve("devices").toRealPath();
        if (device.startsWith(devicesRoot)) {
            for (Path dir = device; !dir.equals(devicesRoot); dir = dir.getParent()) {
                if (Files.exists(dir.resolve("numa_node"))) {
                    return dir;
                }
            }
        }
        throw new Unproven("the device of interface " + name + " lists no NUMA node");
    }

    // checks one interface, appends it to the description and returns its socket
    private int readInterface(String name, ObjList<String> napiThreads, StringBuilder description) throws IOException, Unproven {
        final Path netDir = topology.getSysRoot().resolve("class/net").resolve(name);
        final Path threaded = netDir.resolve("threaded");
        if (Files.exists(threaded) && readInt(threaded) != 0) {
            throw new Unproven("interface " + name + " runs threaded NAPI, whose kernel threads may process its packets on any CPU");
        }
        // netlink can make single NAPI instances threaded and leave the threaded file at 0
        final String napiThread = findNapiThread(name, napiThreads);
        if (napiThread != null) {
            throw new Unproven("interface " + name + " runs threaded NAPI in kernel thread " + napiThread
                    + ", which may process its packets on any CPU");
        }
        final Path device = netDir.resolve("device").toRealPath();
        final Path numaDevice = findNumaDevice(device, name);
        final int node = readInt(numaDevice.resolve("numa_node"));
        if (node < 0) {
            throw new Unproven("the kernel reports no NUMA node for the device of interface " + name);
        }
        final int socket = readNodeSocket(node, name);
        final BitSet interruptCpus = readInterruptCpus(device, numaDevice, name, socket);
        final BitSet rpsCpus = readRpsCpus(netDir, name, socket);
        final HashSet<String> visited = new HashSet<>();
        visited.add(name);
        readUpperRpsCpus(netDir, socket, rpsCpus, visited);
        if (!description.isEmpty()) {
            description.append(", ");
        }
        description.append(name).append(" on node ").append(node).append(" of socket ").append(socket)
                .append(", interrupts on CPUs ").append(formatCpus(interruptCpus));
        if (!rpsCpus.isEmpty()) {
            description.append(", RPS on CPUs ").append(formatCpus(rpsCpus));
        }
        return socket;
    }

    // Checks the requested interrupt vectors of the device, or of its nearest parent up to the
    // device that lists the NUMA node, such as the PCI function of a virtio device, and returns their
    // CPUs.
    private BitSet readInterruptCpus(Path device, Path numaDevice, String name, int socket) throws IOException, Unproven {
        Path dir = device;
        while (!Files.isDirectory(dir.resolve("msi_irqs"))) {
            if (dir.equals(numaDevice)) {
                throw new Unproven("the device of interface " + name + " has no MSI interrupts");
            }
            dir = dir.getParent();
        }
        final Path msiDir = dir.resolve("msi_irqs");
        final Path irqRoot = topology.getProcRoot().resolve("irq");
        final BitSet irqs = new BitSet();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(msiDir)) {
            for (Path entry : entries) {
                final int irq = Integer.parseInt(entry.getFileName().toString());
                if (hasHandler(irqRoot.resolve(Integer.toString(irq)))) {
                    irqs.set(irq);
                }
            }
        }
        if (irqs.isEmpty()) {
            throw new Unproven("the device of interface " + name + " has no requested interrupts");
        }
        final BitSet cpus = new BitSet();
        for (int irq = irqs.nextSetBit(0); irq >= 0; irq = irqs.nextSetBit(irq + 1)) {
            final Path irqDir = irqRoot.resolve(Integer.toString(irq));
            final Path effective = irqDir.resolve("effective_affinity_list");
            final Path affinity = Files.exists(effective) ? effective : irqDir.resolve("smp_affinity_list");
            final int[] irqCpus = CpuTopology.parseCpuList(Files.readString(affinity));
            if (irqCpus.length == 0) {
                throw new Unproven("interrupt " + irq + " of interface " + name + " lists no CPUs");
            }
            for (int cpu : irqCpus) {
                checkCpu(cpu, socket, "interrupt " + irq + " of interface " + name);
                cpus.set(cpu);
            }
        }
        return cpus;
    }

    // The names of the kernel threads of threaded NAPI instances that /proc lists. A process that
    // exits during the scan drops out.
    private ObjList<String> readNapiThreads() throws IOException {
        final ObjList<String> threads = new ObjList<>();
        try (DirectoryStream<Path> processes = Files.newDirectoryStream(topology.getProcRoot(), NicLocality::isProcess)) {
            for (Path process : processes) {
                final String threadName;
                try {
                    threadName = Files.readString(process.resolve("comm")).trim();
                } catch (IOException e) {
                    // the process exited after the listing
                    continue;
                }
                if (threadName.startsWith(NAPI_THREAD_PREFIX)) {
                    threads.add(threadName);
                }
            }
        }
        return threads;
    }

    // the socket of the CPUs of a NUMA node
    private int readNodeSocket(int node, String name) throws IOException, Unproven {
        final Path cpuList = topology.getSysRoot().resolve("devices/system/node/node" + node + "/cpulist");
        final int[] cpus = CpuTopology.parseCpuList(Files.readString(cpuList));
        if (cpus.length == 0) {
            throw new Unproven("NUMA node " + node + " of interface " + name + " has no CPUs");
        }
        int socket = -1;
        for (int cpu : cpus) {
            final int cpuSocket = socketOf(cpu);
            if (cpuSocket < 0) {
                throw new Unproven("CPU " + cpu + " of NUMA node " + node + " has no valid socket id");
            }
            if (socket >= 0 && cpuSocket != socket) {
                throw new Unproven("NUMA node " + node + " of interface " + name + " holds CPUs of sockets "
                        + socket + " and " + cpuSocket);
            }
            socket = cpuSocket;
        }
        return socket;
    }

    private BitSet readRpsCpus(Path netDir, String name, int socket) throws IOException, Unproven {
        final BitSet cpus = new BitSet();
        final Path queues = netDir.resolve("queues");
        if (!Files.isDirectory(queues)) {
            return cpus;
        }
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(queues, "rx-*")) {
            for (Path queue : entries) {
                final Path rps = queue.resolve("rps_cpus");
                if (Files.exists(rps)) {
                    for (int cpu : parseCpuMask(Files.readString(rps))) {
                        checkCpu(cpu, socket, "RPS of receive queue " + queue.getFileName() + " of interface " + name);
                        cpus.set(cpu);
                    }
                }
            }
        }
        return cpus;
    }

    // Checks the RPS CPUs of the interfaces that are up above the interface in netDir, through the
    // upper_<name> links, and adds them to cpus: a bridge steers the packets it passes up to the host
    // with its own RPS map. visited holds the interfaces already read.
    private void readUpperRpsCpus(Path netDir, int socket, BitSet cpus, HashSet<String> visited) throws IOException, Unproven {
        final Path classNet = topology.getSysRoot().resolve("class/net");
        try (DirectoryStream<Path> uppers = Files.newDirectoryStream(netDir, UPPER_PREFIX + "*")) {
            for (Path upper : uppers) {
                final String upperName = upper.getFileName().toString().substring(UPPER_PREFIX.length());
                final Path upperDir = classNet.resolve(upperName);
                if (visited.add(upperName) && (readHex(upperDir.resolve("flags")) & IFF_UP) != 0) {
                    cpus.or(readRpsCpus(upperDir, upperName, socket));
                    readUpperRpsCpus(upperDir, socket, cpus, visited);
                }
            }
        }
    }

    private int socketOf(int cpu) {
        return socketOfCpu.computeIfAbsent(cpu, topology::readSocket);
    }

    /**
     * Finds the interface that owns an IPv4 address.
     */
    @FunctionalInterface
    public interface InterfaceLookup {
        /**
         * The name of the interface that owns the address, or null when no interface owns it.
         */
        @Nullable String find(int ipv4) throws IOException;
    }

    /**
     * The socket that receives the traffic of the bind addresses, or why the check proves none.
     */
    public static final class Result {
        private final String description;
        private final @Nullable String reason;
        private final int socketId;

        private Result(int socketId, @Nullable String reason, String description) {
            this.socketId = socketId;
            this.reason = reason;
            this.description = description;
        }

        /**
         * Each interface with its NUMA node, socket, interrupt CPUs and RPS CPUs, for logs, or an
         * empty string when the check proves no socket.
         */
        public String getDescription() {
            return description;
        }

        /**
         * Why the check proves no socket, or null when it proves one.
         */
        public @Nullable String getReason() {
            return reason;
        }

        /**
         * The kernel's id of the socket that receives the traffic, or -1 when the check proves none.
         */
        public int getSocketId() {
            return socketId;
        }

        public boolean isProven() {
            return reason == null;
        }
    }

    private static final class Unproven extends Exception {
        private Unproven(String reason) {
            super(reason, null, false, false);
        }
    }
}
