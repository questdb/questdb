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

package io.questdb.test.std;

import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MmapCache;
import io.questdb.std.Os;
import io.questdb.std.ProfilerEvents;
import io.questdb.std.ProfilerSpans;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractTest;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

public class ProfilerEventsTest extends AbstractTest {

    @After
    public void tearDown() throws Exception {
        ProfilerEvents.setTestListener(null);
        super.tearDown();
    }

    @Test
    public void testEndToEndJfrRecordingWithBundledAsyncProfiler() throws Exception {
        Assume.assumeTrue("async-profiler native library is Linux-only", Os.isLinux());
        final File libFile = findBundledAsyncProfilerLib();
        Assume.assumeTrue("bundled libasyncProfiler.so not found", libFile != null && libFile.isFile());

        final File jfrFile = new File(temp.getRoot(), "profiler-events-e2e.jfr");
        final File testFile = new File(temp.getRoot(), "mmap-e2e.dat");
        runChild("-agentpath:" + libFile.getAbsolutePath() + "=start,event=cpu,jfr,file=" + jfrFile.getAbsolutePath(),
                ChildEmitterMain.class, testFile.getAbsolutePath());
        Assert.assertTrue("JFR file not created", jfrFile.isFile() && jfrFile.length() > 0);

        final String jfrOut = printRecording(jfrFile);
        Assert.assertTrue("missing apply span in:\n" + jfrOut, jfrOut.contains("tag = \"wal:7:10:apply\""));
        Assert.assertTrue(jfrOut, jfrOut.contains("type = \"questdb.page_faults\""));
        for (String tag : List.of("q:42:first", "q:42:reduce")) {
            Assert.assertTrue(jfrOut, jfrOut.contains("tag = \"" + tag + "\""));
            final String payload = "data = \"span=" + tag + " minor=[1-9][0-9]* major=[0-9]+ user_us=[0-9]+ sys_us=[0-9]+\"";
            Assert.assertTrue(jfrOut, jfrOut.lines().anyMatch(line -> line.trim().matches(payload)));
        }
        Assert.assertFalse(jfrOut, jfrOut.contains("span=q:42:open"));
        Assert.assertFalse(jfrOut, jfrOut.contains("span=wal:"));
        Assert.assertTrue("expected questdb.mmap in:\n" + jfrOut, jfrOut.contains("type = \"" + ProfilerEvents.EVENT_NAME_MMAP + "\""));
        Assert.assertTrue("expected questdb.mremap in:\n" + jfrOut, jfrOut.contains("type = \"" + ProfilerEvents.EVENT_NAME_MREMAP + "\""));
        Assert.assertTrue("expected questdb.munmap in:\n" + jfrOut, jfrOut.contains("type = \"" + ProfilerEvents.EVENT_NAME_MUNMAP + "\""));
        Assert.assertTrue("expected questdb.wal.txn in:\n" + jfrOut, jfrOut.contains("type = \"" + ProfilerEvents.EVENT_NAME_WAL_TXN + "\""));
        Assert.assertTrue("expected questdb.partition.split in:\n" + jfrOut, jfrOut.contains("type = \"" + ProfilerEvents.EVENT_NAME_PARTITION_SPLIT + "\""));

        Assert.assertTrue(
                "expected wal payload in:\n" + jfrOut,
                jfrOut.contains("data = \"table=trades table_id=7 wal=3 seq_from=10 seq_to=15 rows=500 phys_rows=480 dur_ns=123456\"")
        );
        Assert.assertTrue(
                "expected split payload in:\n" + jfrOut,
                jfrOut.contains("data = \"table=\"my trades\" part=1700000000000000 split_part=1700043200000000 old_rows=1000 new_rows=600 split_rows=400\"")
        );
    }

    @Test
    public void testExtractAsprofPath() {
        Assert.assertEquals(
                "/app/lib/libasyncProfiler.so",
                ProfilerEvents.extractAsprofPath("7f1234000000-7f1234080000 r-xp 00000000 08:01 12345 /app/lib/libasyncProfiler.so")
        );
        Assert.assertNull(
                ProfilerEvents.extractAsprofPath("7f1234000000-7f1234080000 r-xp 00000000 08:01 12345 libasyncProfiler.so")
        );
        Assert.assertNull(
                ProfilerEvents.extractAsprofPath("7f1234000000-7f1234080000 r-xp 00000000 08:01 12345 /app/lib/libasyncProfiler.so (deleted)")
        );
        Assert.assertNull(
                ProfilerEvents.extractAsprofPath("7f1234000000-7f1234080000 r-xp 00000000 08:01 12345 /app/lib/libasyncProfiler.so.bak")
        );
        Assert.assertNull(
                ProfilerEvents.extractAsprofPath("7f1234000000-7f1234080000 r-xp 00000000 08:01 12345 /usr/lib/libc.so.6")
        );
        Assert.assertNull(ProfilerEvents.extractAsprofPath("7f1234000000-7f1234080000 r-xp 00000000 00:00 0"));
        Assert.assertNull(ProfilerEvents.extractAsprofPath("0 otherlibasyncProfiler.so"));
    }

    @Test
    public void testFormattingEdgeCasesAndTruncation() {
        final List<String> payloads = new ArrayList<>();
        ProfilerEvents.setTestListener((name, payload) -> payloads.add(name + "|" + payload));

        // Extremes: Long.MIN_VALUE, Long.MAX_VALUE, 0, negative, hex 0 and -1, unknown tag
        ProfilerEvents.emitMmap(-5, Long.MAX_VALUE, 0L, Files.MAP_RW, 0, -1L, Long.MIN_VALUE);
        Assert.assertEquals(
                "questdb.mmap|tag=-5 len=9223372036854775807 off=0 flags=rw fd=0 addr=0xffffffffffffffff dur_ns=-9223372036854775808",
                payloads.get(0)
        );

        ProfilerEvents.emitMmap(MemoryTag.MMAP_TABLE_WRITER, 4096, 0, Files.MAP_RO, 7, 0L, 0L);
        Assert.assertEquals(
                "questdb.mmap|tag=MMAP_TABLE_WRITER len=4096 off=0 flags=ro fd=7 addr=0x0 dur_ns=0",
                payloads.get(1)
        );

        // Quoting & escaping: null, empty, spaces, quotes, backslashes, equals, control chars, multi-byte & 4-byte UTF-8
        ProfilerEvents.emitWalTxn(null, 7, 1, 1, 1, 1, 0, 0, 10);
        Assert.assertEquals("questdb.wal.txn|table=\"\" table_id=7 wal=1 seq_from=1 seq_to=1 rows=0 phys_rows=0 dur_ns=10", payloads.get(2));

        ProfilerEvents.emitWalTxn("", 7, 1, 1, 1, 2, 0, 0, 10);
        Assert.assertEquals("questdb.wal.txn|table=\"\" table_id=7 wal=1 seq_from=1 seq_to=1 attempt=2 rows=0 phys_rows=0 dur_ns=10", payloads.get(3));

        ProfilerEvents.emitWalTxn("a b\"c\\d=e\nf\tg\u0001", 7, 2, 1, 2, 1, 3, 4, 5);
        Assert.assertEquals(
                "questdb.wal.txn|table=\"a b\\\"c\\\\d=e\\nf\\tg?\" table_id=7 wal=2 seq_from=1 seq_to=2 rows=3 phys_rows=4 dur_ns=5",
                payloads.get(4)
        );

        // Multi-byte UTF-8 (2-byte, 3-byte, 4-byte emoji) and unpaired surrogate
        ProfilerEvents.emitWalTxn("café_日本_🚀_\uD800", 7, 1, 1, 1, 1, 1, 1, 1);
        Assert.assertEquals(
                "questdb.wal.txn|table=café_日本_🚀_? table_id=7 wal=1 seq_from=1 seq_to=1 rows=1 phys_rows=1 dur_ns=1",
                payloads.get(5)
        );

        // Truncation: unquoted > 2048 bytes stays <= 2048 bytes and valid UTF-8 (no split 4-byte code point)
        final String hugeEmoji = "🚀".repeat(600); // 2400 UTF-8 bytes
        ProfilerEvents.emitWalTxn(hugeEmoji, 7, 9, 1, 2, 1, 3, 4, 5);
        final String truncUnquoted = payloads.get(6).substring("questdb.wal.txn|".length());
        final byte[] unquotedBytes = truncUnquoted.getBytes(StandardCharsets.UTF_8);
        Assert.assertTrue("must not exceed MAX_PAYLOAD_LEN: " + unquotedBytes.length, unquotedBytes.length <= ProfilerEvents.MAX_PAYLOAD_LEN);
        Assert.assertFalse("must not contain replacement char", truncUnquoted.contains("\uFFFD"));
        Assert.assertTrue(truncUnquoted.startsWith("table=🚀"));

        // Truncation: quoted > 2048 bytes must always close its trailing quote
        final String hugeQuoted = "a " + "x".repeat(2500);
        ProfilerEvents.emitWalTxn(hugeQuoted, 7, 9, 1, 2, 1, 3, 4, 5);
        final String truncQuoted = payloads.get(7).substring("questdb.wal.txn|".length());
        final byte[] quotedBytes = truncQuoted.getBytes(StandardCharsets.UTF_8);
        Assert.assertEquals(ProfilerEvents.MAX_PAYLOAD_LEN, quotedBytes.length);
        Assert.assertTrue("truncated quoted value must end with quote", truncQuoted.endsWith("\""));
    }

    @Test
    public void testLateAttachAndRestart() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        final File source = findBundledAsyncProfilerLib();
        Assume.assumeNotNull(source);
        // asprof resolves ../lib/libasyncProfiler.so relative to the launcher.
        File lib = temp.newFolder("lib");
        File launcher = new File(lib, "asprof");
        java.nio.file.Files.copy(source.toPath(), new File(lib, source.getName()).toPath());
        java.nio.file.Files.copy(new File(source.getParentFile(), "asprof").toPath(), launcher.toPath());
        Assert.assertTrue(launcher.setExecutable(true));
        runChild("-XX:+EnableDynamicAgentLoading", AttachMain.class, launcher.getAbsolutePath());
        for (int i = 1; i <= 2; i++) {
            String events = printRecording(new File(lib, i + ".jfr"));
            Assert.assertTrue(events, events.contains("tag = \"wal:7:" + i + ":apply\""));
            Assert.assertTrue(events, events.contains("data = \"id=" + i + " elapsed_ns=123 client_wait_ns=4 outcome=ok\""));
            Assert.assertFalse(events, events.contains("id=42 "));
            Assert.assertFalse(events, events.contains("table=inactive"));
            Assert.assertFalse(events, events.contains("tag=MMAP_TABLE_WRITER"));
            Assert.assertFalse(events, events.contains("wal:7:99:apply"));
            Assert.assertFalse(events, events.contains("tag = \"wal:7:" + (3 - i) + ":apply\""));
        }
    }

    @Test
    public void testNestedSpanSwitchAllocatesNothingAfterWarmup() throws Exception {
        try (var scope = TestUtils.threadAllocationScope()) {
            var bean = scope.getBean();
            ProfilerEvents.setTestListener((name, value) -> {
            });
            long min = Long.MAX_VALUE;
            for (int round = 0; round < 5; round++) {
                final long before = bean.getCurrentThreadAllocatedBytes();
                for (int i = 0; i < 10_000; i++) {
                    final String idle = ProfilerSpans.switchTo("wal:1:1:apply");
                    final String apply = ProfilerSpans.switchTo("wal:1:1:partition");
                    ProfilerSpans.switchTo(apply);
                    ProfilerSpans.switchTo(idle);
                }
                min = Math.min(min, bean.getCurrentThreadAllocatedBytes() - before);
            }
            Assert.assertEquals(0, min);
        }
    }

    @Test
    public void testPhysicalMmapMremapMunmapEvents() throws Exception {
        Assume.assumeTrue("MmapCache async/page-size test requires POSIX", Os.isPosix());
        final boolean savedFsCache = Files.FS_CACHE_ENABLED;
        final boolean savedAsyncMunmap = Files.ASYNC_MUNMAP_ENABLED;
        final List<String> events = new CopyOnWriteArrayList<>();

        TestUtils.assertMemoryLeak(() -> {
            try {
                Files.FS_CACHE_ENABLED = true;
                Files.ASYNC_MUNMAP_ENABLED = true;
                ProfilerEvents.setTestListener((name, payload) -> events.add(name + "|" + payload));

                final File f = new File(temp.getRoot(), "phys-mmap-test.dat");
                final long fileSize = 8 * Files.PAGE_SIZE;
                try (FileOutputStream fos = new FileOutputStream(f)) {
                    fos.write(new byte[(int) fileSize]);
                }

                try (Path p = new Path().of(f.getAbsolutePath())) {
                    // 1. Cached RO mmap: first call hits OS mmap0, second hits cache (no event).
                    final long fd1 = Files.openRO(p.$());
                    final long fd2 = Files.openRO(p.$());
                    final long mapLen = 2 * Files.PAGE_SIZE;
                    final long addr1 = Files.mmap(fd1, mapLen, 0, Files.MAP_RO, MemoryTag.MMAP_TABLE_READER);
                    Assert.assertNotEquals(FilesFacade.MAP_FAILED, addr1);
                    Assert.assertEquals(1, countEvents(events, ProfilerEvents.EVENT_NAME_MMAP));
                    Assert.assertTrue(events.get(0).contains("tag=MMAP_TABLE_READER len=" + mapLen + " off=0 flags=ro"));

                    final long addr2 = Files.mmap(fd2, mapLen, 0, Files.MAP_RO, MemoryTag.MMAP_TABLE_READER);
                    Assert.assertEquals(addr1, addr2);
                    // Cache hit must NOT emit a physical mmap event.
                    Assert.assertEquals(1, countEvents(events, ProfilerEvents.EVENT_NAME_MMAP));

                    // Releasing first ref must NOT emit munmap.
                    Files.munmap(addr2, mapLen, MemoryTag.MMAP_TABLE_READER);
                    Assert.assertEquals(0, countEvents(events, ProfilerEvents.EVENT_NAME_MUNMAP));

                    // Releasing last ref with async munmap enabled enqueues eviction hint — still no physical munmap.
                    Files.munmap(addr1, mapLen, MemoryTag.MMAP_TABLE_READER);
                    Assert.assertEquals(0, countEvents(events, ProfilerEvents.EVENT_NAME_MUNMAP));

                    // Draining async munmap performs the physical munmap (async=1).
                    final MmapCache cache = Files.getMmapCache();
                    Assert.assertTrue(cache.asyncMunmap());
                    Assert.assertEquals(1, countEvents(events, ProfilerEvents.EVENT_NAME_MUNMAP));
                    Assert.assertTrue(lastEvent(events, ProfilerEvents.EVENT_NAME_MUNMAP).contains("async=1"));

                    Files.close(fd1);
                    Files.close(fd2);

                    // 2. RW mmap + mremap + sync munmap (async disabled).
                    Files.ASYNC_MUNMAP_ENABLED = false;
                    final long rwFd = Files.openRW(p.$());
                    final long initialLen = 100;
                    final long rwAddr = Files.mmap(rwFd, initialLen, 0, Files.MAP_RW, MemoryTag.MMAP_TABLE_WRITER);
                    Assert.assertNotEquals(FilesFacade.MAP_FAILED, rwAddr);
                    Assert.assertEquals(2, countEvents(events, ProfilerEvents.EVENT_NAME_MMAP));
                    Assert.assertTrue(lastEvent(events, ProfilerEvents.EVENT_NAME_MMAP).contains("flags=rw"));

                    // On Linux, remapping within the same page skips the OS mremap0 syscall -> no event.
                    final long curLen;
                    if (Os.isLinux()) {
                        curLen = 200;
                        final long samePageAddr = Files.mremap(rwFd, rwAddr, initialLen, curLen, 0, Files.MAP_RW, MemoryTag.MMAP_TABLE_WRITER);
                        Assert.assertEquals(rwAddr, samePageAddr);
                        Assert.assertEquals(0, countEvents(events, ProfilerEvents.EVENT_NAME_MREMAP));
                    } else {
                        curLen = initialLen;
                    }

                    // Growing across a page boundary invokes real OS mremap0 -> emits questdb.mremap.
                    final long grownLen = 4 * Files.PAGE_SIZE;
                    final long grownAddr = Files.mremap(rwFd, rwAddr, curLen, grownLen, 0, Files.MAP_RW, MemoryTag.MMAP_TABLE_WRITER);
                    Assert.assertNotEquals(FilesFacade.MAP_FAILED, grownAddr);
                    Assert.assertEquals(1, countEvents(events, ProfilerEvents.EVENT_NAME_MREMAP));
                    Assert.assertTrue(lastEvent(events, ProfilerEvents.EVENT_NAME_MREMAP).contains("old_len=" + curLen + " new_len=" + grownLen));

                    // Sync munmap -> emits questdb.munmap with async=0.
                    Files.munmap(grownAddr, grownLen, MemoryTag.MMAP_TABLE_WRITER);
                    Assert.assertEquals(2, countEvents(events, ProfilerEvents.EVENT_NAME_MUNMAP));
                    Assert.assertTrue(lastEvent(events, ProfilerEvents.EVENT_NAME_MUNMAP).contains("async=0"));

                    Files.close(rwFd);
                }
            } finally {
                ProfilerEvents.setTestListener(null);
                Files.FS_CACHE_ENABLED = savedFsCache;
                Files.ASYNC_MUNMAP_ENABLED = savedAsyncMunmap;
            }
        });
    }

    @Test
    public void testUnsampledMappingKeepsItsSpan() throws Exception {
        Assume.assumeTrue(Os.isLinux());
        final File lib = findBundledAsyncProfilerLib();
        Assume.assumeNotNull(lib);
        final File file = new File(temp.getRoot(), "unsampled.jfr");
        runChild("-agentpath:" + lib.getAbsolutePath() + "=start,event=cpu,interval=10s,jfr,file=" + file.getAbsolutePath(),
                UnsampledTaskMain.class, "");
        final String events = printRecording(file);
        Assert.assertTrue(events, events.contains("type = \"questdb.mmap\""));
        Assert.assertTrue(events, events.contains("tag = \"wal:7:10:apply\""));
        Assert.assertTrue(events, events.contains("tag = \"wal:7:10:copy\""));
        Assert.assertFalse(events, events.contains("wal:7:10:open"));
        Assert.assertFalse(events, events.contains("wal:7:11:partition"));
        Assert.assertTrue(events, events.contains("tag = \"q:41:open\""));
        Assert.assertTrue(events, events.contains("data = \"id=42 table=trades table_id=7 txn=15 seq_txn=10 rows=500 partitions=1\""));
        Assert.assertFalse(events, events.contains("q:42:open"));
    }

    private static int countEvents(List<String> events, String eventName) {
        int count = 0;
        final String prefix = eventName + "|";
        for (String e : events) {
            if (e.startsWith(prefix)) {
                count++;
            }
        }
        return count;
    }

    private static @org.jetbrains.annotations.Nullable File findBundledAsyncProfilerLib() {
        final String platform = Os.arch == Os.ARCH_AARCH64 ? "linux-aarch64" : "linux-x86-64";
        final File[] candidates = {
                new File("src/main/bin/" + platform + "/libasyncProfiler.so"),
                new File("core/src/main/bin/" + platform + "/libasyncProfiler.so"),
        };
        for (File f : candidates) {
            if (f.isFile()) {
                return f;
            }
        }
        return null;
    }

    private static String lastEvent(List<String> events, String eventName) {
        final String prefix = eventName + "|";
        for (int i = events.size() - 1; i >= 0; i--) {
            if (events.get(i).startsWith(prefix)) {
                return events.get(i);
            }
        }
        throw new AssertionError("no event found for " + eventName);
    }

    private static String printRecording(File recording) throws Exception {
        return runProcess(new ProcessBuilder(
                new File(System.getProperty("java.home"), "bin/jfr").getAbsolutePath(),
                "print", "--events", "profiler.UserEvent,profiler.Span", recording.getAbsolutePath()
        ));
    }

    private static void runChild(String option, Class<?> main, String argument) throws Exception {
        runProcess(new ProcessBuilder(
                new File(System.getProperty("java.home"), "bin/java").getAbsolutePath(),
                "-ea",
                "--sun-misc-unsafe-memory-access=allow",
                "--enable-native-access=ALL-UNNAMED",
                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.time.zone=ALL-UNNAMED",
                "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
                option, "-cp", System.getProperty("java.class.path"), main.getName(), argument
        ));
    }

    private static String runProcess(ProcessBuilder builder) throws Exception {
        final File log = File.createTempFile("profiler-", ".log");
        try {
            Process process = builder.redirectErrorStream(true).redirectOutput(log).start();
            try {
                Assert.assertTrue(builder.command().toString(), process.waitFor(30, TimeUnit.SECONDS));
                String output = java.nio.file.Files.readString(log.toPath());
                Assert.assertEquals(output, 0, process.exitValue());
                return output;
            } finally {
                process.destroyForcibly();
            }
        } finally {
            java.nio.file.Files.deleteIfExists(log.toPath());
        }
    }

    public static final class AttachMain {
        private static void assertInactive() {
            Assert.assertFalse(ProfilerEvents.isNativeEnabled());
            Assert.assertFalse(ProfilerSpans.isEnabled());
            // A task published before a stop can still reach a worker with a non-null tag.
            Assert.assertNull(ProfilerSpans.switchTo("q:42:reduce"));
            Assert.assertNull(ProfilerSpans.switchTo(null));
            ProfilerEvents.emitQuery(42, 0, 0, false);
            ProfilerEvents.emitReader(42, "inactive", 7, 1, 1, 1, 1);
            ProfilerEvents.emitWalTxn("inactive", 7, 1, 1, 1, 1, 1, 1, 1);
            ProfilerEvents.emitPartitionMerge("inactive", 7, 1, 0, 1, 2, 1, 2);
            ProfilerEvents.emitPartitionSplit("inactive", 0, 10, 2, 1, 1);
            ProfilerEvents.emitMmap(MemoryTag.MMAP_TABLE_WRITER, 4096, 0, Files.MAP_RW, 1, 0, 100);
            ProfilerEvents.emitMremap(MemoryTag.MMAP_TABLE_WRITER, 4096, 8192, 0, 0, 100);
            ProfilerEvents.emitMunmap(MemoryTag.MMAP_TABLE_WRITER, 8192, 0, false, 100);
        }

        public static void main(String[] args) throws Exception {
            final String launcher = args[0];
            final String pid = Long.toString(ProcessHandle.current().pid());
            assertInactive();
            Assert.assertEquals(-1, ProfilerEvents.registerEventType("unavailable"));
            for (int i = 1; i <= 2; i++) {
                String file = new File(new File(launcher).getParentFile(), i + ".jfr").getAbsolutePath();
                runProcess(new ProcessBuilder(launcher, "start", "-e", "wall", "-f", file, pid));
                Assert.assertTrue(ProfilerEvents.isNativeEnabled());
                Assert.assertTrue(ProfilerSpans.isEnabled());
                // In the second session the task that spanned the restart finally returns.
                Assert.assertNull(ProfilerSpans.switchTo(null));
                final String previous = ProfilerSpans.switchTo("wal:7:" + i + ":apply");
                try {
                    ProfilerEvents.emitQuery(i, 123, 4, false);
                } finally {
                    ProfilerSpans.switchTo(previous);
                }
                if (i == 1) {
                    ProfilerSpans.switchTo("wal:7:99:apply");
                }
                Assert.assertTrue(ProfilerSpans.isEnabled());
                runProcess(new ProcessBuilder(launcher, "stop", "-f", file, pid));
                Assert.assertFalse(ProfilerEvents.isNativeEnabled());
                Assert.assertFalse(ProfilerSpans.isEnabled());
            }
            assertInactive();
        }
    }

    public static final class ChildEmitterMain {
        public static void main(String[] args) throws Exception {
            if (!ProfilerEvents.isNativeEnabled()) {
                throw new AssertionError("expected ProfilerEvents.isNativeEnabled() == true when -agentpath is attached");
            }
            Files.ASYNC_MUNMAP_ENABLED = false;
            final File f = new File(args[0]);
            final long fileSize = 4 * Files.PAGE_SIZE;
            try (FileOutputStream fos = new FileOutputStream(f)) {
                fos.write(new byte[(int) fileSize]);
            }
            try (Path p = new Path().of(f.getAbsolutePath())) {
                final long fd = Files.openRW(p.$());
                try {
                    // Each phase touches a fresh mapping of the same cached page, causing a minor fault.
                    for (String tag : List.of("q:42:open", "q:42:first", "q:42:reduce")) {
                        final long addr = Files.mmap(fd, Files.PAGE_SIZE, 0, Files.MAP_RW, MemoryTag.MMAP_TABLE_WRITER);
                        final long addr2 = Files.mremap(fd, addr, Files.PAGE_SIZE, 2 * Files.PAGE_SIZE, 0, Files.MAP_RW, MemoryTag.MMAP_TABLE_WRITER);
                        final String outer = ProfilerSpans.switchTo(tag);
                        try {
                            Assert.assertEquals(0, Unsafe.getByte(addr2));
                        } finally {
                            ProfilerSpans.switchTo(outer);
                            Files.munmap(addr2, 2 * Files.PAGE_SIZE, MemoryTag.MMAP_TABLE_WRITER);
                        }
                    }
                } finally {
                    Files.close(fd);
                }
            }
            final String previous = ProfilerSpans.switchTo("wal:7:10:apply");
            try {
                ProfilerEvents.emitWalTxn("trades", 7, 3, 10, 15, 1, 500, 480, 123_456L);
            } finally {
                ProfilerSpans.switchTo(previous);
            }
            ProfilerEvents.emitPartitionSplit("my trades", 1_700_000_000_000_000L, 1_700_043_200_000_000L, 1_000, 600, 400);
        }
    }

    public static final class UnsampledTaskMain {
        public static void main(String[] args) {
            final String idle = ProfilerSpans.switchTo("wal:7:10:apply");
            final String apply = ProfilerSpans.switchTo("wal:7:10:open");
            final String open = ProfilerSpans.switchTo("wal:7:10:copy");
            ProfilerEvents.emitMmap(MemoryTag.MMAP_TABLE_WRITER, 4096, 0, Files.MAP_RW, 1, 0, 100);
            ProfilerSpans.switchTo(open);
            ProfilerSpans.switchTo(apply);
            ProfilerSpans.switchTo("wal:7:11:partition");
            ProfilerSpans.switchTo(idle);

            ProfilerSpans.switchTo("q:41:open");
            ProfilerEvents.emitMmap(MemoryTag.MMAP_TABLE_READER, 4096, 0, Files.MAP_RO, 1, 0, 100);
            ProfilerEvents.emitReader(41, "trades", 7, 15, 10, 500, 1);
            ProfilerSpans.switchTo("q:42:open");
            ProfilerEvents.emitReader(42, "trades", 7, 15, 10, 500, 1);
            ProfilerSpans.switchTo(idle);
        }
    }
}
