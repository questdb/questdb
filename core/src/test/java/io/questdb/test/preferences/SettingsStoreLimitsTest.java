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

package io.questdb.test.preferences;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.preferences.SettingsStore;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;

import static io.questdb.preferences.SettingsStore.Mode.MERGE;
import static io.questdb.preferences.SettingsStore.Mode.OVERWRITE;

public class SettingsStoreLimitsTest extends AbstractCairoTest {
    private static final int UNLIMITED = Integer.MAX_VALUE;

    @Test
    public void testConcurrentMergesStopAtEntryLimit() throws Exception {
        // every writer adds its own key, retrying while its version is out of date; the limit
        // check runs under the same lock as the save, so exactly maxEntries writers succeed
        final int maxEntries = 5;
        final int writerCount = 8;
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(maxEntries, UNLIMITED)) {
                store.init();
                final CyclicBarrier start = new CyclicBarrier(writerCount);
                final SOCountDownLatch end = new SOCountDownLatch(writerCount);
                final ConcurrentHashMap<Integer, Boolean> outcomes = new ConcurrentHashMap<>();
                final ConcurrentHashMap<Integer, Throwable> errors = new ConcurrentHashMap<>();
                for (int i = 0; i < writerCount; i++) {
                    final int writer = i;
                    new Thread(() -> {
                        try (DirectUtf8Sink sink = new DirectUtf8Sink(64)) {
                            TestUtils.await(start);
                            while (true) {
                                sink.clear();
                                sink.put("{\"key").put(writer).put("\":\"value\"}");
                                try {
                                    store.save(sink, MERGE, store.getVersion());
                                    outcomes.put(writer, true);
                                    break;
                                } catch (CairoException e) {
                                    if (!e.isPreferencesOutOfDateError()) {
                                        TestUtils.assertEquals(
                                                "too many preferences [entries=6, maxEntries=5] (raise cairo.preferences.max.entries)",
                                                e.getFlyweightMessage()
                                        );
                                        outcomes.put(writer, false);
                                        break;
                                    }
                                }
                            }
                        } catch (Throwable th) {
                            errors.put(writer, th);
                        } finally {
                            end.countDown();
                        }
                    }).start();
                }
                end.await();

                for (Map.Entry<Integer, Throwable> error : errors.entrySet()) {
                    throw new AssertionError("writer " + error.getKey() + " failed", error.getValue());
                }
                Assert.assertEquals(writerCount, outcomes.size());
                Assert.assertEquals(maxEntries, store.getVersion());

                final Utf8StringSink exported = new Utf8StringSink();
                store.exportPreferences(exported);
                int savedCount = 0;
                for (int writer = 0; writer < writerCount; writer++) {
                    final boolean isSaved = outcomes.get(writer);
                    Assert.assertEquals("writer " + writer, isSaved, exported.toString().contains("\"key" + writer + "\":\"value\""));
                    savedCount += isSaved ? 1 : 0;
                }
                Assert.assertEquals(maxEntries, savedCount);
            }
        });
    }

    @Test
    public void testLoadDropsEntriesBeyondEntryLimit() throws Exception {
        // preferences an earlier version stored beyond the limits do not load, the first maxEntries do
        final String all = "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\",\"d\":\"4\",\"e\":\"5\"}";
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(UNLIMITED, UNLIMITED)) {
                store.init();
                save(store, all, OVERWRITE, 0);
            }

            final LogCapture capture = new LogCapture();
            capture.start();
            try (SettingsStore store = newStore(3, UNLIMITED)) {
                store.init();
                assertPreferences(store, 1, "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\"}");
                capture.waitFor("could not load all preferences, they exceed the limits, the next save deletes the rest"
                        + " [loaded=3, dropped=2, maxEntries=3, maxSize=2147483647]");
            } finally {
                capture.stop();
            }

            // the dropped preferences stay on disk until the next save
            try (SettingsStore store = newStore(UNLIMITED, UNLIMITED)) {
                store.init();
                assertPreferences(store, 1, all);
            }

            try (SettingsStore store = newStore(3, UNLIMITED)) {
                store.init();
                save(store, "{\"a\":\"11\"}", MERGE, 1);
                assertPreferences(store, 2, "{\"a\":\"11\",\"b\":\"2\",\"c\":\"3\"}");
            }
            try (SettingsStore store = newStore(UNLIMITED, UNLIMITED)) {
                store.init();
                assertPreferences(store, 2, "{\"a\":\"11\",\"b\":\"2\",\"c\":\"3\"}");
            }
        });
    }

    @Test
    public void testLoadSkipsEntriesBeyondSizeLimit() throws Exception {
        // an entry that does not fit is skipped, and the entries after it still load
        final String kept = "{\"a\":\"1\",\"c\":\"3\"}";
        final String longKey = "k".repeat(100);
        final String longValue = "v".repeat(100);
        final String all = "{\"a\":\"1\",\"b\":\"22\",\"" + longKey + "\":\"2\",\"d\":\"" + longValue + "\",\"c\":\"3\"}";
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(UNLIMITED, UNLIMITED)) {
                store.init();
                save(store, all, OVERWRITE, 0);
            }

            final int maxSize = utf8Length(kept);
            final LogCapture capture = new LogCapture();
            capture.start();
            try (SettingsStore store = newStore(UNLIMITED, maxSize)) {
                store.init();
                assertPreferences(store, 1, kept);
                capture.waitFor("could not load all preferences, they exceed the limits, the next save deletes the rest"
                        + " [loaded=2, dropped=3, maxEntries=2147483647, maxSize=" + maxSize + ']');
            } finally {
                capture.stop();
            }

            // preferences within the limits load whole, and saving them keeps them whole
            try (SettingsStore store = newStore(2, maxSize)) {
                store.init();
                save(store, "{\"c\":\"4\"}", MERGE, 1);
                assertPreferences(store, 2, "{\"a\":\"1\",\"c\":\"4\"}");
            }
            try (SettingsStore store = newStore(2, maxSize)) {
                store.init();
                assertPreferences(store, 2, "{\"a\":\"1\",\"c\":\"4\"}");
            }
        });
    }

    @Test
    public void testMergeEntryLimit() throws Exception {
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(3, UNLIMITED)) {
                store.init();
                save(store, "{\"a\":\"1\",\"b\":\"2\"}", MERGE, 0);
                save(store, "{\"c\":\"3\"}", MERGE, 1);
                assertPreferences(store, 2, "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\"}");

                assertRejected(store, "{\"d\":\"4\"}", MERGE, 2, "too many preferences [entries=4, maxEntries=3] (raise cairo.preferences.max.entries)");
                // keys that the preferences hold already do not add entries
                assertRejected(store, "{\"a\":\"11\",\"d\":\"4\"}", MERGE, 2, "too many preferences [entries=4, maxEntries=3] (raise cairo.preferences.max.entries)");
                save(store, "{\"a\":\"11\",\"c\":\"33\"}", MERGE, 2);
                assertPreferences(store, 3, "{\"a\":\"11\",\"b\":\"2\",\"c\":\"33\"}");
            }
        });
    }

    @Test
    public void testMergeSizeLimit() throws Exception {
        final String atLimit = "{\"a\":\"1\",\"b\":\"22\"}";
        final int maxSize = utf8Length(atLimit);
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(UNLIMITED, maxSize)) {
                store.init();
                save(store, "{\"a\":\"1\"}", MERGE, 0);
                save(store, "{\"b\":\"22\"}", MERGE, 1);
                assertPreferences(store, 2, atLimit);

                // a new entry
                assertRejected(store, "{\"c\":\"\"}", MERGE, 2,
                        "preferences are too large [size=" + utf8Length("{\"a\":\"1\",\"b\":\"22\",\"c\":\"\"}") + ", maxSize=" + maxSize + "] (raise cairo.preferences.max.size)");
                // a longer value
                assertRejected(store, "{\"a\":\"11\"}", MERGE, 2,
                        "preferences are too large [size=" + (maxSize + 1) + ", maxSize=" + maxSize + "] (raise cairo.preferences.max.size)");

                // a shorter value makes room for a longer one
                save(store, "{\"a\":\"11\",\"b\":\"2\"}", MERGE, 2);
                assertPreferences(store, 3, "{\"a\":\"11\",\"b\":\"2\"}");
            }
        });
    }

    @Test
    public void testMergeSizeLimitAfterReload() throws Exception {
        final String atLimit = "{\"a\":\"1\",\"b\":\"22\"}";
        final int maxSize = utf8Length(atLimit);
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(UNLIMITED, maxSize)) {
                store.init();
                save(store, atLimit, OVERWRITE, 0);
            }

            // reloading from disk must restore keyValueSize for subsequent MERGE checks
            try (SettingsStore store = newStore(UNLIMITED, maxSize)) {
                store.init();
                assertPreferences(store, 1, atLimit);
                assertRejected(store, "{\"c\":\"\"}", MERGE, 1,
                        "preferences are too large [size=" + utf8Length("{\"a\":\"1\",\"b\":\"22\",\"c\":\"\"}") + ", maxSize=" + maxSize + "] (raise cairo.preferences.max.size)");
                assertRejected(store, "{\"a\":\"11\"}", MERGE, 1,
                        "preferences are too large [size=" + (maxSize + 1) + ", maxSize=" + maxSize + "] (raise cairo.preferences.max.size)");

                save(store, "{\"a\":\"11\",\"b\":\"2\"}", MERGE, 1);
                assertPreferences(store, 2, "{\"a\":\"11\",\"b\":\"2\"}");
            }

            // multi-byte UTF-8 size must also survive reload for subsequent MERGE checks
            final String utf8AtLimit = "{\"név\":\"é\"}";
            final int utf8MaxSize = utf8Length(utf8AtLimit);
            try (SettingsStore store = newStore(UNLIMITED, utf8MaxSize)) {
                store.init();
                save(store, utf8AtLimit, OVERWRITE, 2);
            }
            try (SettingsStore store = newStore(UNLIMITED, utf8MaxSize)) {
                store.init();
                assertPreferences(store, 3, utf8AtLimit);
                // "é" (2B) -> "金" (3B): +1 UTF-8 byte with equal UTF-16 length
                assertRejected(store, "{\"név\":\"金\"}", MERGE, 3,
                        "preferences are too large [size=" + (utf8MaxSize + 1) + ", maxSize=" + utf8MaxSize + "] (raise cairo.preferences.max.size)");
            }
        });
    }

    @Test
    public void testOverwriteEntryLimit() throws Exception {
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(3, UNLIMITED)) {
                store.init();
                save(store, "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\"}", OVERWRITE, 0);
                assertPreferences(store, 1, "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\"}");

                assertRejected(store, "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\",\"d\":\"4\"}", OVERWRITE, 1,
                        "too many preferences [entries=4, maxEntries=3] (raise cairo.preferences.max.entries)");
                // a key repeated in the request is a single entry
                save(store, "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\",\"c\":\"4\"}", OVERWRITE, 1);
                assertPreferences(store, 2, "{\"a\":\"1\",\"b\":\"2\",\"c\":\"4\"}");
                // overwriting drops the entries the request does not have
                save(store, "{\"d\":\"4\"}", OVERWRITE, 2);
                assertPreferences(store, 3, "{\"d\":\"4\"}");
            }
        });
    }

    @Test
    public void testOverwriteSizeLimit() throws Exception {
        final String atLimit = "{\"instance_name\":\"dev\",\"instance_type\":\"development\"}";
        final int maxSize = utf8Length(atLimit);
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(UNLIMITED, maxSize)) {
                store.init();
                save(store, atLimit, OVERWRITE, 0);
                assertPreferences(store, 1, atLimit);

                assertRejected(store, "{\"instance_name\":\"dev1\",\"instance_type\":\"development\"}", OVERWRITE, 1,
                        "preferences are too large [size=" + (maxSize + 1) + ", maxSize=" + maxSize + "] (raise cairo.preferences.max.size)");
                save(store, "{\"instance_name\":\"de\"}", OVERWRITE, 1);
                assertPreferences(store, 2, "{\"instance_name\":\"de\"}");
            }
        });
    }

    @Test
    public void testPersistToPreservesDroppedEntriesUntilNextSave() throws Exception {
        final String all = "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\",\"d\":\"4\"}";
        final FilesFacade failingCopyFf = new TestFilesFacadeImpl() {
            @Override
            public int copy(LPSZ from, LPSZ to) {
                return -1;
            }
        };
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(UNLIMITED, UNLIMITED)) {
                store.init();
                save(store, all, OVERWRITE, 0);
            }

            // a clean reload within the limits logs no warning and persists via BlockFileWriter, not ff.copy
            final String cleanReloadRoot = temp.newFolder("checkpoint_clean_reload").getAbsolutePath();
            final LogCapture capture = new LogCapture();
            capture.start();
            try (
                    SettingsStore store = newStore(UNLIMITED, UNLIMITED);
                    Path dstPath = new Path()
            ) {
                store.init();
                assertPreferences(store, 1, all);
                capture.drain();
                capture.assertNotLogged("could not load all preferences");

                dstPath.of(cleanReloadRoot).concat(SettingsStore.PREFERENCES_FILE_NAME).$();
                store.persistTo(dstPath.$(), failingCopyFf, CommitMode.NOSYNC);
            } finally {
                capture.stop();
            }
            try (SettingsStore restored = new SettingsStore(newConfiguration(cleanReloadRoot, UNLIMITED, UNLIMITED))) {
                restored.init();
                assertPreferences(restored, 1, all);
            }

            final String checkpointRoot = temp.newFolder("checkpoint_before_save").getAbsolutePath();
            final String afterSaveRoot = temp.newFolder("checkpoint_after_save").getAbsolutePath();
            try (
                    SettingsStore store = newStore(2, UNLIMITED);
                    Path dstPath = new Path()
            ) {
                store.init();
                assertPreferences(store, 1, "{\"a\":\"1\",\"b\":\"2\"}");

                // before any save, persistTo copies the untouched on-disk file so dropped entries survive
                dstPath.of(checkpointRoot).concat(SettingsStore.PREFERENCES_FILE_NAME).$();
                store.persistTo(dstPath.$(), configuration.getFilesFacade(), CommitMode.NOSYNC);

                try {
                    store.persistTo(dstPath.$(), failingCopyFf, CommitMode.NOSYNC);
                    Assert.fail("expected persistTo to fail when copy fails");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "could not copy preferences store");
                }

                // once a save rewrites the store, persistTo writes the saved subset without copying the file
                save(store, "{\"a\":\"11\"}", MERGE, 1);
                dstPath.of(afterSaveRoot).concat(SettingsStore.PREFERENCES_FILE_NAME).$();
                store.persistTo(dstPath.$(), failingCopyFf, CommitMode.NOSYNC);
            }

            try (SettingsStore restored = new SettingsStore(newConfiguration(checkpointRoot, UNLIMITED, UNLIMITED))) {
                restored.init();
                assertPreferences(restored, 1, all);
            }
            try (SettingsStore restored = new SettingsStore(newConfiguration(afterSaveRoot, UNLIMITED, UNLIMITED))) {
                restored.init();
                assertPreferences(restored, 2, "{\"a\":\"11\",\"b\":\"2\"}");
            }
        });
    }

    @Test
    public void testRejectedSaveChangesNothing() throws Exception {
        assertMemoryLeak(() -> {
            final int[] listenerCalls = {0};
            try (SettingsStore store = newStore(2, UNLIMITED)) {
                store.init();
                store.registerListener(preferences -> listenerCalls[0]++);
                save(store, "{\"a\":\"1\",\"b\":\"2\"}", OVERWRITE, 0);
                Assert.assertEquals(2, listenerCalls[0]);

                assertRejected(store, "{\"c\":\"3\"}", MERGE, 1, "too many preferences [entries=3, maxEntries=2] (raise cairo.preferences.max.entries)");
                assertRejected(store, "{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\"}", OVERWRITE, 1, "too many preferences [entries=3, maxEntries=2] (raise cairo.preferences.max.entries)");
                Assert.assertEquals(2, listenerCalls[0]);
            }
            // nor did the rejected saves reach the disk
            try (SettingsStore store = newStore(2, UNLIMITED)) {
                store.init();
                assertPreferences(store, 1, "{\"a\":\"1\",\"b\":\"2\"}");
            }
        });
    }

    @Test
    public void testSizeCountsStoredDocument() throws Exception {
        // the size is that of the preferences as the store returns them: it keeps a value's JSON
        // escapes as they are, and quotes an unquoted value
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(UNLIMITED, utf8Length("{\"a\":\"1\"}") - 1)) {
                store.init();
                assertRejected(store, "{\"a\":1}", OVERWRITE, 0, "preferences are too large [size=9, maxSize=8] (raise cairo.preferences.max.size)");
            }
            try (SettingsStore store = newStore(UNLIMITED, utf8Length("{\"a\":\"1\"}"))) {
                store.init();
                save(store, "{\"a\":1}", OVERWRITE, 0);
                assertPreferences(store, 1, "{\"a\":\"1\"}");
            }

            final String escaped = "{\"a\":\"x\\\"y\\\\z\\u0041\"}";
            try (SettingsStore store = newStore(UNLIMITED, utf8Length(escaped) - 1)) {
                store.init();
                assertRejected(store, escaped, OVERWRITE, 1,
                        "preferences are too large [size=" + utf8Length(escaped) + ", maxSize=" + (utf8Length(escaped) - 1) + "] (raise cairo.preferences.max.size)");
            }
            try (SettingsStore store = newStore(UNLIMITED, utf8Length(escaped))) {
                store.init();
                save(store, escaped, OVERWRITE, 1);
                assertPreferences(store, 2, escaped);
            }
        });
    }

    @Test
    public void testSizeCountsUtf8Bytes() throws Exception {
        // 2, 3 and 4 byte UTF-8 characters in keys and values
        final String preferences = "{\"név\":\"é\",\"金\":\"金融\",\"emoji\":\"\uD83D\uDE02❤️\"}";
        final int size = utf8Length(preferences);
        assertMemoryLeak(() -> {
            try (SettingsStore store = newStore(UNLIMITED, size - 1)) {
                store.init();
                assertRejected(store, preferences, OVERWRITE, 0,
                        "preferences are too large [size=" + size + ", maxSize=" + (size - 1) + "] (raise cairo.preferences.max.size)");
            }
            try (SettingsStore store = newStore(UNLIMITED, size)) {
                store.init();
                save(store, preferences, OVERWRITE, 0);
                assertPreferences(store, 1, preferences);

                // MERGE counts existing stored UTF-8 bytes and in-place value deltas in bytes, not UTF-16 chars
                assertRejected(store, "{\"a\":\"1\"}", MERGE, 1,
                        "preferences are too large [size=" + (size + 8) + ", maxSize=" + size + "] (raise cairo.preferences.max.size)");
                // "é" (1 char, 2B) -> "金" (1 char, 3B): +1 UTF-8 byte with equal UTF-16 length
                assertRejected(store, "{\"név\":\"金\"}", MERGE, 1,
                        "preferences are too large [size=" + (size + 1) + ", maxSize=" + size + "] (raise cairo.preferences.max.size)");
                // "金融" (2 chars, 6B) -> "12345" (5 chars, 5B): -1 UTF-8 byte despite longer UTF-16 length
                save(store, "{\"金\":\"12345\"}", MERGE, 1);
                assertPreferences(store, 2, "{\"név\":\"é\",\"金\":\"12345\",\"emoji\":\"\uD83D\uDE02❤️\"}");
                // the 1 freed byte lets "é" (2B) grow to "金" (3B), reaching maxSize exactly
                save(store, "{\"név\":\"金\"}", MERGE, 2);
                assertPreferences(store, 3, "{\"név\":\"金\",\"金\":\"12345\",\"emoji\":\"\uD83D\uDE02❤️\"}");
                assertRejected(store, "{\"név\":\"金a\"}", MERGE, 3,
                        "preferences are too large [size=" + (size + 1) + ", maxSize=" + size + "] (raise cairo.preferences.max.size)");
            }
            // and they count by their size at load too
            try (SettingsStore store = newStore(UNLIMITED, size - 1)) {
                store.init();
                assertPreferences(store, 3, "{\"név\":\"金\",\"金\":\"12345\"}");
            }
        });
    }

    @Test
    public void testSmallestLimits() throws Exception {
        assertMemoryLeak(() -> {
            // they hold only the empty preferences
            try (SettingsStore store = newStore(0, 2)) {
                store.init();
                save(store, "{}", OVERWRITE, 0);
                save(store, "{}", MERGE, 1);
                assertPreferences(store, 2, "{}");
                assertRejected(store, "{\"\":\"\"}", MERGE, 2, "too many preferences [entries=1, maxEntries=0] (raise cairo.preferences.max.entries)");
            }
            try (SettingsStore store = newStore(1, 2)) {
                store.init();
                assertRejected(store, "{\"\":\"\"}", OVERWRITE, 2, "preferences are too large [size=7, maxSize=2] (raise cairo.preferences.max.size)");
            }
            // an empty key and value make the smallest entry
            try (SettingsStore store = newStore(1, 7)) {
                store.init();
                save(store, "{\"\":\"\"}", OVERWRITE, 2);
                assertPreferences(store, 3, "{\"\":\"\"}");
                assertRejected(store, "{\"\":\"a\"}", OVERWRITE, 3, "preferences are too large [size=8, maxSize=7] (raise cairo.preferences.max.size)");
            }
        });
    }

    private static void assertPreferences(SettingsStore store, long expectedVersion, String expectedPreferences) {
        Assert.assertEquals(expectedVersion, store.getVersion());
        final Utf8StringSink sink = new Utf8StringSink();
        store.exportPreferences(sink);
        TestUtils.assertEquals("\"preferences\":" + expectedPreferences, sink);
    }

    private static void assertRejected(SettingsStore store, String preferences, SettingsStore.Mode mode, long version, String expectedMessage) {
        final Utf8StringSink before = new Utf8StringSink();
        store.exportPreferences(before);
        try (DirectUtf8Sink sink = new DirectUtf8Sink(preferences.length() * 4L)) {
            sink.put(preferences);
            store.save(sink, mode, version);
            Assert.fail("expected the save to be rejected: " + preferences);
        } catch (CairoException e) {
            TestUtils.assertEquals(expectedMessage, e.getFlyweightMessage());
        }
        // a rejected save leaves the preferences and their version as they were
        Assert.assertEquals(version, store.getVersion());
        final Utf8StringSink after = new Utf8StringSink();
        store.exportPreferences(after);
        TestUtils.assertEquals(before, after);
    }

    private static CairoConfiguration newConfiguration(int maxEntries, int maxSize) {
        return newConfiguration(null, maxEntries, maxSize);
    }

    private static CairoConfiguration newConfiguration(String dbRoot, int maxEntries, int maxSize) {
        return new CairoConfigurationWrapper(configuration) {
            @Override
            public String getDbRoot() {
                return dbRoot != null ? dbRoot : super.getDbRoot();
            }

            @Override
            public int getPreferencesMaxEntries() {
                return maxEntries;
            }

            @Override
            public int getPreferencesMaxSize() {
                return maxSize;
            }
        };
    }

    private static SettingsStore newStore(int maxEntries, int maxSize) {
        return new SettingsStore(newConfiguration(maxEntries, maxSize));
    }

    private static void save(SettingsStore store, String preferences, SettingsStore.Mode mode, long version) {
        try (DirectUtf8Sink sink = new DirectUtf8Sink(preferences.length() * 4L)) {
            sink.put(preferences);
            store.save(sink, mode, version);
        }
    }

    // the size of the preferences, the independent oracle for the size the store computes
    private static int utf8Length(String preferences) {
        return preferences.getBytes(StandardCharsets.UTF_8).length;
    }
}
