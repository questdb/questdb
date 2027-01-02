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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.join.JsonUnnestSource;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.json.SimdJsonParser;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.LimitedMemoryTracker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

/**
 * JsonUnnestSource.init() and count() return no element without a native parse or memory reservation
 * when a document has no array elements: after an optional single leading UTF-8 BOM and JSON whitespace,
 * the document ends, does not begin with '[', or opens with '[' followed only by JSON whitespace (and
 * optional ']'). Every other document goes to simdjson.
 */
public class JsonUnnestSourceTest extends AbstractCairoTest {

    @Test
    public void testCountOnlyMatchesInitAndDeflatesBuffers() throws Exception {
        assertMemoryLeak(() -> {
            final DocumentFunction document = new DocumentFunction();
            final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            try (
                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document);
                    JsonUnnestSource full = newSource(document)
            ) {
                // Count-only allocates no native memory up front.
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore - 32);

                final StringBuilder large = new StringBuilder("[");
                for (int i = 0; i < 1_000; i++) {
                    if (i > 0) {
                        large.append(',');
                    }
                    large.append("{\"v\":").append(i).append('}');
                }
                large.append(']');

                final String[] docs = {
                        "", "[]", " \t[\n] ", "[1, 2]", "\uFEFF[4, 5, 6]",
                        "[null, {\"v\": 1}, {\"v\": 2}]", "{}", "not json", "[1, 2", large.toString()
                };
                for (String doc : docs) {
                    document.value = new Utf8String(doc);
                    final int expected = full.init(null);
                    final long parsesBefore = countOnly.getNativeParseCount();
                    final int actual = countOnly.count(null);
                    Assert.assertEquals(doc, expected, actual);
                    if (doc.equals(large.toString())) {
                        // Count-only parses a >16-element array in a single pass without bulk extraction.
                        Assert.assertEquals(parsesBefore + 1, countOnly.getNativeParseCount());
                    }
                }

                // clear() releases all runtime buffers on both sources, and both remain reusable.
                countOnly.clear();
                full.clear();
                Assert.assertEquals(defBefore + 32, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT));
                Assert.assertEquals(sinkBefore + 32, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));

                document.value = new Utf8String("[10, 20, 30]");
                Assert.assertEquals(3, countOnly.count(null));
                Assert.assertEquals(3, full.init(null));
                Assert.assertEquals(30, full.getInt(0, 2));
            }
        });
    }

    @Test
    public void testMemoryTrackerChargesAndReleasesAllBuffers() throws Exception {
        assertMemoryLeak(() -> {
            final DocumentFunction document = new DocumentFunction();
            final StringBuilder large = new StringBuilder("[");
            for (int i = 0; i < 10_000; i++) {
                if (i > 0) {
                    large.append(',');
                }
                large.append("{\"v\":").append(i).append('}');
            }
            large.append(']');
            document.value = new Utf8String(large.toString());

            try (
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(Long.MAX_VALUE);
                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document);
                    JsonUnnestSource full = newSource(document)
            ) {
                // Count-only path charges parser + jsonSink and releases to 0 on clear().
                countOnly.setMemoryTracker(tracker);
                Assert.assertEquals(10_000, countOnly.count(null));
                Assert.assertTrue(tracker.getUsed() > large.length() * 5L);
                countOnly.clear();
                Assert.assertEquals(0, tracker.getUsed());

                // Full extraction path charges bulkResultsPtr + stringBuf + parser + jsonSink.
                full.setMemoryTracker(tracker);
                Assert.assertEquals(10_000, full.init(null));
                Assert.assertEquals(9_999, full.getInt(0, 9_999));
                Assert.assertTrue(tracker.getUsed() > 10_000L * 24L + large.length() * 5L);
                full.clear();
                Assert.assertEquals(0, tracker.getUsed());

                // Tight limit blocks both countOnly and full and still releases to 0 on clear().
                tracker.setLimit(64 * 1024);
                countOnly.setMemoryTracker(tracker);
                try {
                    countOnly.count(null);
                    Assert.fail("expected query memory limit exceeded");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    countOnly.clear();
                }
                Assert.assertEquals(0, tracker.getUsed());

                full.setMemoryTracker(tracker);
                try {
                    full.init(null);
                    Assert.fail("expected query memory limit exceeded");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    full.clear();
                }
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testMemoryTrackerDoesNotChargeSimdJsonResult() throws Exception {
        assertMemoryLeak(() -> {
            final DocumentFunction document = new DocumentFunction();
            final String payload = "[1,2]";
            try (
                    DirectUtf8Sink paddedJson = new DirectUtf8Sink(payload.length() + SimdJsonParser.SIMDJSON_PADDING);
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(Long.MAX_VALUE);
                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document);
                    JsonUnnestSource full = newSource(document)
            ) {
                paddedJson.put(payload);
                Assert.assertTrue(paddedJson.tailPadding() >= SimdJsonParser.SIMDJSON_PADDING);
                document.value = paddedJson;

                final long expectedParserBytes = 5L * paddedJson.size() + SimdJsonParser.SIMDJSON_PADDING;
                final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);

                // Count-only over pre-padded JSON allocates only parser (tracked) and the fixed
                // 16-byte SimdJsonResult struct (global counter only). An exact parser budget must
                // succeed without SimdJsonResult charging 16 bytes to the per-query tracker.
                tracker.setLimit(expectedParserBytes);
                countOnly.setMemoryTracker(tracker);
                Assert.assertEquals(2, countOnly.count(null));
                Assert.assertEquals(expectedParserBytes, tracker.getUsed());
                Assert.assertEquals(16, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                countOnly.clear();
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);

                // Full extraction charges parser + stringBuf + bulkResultsPtr (16 * 24 B) to the
                // tracker, while SimdJsonResult's 16 B stays on global NATIVE_DEFAULT and still
                // deflates on clear().
                final long initialBulkResultsBytes = 16L * 24L;
                final long expectedFullTracked = expectedParserBytes
                        + JsonUnnestSource.DEFAULT_MAX_JSON_UNNEST_VALUE_SIZE
                        + initialBulkResultsBytes;
                tracker.setLimit(expectedFullTracked);
                full.setMemoryTracker(tracker);
                Assert.assertEquals(2, full.init(null));
                Assert.assertEquals(2, full.getInt(0, 1));
                Assert.assertEquals(expectedFullTracked, tracker.getUsed());
                Assert.assertEquals(initialBulkResultsBytes + 16, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
                full.clear();
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
            }
        });
    }

    @Test
    public void testDocumentsThatNeedNativeParseGoToSimdjson() throws Exception {
        assertMemoryLeak(() -> {
            final DocumentFunction document = new DocumentFunction();
            try (
                    JsonUnnestSource source = newSource(document);
                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document)
            ) {
                long parseCount = 0;
                long countOnlyParses = 0;
                // JSON whitespace around the elements, including crossing the 6-byte inlined prefix boundary
                final String[][] validArrays = {
                        {"[1, 2]", "2", "1", "2"},
                        {" \t\n\r[ \t\n\r3 \t\n\r] \t\n\r", "1", "0", "3"},
                        {"      [7]", "1", "0", "7"},
                        {"[     8]", "1", "0", "8"},
                        {"[      9]", "1", "0", "9"},
                        // single leading UTF-8 BOM is stripped by simdjson before JSON whitespace
                        {"\uFEFF[4, 5, 6]", "3", "2", "6"},
                        {"\uFEFF \t\n\r[4, 5, 6]", "3", "2", "6"},
                        {"\uFEFF   [11]", "1", "0", "11"}
                };
                for (String[] tc : validArrays) {
                    final String doc = tc[0];
                    final int expectedLen = Integer.parseInt(tc[1]);
                    final int checkIdx = Integer.parseInt(tc[2]);
                    final int expectedVal = Integer.parseInt(tc[3]);
                    Assert.assertEquals(doc, expectedLen, init(source, document, doc));
                    Assert.assertEquals(doc, ++parseCount, source.getNativeParseCount());
                    Assert.assertEquals(doc, expectedVal, source.getInt(0, checkIdx));
                    Assert.assertEquals(doc, expectedLen, countOnly.count(null));
                    Assert.assertEquals(doc, ++countOnlyParses, countOnly.getNativeParseCount());
                }
                // JSON counts no other character as whitespace inside an open array
                final String[] notWhitespace = {"\u000b", "\f", "\u00a0", "\u0000", "\u2028", "x"};
                for (String c : notWhitespace) {
                    init(source, document, "[" + c + "]");
                    Assert.assertEquals(++parseCount, source.getNativeParseCount());
                    countOnly.count(null);
                    Assert.assertEquals(++countOnlyParses, countOnly.getNativeParseCount());
                }
                // Truncated non-empty array still goes to simdjson and yields 0 elements
                Assert.assertEquals(0, init(source, document, "[1, 2"));
                Assert.assertEquals(++parseCount, source.getNativeParseCount());
                Assert.assertEquals(0, countOnly.count(null));
                Assert.assertEquals(++countOnlyParses, countOnly.getNativeParseCount());
                // more elements than the results buffer holds parse twice, the second time into a larger buffer
                final StringBuilder sb = new StringBuilder("[");
                for (int i = 0; i < 40; i++) {
                    sb.append(i == 0 ? "" : ",").append(i);
                }
                Assert.assertEquals(40, init(source, document, sb.append(']').toString()));
                parseCount += 2;
                Assert.assertEquals(parseCount, source.getNativeParseCount());
                Assert.assertEquals(39, source.getInt(0, 39));
            }
        });
    }

    @Test
    public void testDocumentsWithNoArrayElementsNeedNoParse() throws Exception {
        assertMemoryLeak(() -> {
            final DocumentFunction document = new DocumentFunction();
            try (
                    JsonUnnestSource source = newSource(document);
                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document)
            ) {
                // simdjson returns 0 elements for empty arrays (whatever follows ']'), unclosed '[',
                // non-array JSON values, BOM-prefixed empty arrays/non-arrays, whitespace before BOM,
                // double BOM, and non-JSON leading characters.
                final String[] noElements = {
                        "[]",
                        "[ ]",
                        " \t\n\r[ \t\n\r] \t\n\r",
                        "[" + " ".repeat(1_000) + "]",
                        "     []",
                        "      []",
                        "[     ]",
                        "[      ]",
                        "[]x",
                        "[] [1, 2]",
                        "[][1]",
                        "[]]",
                        "[]]]]",
                        "[],1]",
                        "[] \"open string",
                        "[]\uD83D\uDE00",
                        "[]" + "[".repeat(10_000),
                        "[]" + "1".repeat(10_000),
                        "[",
                        "[ ",
                        "[     ",
                        "[      ",
                        "]",
                        " ",
                        "   ",
                        "      ",
                        "       ",
                        "{}",
                        "{\"v\": 1}",
                        " \t\n\r{\"v\": 1} ",
                        "     {}",
                        "      {}",
                        "null",
                        "true",
                        "false",
                        "1",
                        "\"[]\"",
                        "not json",
                        "\uFEFF",
                        "\uFEFF   ",
                        "\uFEFF[",
                        "\uFEFF[]",
                        "\uFEFF \t\n\r[ \t\n\r] \t\n\r",
                        "\uFEFF   []",
                        "\uFEFF{}",
                        "\uFEFF{\"v\": 1}",
                        "\uFEFF   {}",
                        // whitespace before BOM or duplicate BOM is rejected by simdjson (not stripped)
                        " \uFEFF[1, 2]",
                        "\uFEFF\uFEFF[1, 2]",
                        // non-JSON whitespace before '[' is rejected by simdjson
                        "\u000b[]",
                        "\f[]",
                        "\u00a0[]",
                        "\u0000[]",
                        "\u2028[]",
                        "x[]",
                        "\u000b[1, 2]",
                        "\f[1, 2]",
                        "\u00a0[1, 2]",
                        "\u0000[1, 2]",
                        "\u2028[1, 2]"
                };
                for (String doc : noElements) {
                    // a document with elements first, so that the skipped doc has to reset the source
                    Assert.assertEquals(1, init(source, document, "[7]"));
                    Assert.assertEquals(7, source.getInt(0, 0));
                    final long parseCount = source.getNativeParseCount();
                    final long countOnlyParses = countOnly.getNativeParseCount();
                    Assert.assertEquals(doc, 0, init(source, document, doc));
                    Assert.assertEquals(doc, parseCount, source.getNativeParseCount());
                    Assert.assertEquals(doc, Numbers.INT_NULL, source.getInt(0, 0));
                    Assert.assertEquals(doc, 0, countOnly.count(null));
                    Assert.assertEquals(doc, countOnlyParses, countOnly.getNativeParseCount());
                }
                // Raw truncated UTF-8 BOM bytes (0xEF 0xBB '[') must not skip as BOM and must not parse
                try (DirectUtf8Sink rawTruncatedBom = new DirectUtf8Sink(16)) {
                    rawTruncatedBom.put((byte) 0xEF);
                    rawTruncatedBom.put((byte) 0xBB);
                    rawTruncatedBom.put('[');
                    rawTruncatedBom.put('1');
                    rawTruncatedBom.put(']');
                    document.value = rawTruncatedBom;
                    final long parseCount = source.getNativeParseCount();
                    final long countOnlyParses = countOnly.getNativeParseCount();
                    Assert.assertEquals(0, source.init(null));
                    Assert.assertEquals(parseCount, source.getNativeParseCount());
                    Assert.assertEquals(0, countOnly.count(null));
                    Assert.assertEquals(countOnlyParses, countOnly.getNativeParseCount());
                }
                // NULL and an empty document take no parse either
                final long parseCount = source.getNativeParseCount();
                final long countOnlyParses = countOnly.getNativeParseCount();
                document.value = null;
                Assert.assertEquals(0, source.init(null));
                Assert.assertEquals(0, countOnly.count(null));
                Assert.assertEquals(0, init(source, document, ""));
                Assert.assertEquals(0, countOnly.count(null));
                Assert.assertEquals(parseCount, source.getNativeParseCount());
                Assert.assertEquals(countOnlyParses, countOnly.getNativeParseCount());
            }
        });
    }

    @Test
    public void testLargeNonArrayObjectSkipsNativeParseAndMemoryTracker() throws Exception {
        assertMemoryLeak(() -> {
            final int payloadSize = 1024 * 1024;
            final StringBuilder obj = new StringBuilder(payloadSize);
            obj.append("{\"k\":\"");
            for (int i = 0, n = payloadSize - 8; i < n; i++) {
                obj.append('a');
            }
            obj.append("\"}");

            final DocumentFunction document = new DocumentFunction();
            try (
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(64 * 1024L);
                    DirectUtf8Sink paddedObj = new DirectUtf8Sink(obj.length() + SimdJsonParser.SIMDJSON_PADDING);
                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document);
                    JsonUnnestSource full = newSource(document)
            ) {
                paddedObj.put(obj);
                countOnly.setMemoryTracker(tracker);
                full.setMemoryTracker(tracker);

                // Both unpadded Utf8String and padded DirectUtf8Sequence 1 MiB objects must skip
                // simdjson and reserve 0 bytes under a 64 KiB budget (far below 5 * 1 MiB + 64).
                for (Utf8Sequence seq : new Utf8Sequence[]{new Utf8String(obj.toString()), paddedObj}) {
                    document.value = seq;
                    Assert.assertEquals(0, countOnly.count(null));
                    Assert.assertEquals(0, countOnly.getNativeParseCount());
                    Assert.assertEquals(0, tracker.getUsed());

                    Assert.assertEquals(0, full.init(null));
                    Assert.assertEquals(0, full.getNativeParseCount());
                    Assert.assertEquals(0, tracker.getUsed());
                }

                // Out-of-line Utf8SplitString resolves from the 6-byte inlined prefix without
                // dereferencing dataLo (here dataLo points to a different buffer than prefixLo).
                try (
                        DirectUtf8Sink prefixBuf = new DirectUtf8Sink(16);
                        DirectUtf8Sink decoyDataBuf = new DirectUtf8Sink(32)
                ) {
                    prefixBuf.put("{\"k\":\"ab");
                    decoyDataBuf.put("[1,2,3,4,5,6,7,8]");
                    final Utf8SplitString split = new Utf8SplitString();
                    split.of(prefixBuf.ptr(), decoyDataBuf.ptr(), decoyDataBuf.ptr() + decoyDataBuf.size(), decoyDataBuf.size(), true);
                    document.value = split;
                    Assert.assertEquals(0, countOnly.count(null));
                    Assert.assertEquals(0, countOnly.getNativeParseCount());
                    Assert.assertEquals(0, full.init(null));
                    Assert.assertEquals(0, full.getNativeParseCount());
                    Assert.assertEquals(0, tracker.getUsed());
                }

                // A subsequent small valid array still parses normally within the 64 KiB budget.
                document.value = new Utf8String("[42]");
                Assert.assertEquals(1, countOnly.count(null));
                Assert.assertEquals(1, full.init(null));
                Assert.assertEquals(42, full.getInt(0, 0));
                countOnly.clear();
                full.clear();
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testPaddedJsonOver2GiBThrowsOverflowWithoutAllocating() throws Exception {
        assertMemoryLeak(() -> {
            final int maxPaddedInput = Integer.MAX_VALUE - SimdJsonParser.SIMDJSON_PADDING;
            final Utf8String smallArray = new Utf8String("[42]");
            final DocumentFunction document = new DocumentFunction();
            final long sinkBeforeAll = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
            final long defBeforeAll = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);

            for (boolean isTracked : new boolean[]{false, true}) {
                try (LimitedMemoryTracker tracker = isTracked ? new LimitedMemoryTracker(64 * 1024L) : null) {
                    for (boolean isWarmFirstRow : new boolean[]{false, true}) {
                        for (int overflowSize : new int[]{maxPaddedInput + 1, 2_147_483_600, Integer.MAX_VALUE}) {
                            try (
                                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document);
                                    JsonUnnestSource full = newSource(document)
                            ) {
                                if (tracker != null) {
                                    countOnly.setMemoryTracker(tracker);
                                    full.setMemoryTracker(tracker);
                                }
                                if (isWarmFirstRow) {
                                    document.value = smallArray;
                                    Assert.assertEquals(1, countOnly.count(null));
                                    Assert.assertEquals(1, full.init(null));
                                    Assert.assertEquals(42, full.getInt(0, 0));
                                }

                                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                                final long usedBefore = tracker != null ? tracker.getUsed() : 0L;
                                final long countParsesBefore = countOnly.getNativeParseCount();
                                final long fullParsesBefore = full.getNativeParseCount();

                                // Starts with "[1" so hasNoArrayElements() returns false and initPaddedJson() runs.
                                document.value = syntheticArraySequence(overflowSize);

                                try {
                                    countOnly.count(null);
                                    Assert.fail("expected buffer overflow in count() for size=" + overflowSize + ", warm=" + isWarmFirstRow);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isCritical());
                                    TestUtils.assertContains(e.getFlyweightMessage(), "buffer overflow, buffer capacity is requested to be over 2 GiB");
                                }
                                Assert.assertEquals(countParsesBefore, countOnly.getNativeParseCount());
                                Assert.assertEquals(sinkBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));
                                if (tracker != null) {
                                    Assert.assertEquals(usedBefore, tracker.getUsed());
                                }

                                try {
                                    full.init(null);
                                    Assert.fail("expected buffer overflow in init() for size=" + overflowSize + ", warm=" + isWarmFirstRow);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isCritical());
                                    TestUtils.assertContains(e.getFlyweightMessage(), "buffer overflow, buffer capacity is requested to be over 2 GiB");
                                }
                                Assert.assertEquals(fullParsesBefore, full.getNativeParseCount());
                                Assert.assertEquals(sinkBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));
                                if (tracker != null) {
                                    Assert.assertEquals(usedBefore, tracker.getUsed());
                                }

                                // Both sources remain usable after the overflow error.
                                document.value = smallArray;
                                Assert.assertEquals(1, countOnly.count(null));
                                Assert.assertEquals(1, full.init(null));
                                Assert.assertEquals(42, full.getInt(0, 0));

                                countOnly.clear();
                                full.clear();
                                if (tracker != null) {
                                    Assert.assertEquals(0L, tracker.getUsed());
                                }
                            }
                        }

                        // Exact boundary Integer.MAX_VALUE - SIMDJSON_PADDING passes the overflow check
                        // and hits the 64 KiB MemoryTracker before allocating native memory.
                        if (tracker != null) {
                            try (
                                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document);
                                    JsonUnnestSource full = newSource(document)
                            ) {
                                countOnly.setMemoryTracker(tracker);
                                full.setMemoryTracker(tracker);
                                if (isWarmFirstRow) {
                                    document.value = smallArray;
                                    Assert.assertEquals(1, countOnly.count(null));
                                    Assert.assertEquals(1, full.init(null));
                                    Assert.assertEquals(42, full.getInt(0, 0));
                                }

                                final long sinkBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                                document.value = syntheticArraySequence(maxPaddedInput);

                                try {
                                    countOnly.count(null);
                                    Assert.fail("expected query memory limit exceeded in count() at max boundary, warm=" + isWarmFirstRow);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isOutOfMemory());
                                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                                }
                                Assert.assertEquals(sinkBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));

                                try {
                                    full.init(null);
                                    Assert.fail("expected query memory limit exceeded in init() at max boundary, warm=" + isWarmFirstRow);
                                } catch (CairoException e) {
                                    Assert.assertTrue(e.isOutOfMemory());
                                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                                }
                                Assert.assertEquals(sinkBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK));

                                document.value = smallArray;
                                Assert.assertEquals(1, countOnly.count(null));
                                Assert.assertEquals(1, full.init(null));
                                Assert.assertEquals(42, full.getInt(0, 0));

                                countOnly.clear();
                                full.clear();
                                Assert.assertEquals(0L, tracker.getUsed());
                            }
                        }
                    }
                }
            }

            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK) - sinkBeforeAll);
            Assert.assertEquals(0L, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBeforeAll);
        });
    }

    @Test
    public void testReleaseOversizedBuffers() throws Exception {
        assertMemoryLeak(() -> {
            final DocumentFunction document = new DocumentFunction();
            final StringBuilder large = new StringBuilder("[");
            for (int i = 0; i < 8_000; i++) {
                if (i > 0) {
                    large.append(',');
                }
                large.append("{\"v\":").append(i).append('}');
            }
            large.append(']');
            final String largeJson = large.toString();

            final long openBefore = SimdJsonParser.getOpenCount();
            final long defBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
            try (
                    LimitedMemoryTracker tracker = new LimitedMemoryTracker(Long.MAX_VALUE);
                    DirectUtf8Sink prePaddedSmall = new DirectUtf8Sink(128);
                    JsonUnnestSource countOnly = JsonUnnestSource.newCountOnly(document);
                    JsonUnnestSource full = newSource(document)
            ) {
                prePaddedSmall.put("[7,8]");
                Assert.assertTrue(prePaddedSmall.tailPadding() >= SimdJsonParser.SIMDJSON_PADDING);

                // Count-only source: pre-padded (jsonSink == null), small slow-path (kept), oversized (deflated).
                countOnly.setMemoryTracker(tracker);
                document.value = prePaddedSmall;
                Assert.assertEquals(2, countOnly.count(null));
                countOnly.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(openBefore + 1, SimdJsonParser.getOpenCount());

                // First slow-path parse lazily constructs jsonSink and charges both parser and jsonSink to tracker.
                final String smallSlow = "[1,2,3]";
                document.value = new Utf8String(smallSlow);
                Assert.assertEquals(3, countOnly.count(null));
                final long expectedSmallParser = 5L * smallSlow.length() + SimdJsonParser.SIMDJSON_PADDING;
                final long expectedSmallJsonSink = smallSlow.length() + SimdJsonParser.SIMDJSON_PADDING;
                final long smallUsed = tracker.getUsed();
                Assert.assertEquals(expectedSmallParser + expectedSmallJsonSink, smallUsed);
                countOnly.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(smallUsed, tracker.getUsed());

                document.value = new Utf8String(largeJson);
                Assert.assertEquals(8_000, countOnly.count(null));
                Assert.assertTrue(tracker.getUsed() > 64 * 1024L);
                countOnly.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());

                // Reopening a deflated jsonSink on a non-power-of-two doc allocates exact (size + 64), not ceilPow2.
                document.value = new Utf8String(largeJson);
                Assert.assertEquals(8_000, countOnly.count(null));
                final long expectedLargeParser = 5L * largeJson.length() + SimdJsonParser.SIMDJSON_PADDING;
                final long expectedLargeJsonSink = largeJson.length() + SimdJsonParser.SIMDJSON_PADDING;
                Assert.assertEquals(expectedLargeParser + expectedLargeJsonSink, tracker.getUsed());
                countOnly.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(0, tracker.getUsed());
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());

                // Count-only remains immediately usable with the same tracker attached.
                document.value = new Utf8String("[10,20]");
                Assert.assertEquals(2, countOnly.count(null));
                Assert.assertTrue(tracker.getUsed() > 0 && tracker.getUsed() < 1024);
                countOnly.clear();
                Assert.assertEquals(0, tracker.getUsed());

                // Full source: bulkResultsPtr (8000 * 24 = 192 KiB > 64 KiB), parser, jsonSink, and stringBuf.
                full.setMemoryTracker(tracker);
                document.value = new Utf8String("[100,200]");
                Assert.assertEquals(2, full.init(null));
                Assert.assertEquals(200, full.getInt(0, 1));
                final long smallFullUsed = tracker.getUsed();
                // Above threshold keeps bulkResultsPtr, stringBuf, jsonSink, and parser warm.
                full.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(smallFullUsed, tracker.getUsed());
                // After releaseOversizedBuffers, currentElementCount is reset so stale rows are not readable.
                Assert.assertEquals(Numbers.INT_NULL, full.getInt(0, 1));

                document.value = new Utf8String(largeJson);
                Assert.assertEquals(8_000, full.init(null));
                Assert.assertEquals(7_999, full.getInt(0, 7_999));
                // Exact bulkResultsPtr capacity boundary (8000 elements * 24 B = 192,000 B):
                // bulkBytes == maxBytes keeps bulkResultsPtr while deflating the larger parser (> 450 KiB);
                // maxBytes == bulkBytes - 1 frees bulkResultsPtr alone (jsonSink 128 KiB and stringBuf 4 KiB stay).
                final long exactBulkBytes = 8_000L * 24L;
                full.releaseOversizedBuffers(exactBulkBytes);
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
                final long usedAtBulkBoundary = tracker.getUsed();
                Assert.assertTrue(usedAtBulkBoundary > exactBulkBytes);
                full.releaseOversizedBuffers(exactBulkBytes - 1L);
                Assert.assertEquals(usedAtBulkBoundary - exactBulkBytes, tracker.getUsed());
                // Dropping maxBytes to 64 KiB also frees jsonSink (128 KiB), leaving only stringBuf (4 KiB).
                full.releaseOversizedBuffers(64 * 1024L);
                Assert.assertEquals(JsonUnnestSource.DEFAULT_MAX_JSON_UNNEST_VALUE_SIZE, tracker.getUsed());
                Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());

                // Deflating with maxBytes = 1024 also closes stringBuf and drops tracker usage to 0.
                full.releaseOversizedBuffers(1024L);
                Assert.assertEquals(0, tracker.getUsed());

                // Subsequent init() re-allocates small buffers cleanly (reusing persistent jsonSink)
                // and extracts values accurately; clear() + switching tracker re-binds persistent jsonSink.
                document.value = new Utf8String("[55,66,77]");
                Assert.assertEquals(3, full.init(null));
                Assert.assertEquals(77, full.getInt(0, 2));
                Assert.assertTrue(tracker.getUsed() > 0 && tracker.getUsed() < 8 * 1024);
                full.clear();
                Assert.assertEquals(0, tracker.getUsed());

                try (LimitedMemoryTracker tracker2 = new LimitedMemoryTracker(Long.MAX_VALUE)) {
                    full.setMemoryTracker(tracker2);
                    document.value = new Utf8String("[88,99]");
                    Assert.assertEquals(2, full.init(null));
                    Assert.assertEquals(99, full.getInt(0, 1));
                    Assert.assertTrue(tracker2.getUsed() > 0);
                    Assert.assertEquals(0, tracker.getUsed());
                    full.clear();
                    Assert.assertEquals(0, tracker2.getUsed());
                }
            }
            Assert.assertEquals(openBefore, SimdJsonParser.getOpenCount());
            Assert.assertEquals(0, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT) - defBefore);
        });
    }

    @Test
    public void testGetStrNonAsciiUtf8() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final DocumentFunction document = new DocumentFunction();
            final ObjList<CharSequence> columnNames = new ObjList<>();
            columnNames.add("s");
            final IntList columnTypes = new IntList();
            columnTypes.add(ColumnType.STRING);
            try (JsonUnnestSource source = new JsonUnnestSource(
                    document,
                    columnNames,
                    columnTypes,
                    JsonUnnestSource.DEFAULT_MAX_JSON_UNNEST_VALUE_SIZE
            )) {
                document.value = new Utf8String("[{\"s\":\"caf\u00e9\"}]");
                Assert.assertEquals(1, source.init(null));
                TestUtils.assertEquals("caf\u00e9", source.getStrA(0, 0));
                TestUtils.assertEquals("caf\u00e9", source.getStrB(0, 0));
            }
        });
    }

    private static int init(JsonUnnestSource source, DocumentFunction document, String doc) {
        document.value = new Utf8String(doc);
        return source.init(null);
    }

    private static JsonUnnestSource newSource(DocumentFunction document) {
        final ObjList<CharSequence> columnNames = new ObjList<>();
        columnNames.add("v");
        final IntList columnTypes = new IntList();
        columnTypes.add(ColumnType.INT);
        return new JsonUnnestSource(
                document,
                columnNames,
                columnTypes,
                JsonUnnestSource.DEFAULT_MAX_JSON_UNNEST_VALUE_SIZE
        );
    }

    private static Utf8Sequence syntheticArraySequence(int size) {
        final String prefix = "[1,2]";
        return new Utf8Sequence() {
            @Override
            public CharSequence asAsciiCharSequence() {
                throw new UnsupportedOperationException();
            }

            @Override
            public byte byteAt(int index) {
                return index < prefix.length() ? (byte) prefix.charAt(index) : (byte) ' ';
            }

            @Override
            public boolean isAscii() {
                return true;
            }

            @Override
            public int size() {
                return size;
            }

            @Override
            public void writeTo(long addr, int lo, int hi) {
                throw new AssertionError("unexpected writeTo [lo=" + lo + ", hi=" + hi + "]");
            }
        };
    }

    // the VARCHAR expression of UNNEST, which returns the document of the test for every row
    private static class DocumentFunction extends VarcharFunction {
        private Utf8Sequence value;

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            return value;
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            return value;
        }
    }
}
