/*******************************************************************************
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

package io.questdb.test.griffin.engine.table.parquet;

import io.questdb.cairo.ParquetMetaFileWriter;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Lifecycle tests for {@link ParquetPartitionDecoder} that guard the
 * two critical invariants introduced when {@link io.questdb.cairo.ParquetMetaFileReader}
 * gained a lazy native handle:
 * <ol>
 *   <li>{@code of(...)} must release any pre-existing native handle from the
 *       embedded reader before re-init. Guarded by {@link #testOfReinitDoesNotLeak}.</li>
 *   <li>{@code destroy()} must clear the embedded reader unconditionally,
 *       not gated on the {@code owned} flag, otherwise non-owning shallow
 *       copies leak the lazy native handle. Guarded by
 *       {@link #testShallowCopyClosesReaderHandle}.</li>
 * </ol>
 */
public class ParquetPartitionDecoderTest extends AbstractCairoTest {

    // A concrete parquet footer geometry so resolveFooter has a real
    // parquet-size token to match against: derivedPqSize = offset + length +
    // PARQUET_TRAILER_SIZE. resolveFooter no longer treats Long.MAX_VALUE as a
    // "take the latest footer" sentinel, so of() must be handed the size the
    // built footer actually encodes.
    private static final int PARQUET_FOOTER_LENGTH = 256;
    private static final long PARQUET_FOOTER_OFFSET = 1024;
    // 4-byte footer length + 4-byte PAR1 magic; mirrors ParquetMetaFileReader.PARQUET_TRAILER_SIZE.
    private static final int PARQUET_TRAILER_SIZE = 8;

    @BeforeClass
    public static void loadNativeLib() {
        Os.init();
    }

    @Test
    public void testOfReinitDoesNotLeak() throws Exception {
        // Guards lifecycle invariant 1: calling the owning of() overload
        // twice in a row must release the first instance's lazy native
        // handle before allocating a fresh one. assertMemoryLeak fails
        // the test if the first handle is stranded.
        assertMemoryLeak(() -> {
            try (
                    ParquetMetaTestFile file1 = buildFile(1, 100);
                    ParquetMetaTestFile file2 = buildFile(2, 200)
            ) {
                ParquetPartitionDecoder decoder = new ParquetPartitionDecoder();
                try {
                    // First init + lazy native handle allocation.
                    decoder.of(
                            file1.dataPtr,
                            file1.dataLen,
                            0L,
                            file1.parquetSize,
                            MemoryTag.NATIVE_DEFAULT
                    );
                    try (DirectLongList filters = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT)) {
                        Assert.assertFalse(decoder.metadata().canSkipRowGroup(0, filters, 0));
                    }

                    // Re-init via the owning of() overload. The previous
                    // native handle must be freed by destroy() → clear()
                    // before storing the new addresses.
                    decoder.of(
                            file2.dataPtr,
                            file2.dataLen,
                            0L,
                            file2.parquetSize,
                            MemoryTag.NATIVE_DEFAULT
                    );
                    Assert.assertEquals(2, decoder.metadata().getColumnCount());

                    try (DirectLongList filters = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT)) {
                        // Second skip call lazily allocates a fresh native
                        // handle over the new mmap.
                        Assert.assertFalse(decoder.metadata().canSkipRowGroup(0, filters, 0));
                    }
                } finally {
                    decoder.close();
                }
            }
        });
    }

    @Test
    public void testShallowCopyClosesReaderHandle() throws Exception {
        // Guards lifecycle invariant 2: destroy() must clear the embedded
        // reader unconditionally. The shallow-copy decoder owns its own
        // ParquetMetaFileReader instance (line 47 in
        // ParquetPartitionDecoder), and its native handle must be
        // freed when the shallow copy closes — even though owned == false.
        assertMemoryLeak(() -> {
            try (ParquetMetaTestFile file = buildFile(1, 100)) {
                ParquetPartitionDecoder source = new ParquetPartitionDecoder();
                ParquetPartitionDecoder copy = new ParquetPartitionDecoder();
                try {
                    source.of(
                            file.dataPtr,
                            file.dataLen,
                            0L,
                            file.parquetSize,
                            MemoryTag.NATIVE_DEFAULT
                    );

                    // Force the source's lazy native handle to allocate.
                    try (DirectLongList filters = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT)) {
                        Assert.assertFalse(source.metadata().canSkipRowGroup(0, filters, 0));
                    }

                    // Create a non-owning shallow copy and force its own
                    // lazy native handle to allocate.
                    copy.of(source);
                    try (DirectLongList filters = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT)) {
                        Assert.assertFalse(copy.metadata().canSkipRowGroup(0, filters, 0));
                    }
                } finally {
                    // Closing the shallow copy must free its own native
                    // handle even though owned == false. Closing the
                    // source frees its handle. assertMemoryLeak proves
                    // both happen.
                    copy.close();
                    source.close();
                }
            }
        });
    }

    @Test
    public void testIsSamePageFrameBindingAndDecodeProgressSupport() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    ParquetMetaTestFile file1 = buildFile(1, 100);
                    ParquetMetaTestFile file2 = buildFile(1, 100, PARQUET_FOOTER_OFFSET + 64, PARQUET_FOOTER_LENGTH)
            ) {
                try (
                        ParquetPartitionDecoder decA = new ParquetPartitionDecoder();
                        ParquetPartitionDecoder decB = new ParquetPartitionDecoder()
                ) {
                    // M5-H2: Same _pm buffer but differing parquetAddr -> NOT same binding.
                    decA.of(file1.dataPtr, file1.dataLen, 0x1000L, file1.parquetSize, MemoryTag.NATIVE_DEFAULT);
                    decB.of(file1.dataPtr, file1.dataLen, 0x2000L, file1.parquetSize, MemoryTag.NATIVE_DEFAULT);
                    Assert.assertFalse("differing parquetAddr must not match", decA.isSamePageFrameBinding(decB));

                    // M5-H3: mmap backing supports DecodeProgress.
                    Assert.assertTrue("mmap decoder must support DecodeProgress", decA.isDecodeProgressSupported());

                    // Exact match -> true.
                    decB.of(file1.dataPtr, file1.dataLen, 0x1000L, file1.parquetSize, MemoryTag.NATIVE_DEFAULT);
                    Assert.assertTrue("identical binding must match", decA.isSamePageFrameBinding(decB));

                    // Differing resolvedFileSize / parquetSize -> NOT same binding.
                    decB.of(file2.dataPtr, file2.dataLen, 0x1000L, file2.parquetSize, MemoryTag.NATIVE_DEFAULT);
                    Assert.assertFalse("differing parquetSize/resolvedFileSize must not match", decA.isSamePageFrameBinding(decB));

                    // M5-H3: local explicit-IO file decoder does NOT support DecodeProgress (prevents O(W) re-reads).
                    decB.ofLocalFile(file1.dataPtr, file1.dataLen, FilesFacadeImpl.INSTANCE, "/nonexistent.parquet", file1.parquetSize, false, MemoryTag.NATIVE_DEFAULT);
                    Assert.assertFalse("ofLocalFile decoder must not support DecodeProgress", decB.isDecodeProgressSupported());
                    Assert.assertFalse("mmap vs ofLocalFile must not match binding", decA.isSamePageFrameBinding(decB));
                }
            }
        });
    }

    /**
     * Builds a `_pm` byte buffer with the given column count and a single
     * row group of size {@code numRows}, then wraps it in a {@link ParquetMetaTestFile}.
     */
    private static ParquetMetaTestFile buildFile(int columnCount, long numRows) {
        return buildFile(columnCount, numRows, PARQUET_FOOTER_OFFSET, PARQUET_FOOTER_LENGTH);
    }

    private static ParquetMetaTestFile buildFile(int columnCount, long numRows, long footerOffset, int footerLength) {
        long writerPtr = ParquetMetaFileWriter.create();
        try {
            ParquetMetaFileWriter.setDesignatedTimestamp(writerPtr, -1);
            for (int i = 0; i < columnCount; i++) {
                try (DirectUtf8Sink name = new DirectUtf8Sink(16)) {
                    name.put("col_").put(i);
                    ParquetMetaFileWriter.addColumn(writerPtr, name.ptr(), (int) name.size(), i, 5, 0, 0, 0, 0, 0);
                }
            }
            ParquetMetaFileWriter.addRowGroup(writerPtr, numRows);
            ParquetMetaFileWriter.setParquetFooter(writerPtr, footerOffset, footerLength);
            long resultPtr = ParquetMetaFileWriter.finish(writerPtr);
            return new ParquetMetaTestFile(resultPtr, footerOffset + footerLength + PARQUET_TRAILER_SIZE);
        } finally {
            ParquetMetaFileWriter.destroyWriter(writerPtr);
        }
    }

    private static final class ParquetMetaTestFile implements AutoCloseable {
        final long dataLen;
        final long dataPtr;
        final long parquetSize;
        final long resultPtr;

        ParquetMetaTestFile(long resultPtr, long parquetSize) {
            this.resultPtr = resultPtr;
            this.dataPtr = ParquetMetaFileWriter.resultDataPtr(resultPtr);
            this.dataLen = ParquetMetaFileWriter.resultDataLen(resultPtr);
            this.parquetSize = parquetSize;
        }

        @Override
        public void close() {
            ParquetMetaFileWriter.destroyResult(resultPtr);
        }
    }
}
