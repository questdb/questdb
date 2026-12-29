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

package io.questdb.test.cairo;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionDeltaStats;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests TableReader's consumer contract; Rust catalog tests cover actual snapshot selection and pins.
 */
public class TableReaderSourceTest extends AbstractCairoTest {
    @Test
    public void testCloseIsolatesHistoricalColumnAndPartitionFrameStateFailures() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE source_hist (k INT, s VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO source_hist VALUES "
                    + "(1, 'hello_world_0123456789', 10, '1970-01-01T00:00:00'), "
                    + "(2, 'second_val_0123456789', 20, '1970-01-02T00:00:00')");
            final TableToken token = engine.verifyTableName("source_hist");
            // Keep a reader open during ALTER COLUMN TYPE so historical k.d, s.d, and s.i files stay on disk.
            try (TableReader ignoredPin = engine.getReader(token)) {
                execute("ALTER TABLE source_hist ALTER COLUMN k TYPE LONG");
                execute("ALTER TABLE source_hist ALTER COLUMN s TYPE STRING");
            }
            final Source[] sources = new Source[2];
            try (TableReader reader = engine.getReader(token)) {
                final long cvVersion = reader.getColumnVersionReader().getVersion();
                sources[0] = new Source(PartitionFrameSource.NATIVE, reader.getTxFile().getPartitionNameTxn(0), cvVersion, 0, -1, 1);
                sources[1] = new Source(PartitionFrameSource.NATIVE, reader.getTxFile().getPartitionNameTxn(1), cvVersion, 0, -1, 1);
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (TableWriter writer = newOffPoolWriter(configuration, "source_hist")) {
                writer.getTxWriter().setPartitionDeltaActiveByTimestamp(0);
                writer.getTxWriter().setPartitionHasDelta(0, true);
                writer.getTxWriter().setPartitionDeltaActiveByTimestamp(io.questdb.std.datetime.microtime.Micros.DAY_MICROS);
                writer.getTxWriter().setPartitionHasDelta(1, true);
                writer.bumpPartitionTableVersion();
            }

            final AtomicBoolean isReleaseQueryMemoryFailing = new AtomicBoolean();
            final AtomicBoolean isHistP1MunmapFailing = new AtomicBoolean();
            final AtomicBoolean isHistSDataMunmapFailing = new AtomicBoolean();
            final AtomicBoolean isHistSAuxMunmapError = new AtomicBoolean();
            final AtomicBoolean isAllXColumnMunmapFailing = new AtomicBoolean();
            final AtomicBoolean isDestroyP0Failing = new AtomicBoolean();
            final ConcurrentHashMap<Long, String> openFds = new ConcurrentHashMap<>();
            final ConcurrentHashMap<Long, String> mappedAddrs = new ConcurrentHashMap<>();
            final FilesFacade customFf = new TestFilesFacadeImpl() {
                @Override
                public boolean close(long fd) {
                    openFds.remove(fd);
                    return super.close(fd);
                }

                @Override
                public long mmap(long fd, long len, long offset, int flags, int memoryTag) {
                    final long addr = super.mmap(fd, len, offset, flags, memoryTag);
                    final String path = openFds.get(fd);
                    if (addr != -1 && path != null) {
                        mappedAddrs.put(addr, path);
                    }
                    return addr;
                }

                @Override
                public void munmap(long address, long size, int memoryTag) {
                    final String path = mappedAddrs.get(address);
                    if (isHistP1MunmapFailing.get() && path != null
                            && path.contains("1970-01-02") && path.contains("k.d")
                            && isHistP1MunmapFailing.compareAndSet(true, false)) {
                        throw new CairoError("injected historical column p1 munmap Error");
                    }
                    if (isHistSDataMunmapFailing.get() && path != null
                            && path.contains("1970-01-01") && path.endsWith("s.d")
                            && isHistSDataMunmapFailing.compareAndSet(true, false)) {
                        throw CairoException.critical(0).put("injected historical var-size data munmap failure");
                    }
                    if (isHistSAuxMunmapError.get() && path != null
                            && path.contains("1970-01-01") && path.endsWith("s.i")
                            && isHistSAuxMunmapError.compareAndSet(true, false)) {
                        throw new CairoError("injected historical var-size aux munmap Error");
                    }
                    if (isAllXColumnMunmapFailing.get() && path != null && path.endsWith("x.d")) {
                        throw CairoException.critical(0).put("injected x.d column munmap failure");
                    }
                    mappedAddrs.remove(address);
                    super.munmap(address, size, memoryTag);
                }

                @Override
                public long openRO(LPSZ name) {
                    final long fd = super.openRO(name);
                    if (fd > -1) {
                        openFds.put(fd, name.asAsciiCharSequence().toString());
                    }
                    return fd;
                }
            };

            final AtomicReference<SourceFactory> factoryRef = new AtomicReference<>();
            final CairoConfiguration bindingConfiguration = new CairoConfigurationWrapper(configuration) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return customFf;
                }

                @Override
                public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken ignored) {
                    final SourceFactory factory = new SourceFactory(new AtomicReference<>(sources[0]), this, token) {
                        @Override
                        public void destroy(long state) {
                            final Captured captured = states.get(state);
                            if (captured != null && captured.partitionIndex == 0
                                    && isDestroyP0Failing.compareAndSet(true, false)) {
                                throw new CairoError("injected destroy p0 Error");
                            }
                            super.destroy(state);
                        }

                        @Override
                        public long open(TableReader reader, int partitionIndex, long readerSeqTxn) {
                            selected.set(sources[partitionIndex]);
                            return super.open(reader, partitionIndex, readerSeqTxn);
                        }

                        @Override
                        public void releaseQueryMemory() {
                            if (isReleaseQueryMemoryFailing.compareAndSet(true, false)) {
                                throw CairoException.critical(0).put("injected goPassive releaseQueryMemory failure");
                            }
                        }
                    };
                    factoryRef.set(factory);
                    return factory;
                }
            };

            // Case 1: goPassive() throws before destroying partitionFrameStates, then freeColumns()
            // closes H_p0 cleanly while H_p1 throws CairoError. TableReader must NOT leave a null hole
            // in historicalColumns (no NPE in closeHistoricalColumns), must immediately destroy p0's
            // partitionFrameState while keeping p1's state pinned for H_p1, promote H_p1's CairoError
            // over goPassive()'s CairoException, and finish cleanly on retry close().
            final TableReader reader = newOffPoolReader(bindingConfiguration, "source_hist");
            try {
                Assert.assertEquals(1, reader.openPartition(0));
                Assert.assertEquals(1, reader.openPartition(1));
                Assert.assertTrue(reader.isPartitionFrameStateOpen(0));
                Assert.assertTrue(reader.isPartitionFrameStateOpen(1));
                final int kColId = reader.getMetadata().getOriginalWriterIndex(0);
                Assert.assertNotNull(reader.getHistoricalColumn(0, kColId, ColumnType.INT));
                Assert.assertNotNull(reader.getHistoricalColumn(1, kColId, ColumnType.INT));

                isReleaseQueryMemoryFailing.set(true);
                isHistP1MunmapFailing.set(true);
                try {
                    reader.close();
                    Assert.fail("expected CairoError from historical column p1 munmap");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected historical column p1 munmap Error");
                    Assert.assertEquals("only goPassive failure should be suppressed (no NPE)", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(),
                            "injected goPassive releaseQueryMemory failure");
                } finally {
                    isReleaseQueryMemoryFailing.set(false);
                    isHistP1MunmapFailing.set(false);
                }
                Assert.assertFalse("p0 state must be destroyed once p0 resources closed cleanly", reader.isPartitionFrameStateOpen(0));
                Assert.assertTrue("p1 state must remain pinned while H_p1 is still mapped", reader.isPartitionFrameStateOpen(1));
                Assert.assertEquals(1, factoryRef.get().states.size());
                Assert.assertTrue(reader.isOpen());
            } finally {
                reader.close();
            }
            Assert.assertFalse(reader.isOpen());
            Assert.assertTrue("all partition frame states must be destroyed on retry", factoryRef.get().states.isEmpty());
            Assert.assertTrue("all fds must be closed after retry: " + openFds.values(), openFds.isEmpty());

            // Case 2: goPassive() -> destroyPartitionFrameStates() -> closeHistoricalColumns(0) isolates
            // sibling historical columns (closing k.d even when s fails), HistoricalColumn.close() isolates
            // data (.d) and aux (.i) promoting aux's CairoError, and destroyPartitionFrameStates() still
            // destroys partition 1 while keeping partition 0 pinned.
            try (TableReader reader2 = newOffPoolReader(bindingConfiguration, "source_hist")) {
                Assert.assertEquals(1, reader2.openPartition(0));
                Assert.assertEquals(1, reader2.openPartition(1));
                final int kColId = reader2.getMetadata().getOriginalWriterIndex(0);
                final int sColId = reader2.getMetadata().getOriginalWriterIndex(1);
                final TableReader.HistoricalColumn histK = reader2.getHistoricalColumn(0, kColId, ColumnType.INT);
                final TableReader.HistoricalColumn histS = reader2.getHistoricalColumn(0, sColId, ColumnType.VARCHAR);
                Assert.assertNotNull(histK.data());
                Assert.assertTrue(histK.data().isOpen());
                Assert.assertNotNull(histS.data());
                Assert.assertNotNull(histS.aux());

                isHistSDataMunmapFailing.set(true);
                isHistSAuxMunmapError.set(true);
                try {
                    reader2.goPassive();
                    Assert.fail("expected CairoError promoted from HistoricalColumn aux close");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected historical var-size aux munmap Error");
                    Assert.assertEquals("data munmap failure must be suppressed under aux Error", 1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(),
                            "injected historical var-size data munmap failure");
                    Assert.assertFalse("s.d fault must have fired", isHistSDataMunmapFailing.get());
                    Assert.assertFalse("s.i fault must have fired", isHistSAuxMunmapError.get());
                } finally {
                    isHistSDataMunmapFailing.set(false);
                    isHistSAuxMunmapError.set(false);
                }
                Assert.assertFalse("sibling historical column k.d mapping must already be unmapped", histK.data().isOpen());
                Assert.assertTrue("failing historical column s.d mapping must remain open for retry", histS.data().isOpen());
                Assert.assertTrue("failing historical column s.i mapping must remain open for retry", histS.aux().isOpen());
                for (String mappedPath : mappedAddrs.values()) {
                    Assert.assertFalse("sibling historical column k.d must not remain mapped: " + mappedPath, mappedPath.endsWith("k.d"));
                }
                Assert.assertTrue("p0 state must stay pinned while historical s failed to close", reader2.isPartitionFrameStateOpen(0));
                Assert.assertFalse("p1 state must still be destroyed despite p0 throwing", reader2.isPartitionFrameStateOpen(1));
            }
            Assert.assertTrue("all fds must be closed after Case 2: " + openFds.values(), openFds.isEmpty());

            // Case 3: Multi-partition failures in both goPassive() and close0() keep partitionFrameStatesLo
            // at the lowest failing partition (0, not overwritten to 1) and hasOpenPartitionResources() keeps
            // both states pinned while regular native columns remain mapped; retry closes both states cleanly.
            final TableReader reader3 = newOffPoolReader(bindingConfiguration, "source_hist");
            try {
                Assert.assertEquals(1, reader3.openPartition(0));
                Assert.assertEquals(1, reader3.openPartition(1));
                isAllXColumnMunmapFailing.set(true);
                try {
                    reader3.goPassive();
                    Assert.fail("expected CairoException from goPassive() on x.d");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected x.d column munmap failure");
                    Assert.assertEquals("second partition failure must be suppressed", 1, expected.getSuppressed().length);
                }
                Assert.assertTrue(reader3.isPartitionFrameStateOpen(0));
                Assert.assertTrue(reader3.isPartitionFrameStateOpen(1));

                try {
                    reader3.close();
                    Assert.fail("expected CairoException from close() while both x.d columns still fail");
                } catch (CairoException expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected x.d column munmap failure");
                } finally {
                    isAllXColumnMunmapFailing.set(false);
                }
                Assert.assertTrue("p0 state must remain pinned while p0 x.d is mapped", reader3.isPartitionFrameStateOpen(0));
                Assert.assertTrue("p1 state must remain pinned while p1 x.d is mapped", reader3.isPartitionFrameStateOpen(1));
                Assert.assertEquals(2, factoryRef.get().states.size());
                Assert.assertTrue(reader3.isOpen());
            } finally {
                isAllXColumnMunmapFailing.set(false);
                reader3.close();
            }
            Assert.assertFalse(reader3.isOpen());
            Assert.assertTrue("retry must destroy both p0 and p1 states", factoryRef.get().states.isEmpty());
            Assert.assertTrue("all fds must be closed after Case 3: " + openFds.values(), openFds.isEmpty());

            // Case 4: destroyPartitionFrameState(0) throwing in destroyPartitionFrameStatesAfterTeardown()
            // still destroys partition 1, promotes destroy()'s CairoError, and retains p0 state for retry.
            final TableReader reader4 = newOffPoolReader(bindingConfiguration, "source_hist");
            try {
                Assert.assertEquals(1, reader4.openPartition(0));
                Assert.assertEquals(1, reader4.openPartition(1));
                isReleaseQueryMemoryFailing.set(true);
                isDestroyP0Failing.set(true);
                try {
                    reader4.close();
                    Assert.fail("expected CairoError from destroy(p0)");
                } catch (CairoError expected) {
                    TestUtils.assertContains(expected.getFlyweightMessage(), "injected destroy p0 Error");
                    Assert.assertEquals(1, expected.getSuppressed().length);
                    TestUtils.assertContains(((CairoException) expected.getSuppressed()[0]).getFlyweightMessage(),
                            "injected goPassive releaseQueryMemory failure");
                } finally {
                    isReleaseQueryMemoryFailing.set(false);
                    isDestroyP0Failing.set(false);
                }
                Assert.assertTrue("p0 state must remain open after destroy(p0) threw", reader4.isPartitionFrameStateOpen(0));
                Assert.assertFalse("p1 state must still be destroyed despite destroy(p0) throwing", reader4.isPartitionFrameStateOpen(1));
                Assert.assertEquals(1, factoryRef.get().states.size());
                Assert.assertTrue(reader4.isOpen());
            } finally {
                isDestroyP0Failing.set(false);
                reader4.close();
            }
            Assert.assertFalse(reader4.isOpen());
            Assert.assertTrue("retry must destroy retained p0 state", factoryRef.get().states.isEmpty());
            Assert.assertTrue("all fds must be closed after Case 4: " + openFds.values(), openFds.isEmpty());
        });
    }

    @Test
    public void testNativeSourceBinding() throws Exception {
        assertSourceBinding(false);
    }

    @Test
    public void testParquetSourceBinding() throws Exception {
        assertSourceBinding(true);
    }

    private static void assertValues(TableReader reader, long... expected) {
        Assert.assertEquals(expected.length, reader.openPartition(0));
        Assert.assertEquals(expected.length, reader.getPartitionRowCountFromMetadata(0));
        Assert.assertEquals(expected.length, reader.getLogicalRowCount());
        if (reader.getPartitionFormat(0) == PartitionFormat.NATIVE) {
            for (int i = 0; i < expected.length; i++) {
                Assert.assertEquals(expected[i], reader.getColumn(TableReader.getPrimaryColumnIndex(reader.getColumnBase(0), 0)).getLong(i * Long.BYTES));
            }
        } else {
            ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(0);
            try (RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                 DirectIntList columns = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)) {
                columns.add(0);
                columns.add(ColumnType.LONG);
                int offset = 0;
                for (int group = 0; group < decoder.metadata().getRowGroupCount(); group++) {
                    int count = Math.toIntExact(decoder.metadata().getRowGroupSize(group));
                    Assert.assertEquals(count, decoder.decodeRowGroup(buffers, columns, group, 0, count));
                    for (int i = 0; i < count; i++) {
                        Assert.assertEquals(expected[offset++], Unsafe.getLong(buffers.getChunkDataPtr(0) + (long) i * Long.BYTES));
                    }
                }
                Assert.assertEquals(expected.length, offset);
            }
        }
    }

    private void assertSourceBinding(boolean isParquet) throws Exception {
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE source_a (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO source_a VALUES (1, '1970-01-01T00:00:00')");
            TableToken token = engine.verifyTableName("source_a");
            Source a;
            try (TableReader reader = engine.getReader(token)) {
                a = new Source(PartitionFrameSource.NATIVE, reader.getTxFile().getPartitionNameTxn(0),
                        reader.getColumnVersionReader().getVersion(), 0, -1, 1);
            }
            engine.releaseAllReaders();
            engine.releaseAllWriters();
            try (TableWriter writer = newOffPoolWriter(configuration, "source_a")) {
                writer.getTxWriter().setPartitionDeltaActiveByTimestamp(0);
                writer.getTxWriter().setPartitionHasDelta(0, true);
                writer.bumpPartitionTableVersion();
            }
            // Create candidates after closing the writer, which purges unreferenced partition directories on open.
            Source b = createSource(token, 100, a.columnVersion, isParquet, 11);
            Source c = createSource(token, 101, a.columnVersion, !isParquet, 21);
            AtomicReference<Source> selected = new AtomicReference<>(a);
            CairoConfiguration bindingConfiguration = new CairoConfigurationWrapper(configuration) {
                @Override
                public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken ignored) {
                    return new SourceFactory(selected, configuration, token);
                }
            };
            try (TableReader old = newOffPoolReader(bindingConfiguration, "source_a")) {
                assertValues(old, 1);
                selected.set(b);
                try (TableReader replacement = newOffPoolReader(bindingConfiguration, "source_a")) {
                    Assert.assertEquals(isParquet ? PartitionFormat.PARQUET : PartitionFormat.NATIVE,
                            replacement.getPartitionFormatFromMetadata(0));
                    Assert.assertEquals(3, replacement.getPartitionRowCountFromMetadata(0));
                    if (!isParquet) {
                        java.nio.file.Path directory = java.nio.file.Path.of(configuration.getDbRoot(), token.getDirName(), "1970-01-01.100");
                        java.nio.file.Path payload = directory;
                        java.nio.file.Path hidden = payload.resolveSibling("hidden");
                        Files.move(payload, hidden);
                        try {
                            CairoException error = Assert.assertThrows(CairoException.class, () -> replacement.openPartition(0));
                            TestUtils.assertContains(error.getFlyweightMessage(), payload.toString());
                            Assert.assertEquals(-1, replacement.getPartitionRowCount(0));
                        } finally {
                            Files.move(hidden, payload);
                        }
                    }
                    assertValues(replacement, 11, 12, 13);
                    selected.set(c);
                    try (TableReader current = newOffPoolReader(bindingConfiguration, "source_a")) {
                        assertValues(current, 21, 22, 23);
                        assertValues(old, 1);
                        assertValues(replacement, 11, 12, 13);
                        old.goPassive();
                        Assert.assertEquals(-1, old.getPartitionRowCount(0));
                        old.goActive();
                        assertValues(old, 21, 22, 23);
                    }
                }
            }
        });
    }

    private Source createSource(TableToken target, long nameTxn, long columnVersion, boolean isParquet, long first) throws Exception {
        String name = "source_" + nameTxn;
        execute("CREATE TABLE " + name + " (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO " + name + " VALUES (" + first + ", '1970-01-01T00:00:00'), ("
                + (first + 1) + ", '1970-01-01T01:00:00'), (" + (first + 2) + ", '1970-01-01T02:00:00'), (0, '1970-01-02T00:00:00')");
        if (isParquet) {
            execute("ALTER TABLE " + name + " CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
        }
        TableToken fixture = engine.verifyTableName(name);
        try (TableReader reader = engine.getReader(fixture);
             Path source = new Path().of(configuration.getDbRoot()).concat(fixture);
             Path destination = new Path().of(configuration.getDbRoot()).concat(target)) {
            Assert.assertEquals(3, reader.openPartition(0));
            Assert.assertEquals(isParquet, reader.getTxFile().isPartitionParquet(0));
            TableUtils.setPathForNativePartition(source, ColumnType.TIMESTAMP, PartitionBy.DAY, 0, reader.getTxFile().getPartitionNameTxn(0));
            TableUtils.setPathForNativePartition(destination, ColumnType.TIMESTAMP, PartitionBy.DAY, 0, nameTxn);
            TestUtils.copyDirectory(source, destination, configuration.getMkDirMode());
            if (isParquet) {
                java.nio.file.Path metadata = java.nio.file.Path.of(destination.toString(), "_pm");
                byte[] bytes = Files.readAllBytes(metadata);
                int committed = Math.toIntExact(ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong());
                byte[] prefix = Arrays.copyOf(bytes, committed);
                // A selected prefix ignores the mutable header's newer length and does not rescan its CRC.
                prefix[committed - 8] ^= 1;
                ByteBuffer.wrap(prefix).order(ByteOrder.LITTLE_ENDIAN).putLong(committed + 128);
                Files.delete(metadata);
                metadata = metadata.resolveSibling("_pm.b");
                Files.write(metadata, prefix);
                Files.write(metadata, new byte[128], StandardOpenOption.APPEND);
                return new Source(PartitionFrameSource.PARQUET, nameTxn, -1, committed, 1, 3);
            }
            return new Source(PartitionFrameSource.NATIVE, nameTxn, columnVersion, 0, -1, 3);
        }
    }

    private record Captured(Source source, TableReader reader, int partitionIndex) {
    }

    private record Source(int kind, long nameTxn, long columnVersion, long metadataBytes, int metadataSlot, long rows) {
    }

    private static class SourceFactory implements PartitionFrameStateFactory {
        private static final String PARTITION_NAME = "1970-01-01.";
        protected final AtomicReference<Source> selected;
        protected final Map<Long, Captured> states = new HashMap<>();
        private final CairoConfiguration configuration;
        private final TableToken token;

        private SourceFactory(AtomicReference<Source> selected, CairoConfiguration configuration, TableToken token) {
            this.selected = selected;
            this.configuration = configuration;
            this.token = token;
        }

        @Override
        public void bind(long state) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            Assert.assertTrue(states.isEmpty());
        }

        @Override
        public void destroy(long state) {
            Captured captured = states.remove(state);
            try {
                Assert.assertNotNull(captured);
                if (captured.source.kind == PartitionFrameSource.NATIVE) {
                    Assert.assertEquals("mappings must close before the source pin is released", -1,
                            captured.reader.getPartitionRowCount(captured.partitionIndex));
                }
            } finally {
                unmap(PartitionFrameState.getParquetMetadataAddr(state), PartitionFrameState.getParquetMetadataSize(state));
                unmap(PartitionFrameState.getParquetAddr(state), PartitionFrameState.getParquetFileSize(state));
                Unsafe.free(state, PartitionFrameState.HEADER_BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }

        @Override
        public long getLogicalRowCount(long state) {
            return PartitionFrameState.getBasePartitionRowCount(state);
        }

        @Override
        public long open(TableReader reader, int partitionIndex, long readerSeqTxn) {
            Source source = selected.get();
            long state = Unsafe.calloc(PartitionFrameState.HEADER_BYTES, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putLong(state + 2L * Long.BYTES, source.rows);
                Unsafe.putLong(state + 5L * Long.BYTES, source.rows);
                // Cell 6 is the base id; the Rust state also maps the selected _pm slot and data.parquet.
                Unsafe.putLong(state + 6L * Long.BYTES, source.nameTxn);
                if (source.kind == PartitionFrameSource.PARQUET) {
                    mapParquet(state, source);
                }
            } catch (Throwable th) {
                unmap(PartitionFrameState.getParquetMetadataAddr(state), PartitionFrameState.getParquetMetadataSize(state));
                Unsafe.free(state, PartitionFrameState.HEADER_BYTES, MemoryTag.NATIVE_DEFAULT);
                throw th;
            }
            states.put(state, new Captured(source, reader, partitionIndex));
            return state;
        }

        private long mapFile(Path file, long size) {
            final FilesFacade ff = configuration.getFilesFacade();
            final long fd = ff.openRO(file.$());
            Assert.assertTrue("cannot open " + file, fd > -1);
            try {
                return TableUtils.mapRO(ff, fd, size, 0, MemoryTag.MMAP_DEFAULT);
            } finally {
                ff.close(fd);
            }
        }

        private void mapParquet(long state, Source source) {
            try (Path path = new Path().of(configuration.getDbRoot()).concat(token).concat(PARTITION_NAME + source.nameTxn)) {
                final int len = path.size();
                path.concat(source.metadataSlot == 0 ? "_pm" : "_pm.b");
                Unsafe.putLong(state + 7L * Long.BYTES, mapFile(path, source.metadataBytes));
                Unsafe.putLong(state + 8L * Long.BYTES, source.metadataBytes);
                path.trimTo(len).concat("data.parquet");
                final long size = configuration.getFilesFacade().length(path.$());
                Unsafe.putLong(state + 9L * Long.BYTES, mapFile(path, size));
                Unsafe.putLong(state + 10L * Long.BYTES, size);
            }
        }

        private void unmap(long addr, long size) {
            if (addr != 0) {
                configuration.getFilesFacade().munmap(addr, size, MemoryTag.MMAP_DEFAULT);
            }
        }

        @Override
        public void readSource(long state, PartitionFrameSource target) {
            Source source = states.get(state).source;
            target.of(source.kind, source.nameTxn, source.columnVersion, source.metadataBytes, source.metadataSlot);
        }

        @Override
        public void readStats(long state, PartitionDeltaStats target) {
            target.of(getLogicalRowCount(state), Long.MAX_VALUE, Long.MIN_VALUE);
        }
    }
}
