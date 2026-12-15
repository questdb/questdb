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

package io.questdb.test.cairo;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.PartitionGeometryFile;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;

/**
 * The {@code _geometry} record codec: every record begins with the 4.1.x/4.2.0-4.2.2 {@code GEOM} record (56-byte
 * header + 48-byte pieces), optionally followed by a self-checked {@code DSV1} trailer carrying per-piece dedup sort
 * versions when any piece claims one.
 */
public class PartitionGeometryFileTest extends AbstractTest {
    private static final long UNSET = PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET;

    @Test
    public void testBaseRecordOmitsTrailerWhenAllVersionsUnset() throws Exception {
        final FilesFacade ff = FilesFacadeImpl.INSTANCE;
        final java.io.File dir = temp.newFolder("base-no-trailer");
        try (PartitionGeometryFile file = new PartitionGeometryFile(MemoryTag.NATIVE_DEFAULT); Path path = new Path()) {
            path.of(dir.getAbsolutePath());
            file.beginRecord(5, 17, 3);
            file.addPiece(10, 20, 0, 30, 5, 100, UNSET);
            file.addPiece(25, 40, 40, 30, 4, 200, UNSET);
            file.addPiece(50, 60, 70, 10, 3, 300, UNSET);
            file.setPhysicalRows(80);
            file.setLiveRows(70);
            file.setLastWriteMicros(400);
            final long size = file.append(ff, path, 0, 0, CommitMode.NOSYNC);
            Assert.assertEquals(PartitionGeometryFile.recordSize(3), size);
            Assert.assertEquals(size, file.getRecordSize());

            // A record with dedup sort versions appends right after the base record.
            file.beginRecord(6, 18, 1);
            file.addPiece(10, 60, 0, 70, 6, 500, 9);
            final long second = file.append(ff, path, 0, size, CommitMode.NOSYNC);
            Assert.assertEquals(PartitionGeometryFile.maxRecordSize(1), second);

            final ByteBuffer bytes = ByteBuffer.wrap(Files.readAllBytes(new java.io.File(dir, "_geometry.0").toPath()))
                    .order(ByteOrder.LITTLE_ENDIAN);
            Assert.assertEquals(size + second, bytes.limit());
            Assert.assertEquals(PartitionGeometryFile.MAGIC, bytes.getInt(PartitionGeometryFile.HEADER_OFFSET_MAGIC_32));
            Assert.assertEquals(PartitionGeometryFile.MAGIC, bytes.getInt((int) size + PartitionGeometryFile.HEADER_OFFSET_MAGIC_32));
            Assert.assertEquals(
                    PartitionGeometryFile.TRAILER_MAGIC,
                    bytes.getInt((int) (size + PartitionGeometryFile.recordSize(1) + PartitionGeometryFile.TRAILER_OFFSET_MAGIC_32))
            );

            file.clear();
            file.read(ff, path, 0, 0);
            Assert.assertEquals(size, file.getReadRecordSize());
            Assert.assertEquals(3, file.getPieceCount());
            Assert.assertEquals(5, file.getWriterTxn());
            Assert.assertEquals(17, file.getSeqTxn());
            Assert.assertEquals(80, file.getPhysicalRows());
            Assert.assertEquals(70, file.getLiveRows());
            Assert.assertEquals(400, file.getLastWriteMicros());
            final long[][] pieces = {{10, 20, 0, 30, 5, 100}, {25, 40, 40, 30, 4, 200}, {50, 60, 70, 10, 3, 300}};
            for (int p = 0; p < pieces.length; p++) {
                Assert.assertEquals(pieces[p][0], file.getPieceTimestampLo(p));
                Assert.assertEquals(pieces[p][1], file.getPieceTimestampHi(p));
                Assert.assertEquals(pieces[p][2], file.getPieceRowOffset(p));
                Assert.assertEquals(pieces[p][3], file.getPieceRowCount(p));
                Assert.assertEquals(pieces[p][4], file.getPieceWriterTxn(p));
                Assert.assertEquals(pieces[p][5], file.getPieceLastWriteMicros(p));
                Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(p));
            }

            file.read(ff, path, 0, size);
            Assert.assertEquals(1, file.getPieceCount());
            Assert.assertEquals(9, file.getPieceDedupSortVersion(0));
            Assert.assertEquals(second, file.getReadRecordSize());
        }
    }

    @Test
    public void testCorruptOrOverwrittenTrailerFallsBackToUnset() throws Exception {
        final FilesFacade ff = FilesFacadeImpl.INSTANCE;
        final java.io.File dir = temp.newFolder("trailer-fallback");
        try (PartitionGeometryFile file = new PartitionGeometryFile(MemoryTag.NATIVE_DEFAULT); Path path = new Path()) {
            path.of(dir.getAbsolutePath());
            file.beginRecord(5, 17, 2);
            file.addPiece(10, 20, 0, 30, 5, 100, 7);
            file.addPiece(25, 40, 40, 30, 5, 200, 9);
            file.setPhysicalRows(70);
            file.setLiveRows(60);
            file.setLastWriteMicros(400);
            final long fullSize = file.append(ff, path, 0, 0, CommitMode.NOSYNC);
            final long baseSize = PartitionGeometryFile.recordSize(2);
            Assert.assertEquals(PartitionGeometryFile.maxRecordSize(2), fullSize);

            final byte[] original = Files.readAllBytes(new java.io.File(dir, "_geometry.0").toPath());

            // 1. Flipping a dedup sort version in the trailer fails the trailer checksum, so the base GEOM
            // record still reads cleanly with every version UNSET and base readRecordSize.
            final byte[] badVersion = original.clone();
            ByteBuffer.wrap(badVersion).order(ByteOrder.LITTLE_ENDIAN)
                    .putLong((int) baseSize + PartitionGeometryFile.TRAILER_OFFSET_VERSIONS, 8);
            Files.write(new java.io.File(dir, "_geometry.1").toPath(), badVersion);
            file.read(ff, path, 1, 0);
            Assert.assertEquals(2, file.getPieceCount());
            Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(0));
            Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(1));
            Assert.assertEquals(baseSize, file.getReadRecordSize());

            // 2. Truncating the trailer falls back cleanly to the base GEOM record.
            final byte[] truncated = new byte[(int) fullSize - 4];
            System.arraycopy(original, 0, truncated, 0, truncated.length);
            Files.write(new java.io.File(dir, "_geometry.2").toPath(), truncated);
            file.read(ff, path, 2, 0);
            Assert.assertEquals(2, file.getPieceCount());
            Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(0));
            Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(1));
            Assert.assertEquals(baseSize, file.getReadRecordSize());

            // 3. Simulate an older binary (4.1.x-4.2.2) appending its next GEOM record at baseSize,
            // overwriting the DSV1 trailer while leaving the base GEOM record intact (e.g., crash before _txn commit).
            Files.write(new java.io.File(dir, "_geometry.3").toPath(), original);
            file.beginRecord(6, 18, 1);
            file.addPiece(10, 40, 0, 60, 6, 500, UNSET);
            file.setPhysicalRows(60);
            file.setLiveRows(60);
            file.setLastWriteMicros(500);
            final long olderNextSize = file.append(ff, path, 3, baseSize, CommitMode.NOSYNC);
            Assert.assertEquals(PartitionGeometryFile.recordSize(1), olderNextSize);

            // Reading the old record at offset 0 still succeeds (base GEOM untouched, trailer overwritten by GEOM).
            file.read(ff, path, 3, 0);
            Assert.assertEquals(5, file.getWriterTxn());
            Assert.assertEquals(2, file.getPieceCount());
            Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(0));
            Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(1));
            Assert.assertEquals(baseSize, file.getReadRecordSize());

            // Reading the older binary's new record at baseSize succeeds too.
            file.read(ff, path, 3, baseSize);
            Assert.assertEquals(6, file.getWriterTxn());
            Assert.assertEquals(1, file.getPieceCount());
            Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(0));
            Assert.assertEquals(olderNextSize, file.getReadRecordSize());
        }
    }

    @Test
    public void testFoldedDedupSortVersion() {
        // The same version and no shared timestamp: the claim survives.
        Assert.assertEquals(7, PartitionGeometry.foldedDedupSortVersion(7, 10, 20, 7, 5, 21));
        // Two sorted runs that share a timestamp joined back to back are not sorted.
        Assert.assertEquals(UNSET, PartitionGeometry.foldedDedupSortVersion(7, 10, 20, 7, 5, 20));
        // Different versions, or one side unset.
        Assert.assertEquals(UNSET, PartitionGeometry.foldedDedupSortVersion(7, 10, 20, 8, 5, 21));
        Assert.assertEquals(UNSET, PartitionGeometry.foldedDedupSortVersion(UNSET, 10, 20, 7, 5, 21));
        Assert.assertEquals(UNSET, PartitionGeometry.foldedDedupSortVersion(7, 10, 20, UNSET, 5, 21));
        // An empty piece has no claim of its own and does not disturb the other side's.
        Assert.assertEquals(7, PartitionGeometry.foldedDedupSortVersion(7, 10, 20, UNSET, 0, 20));
        Assert.assertEquals(7, PartitionGeometry.foldedDedupSortVersion(UNSET, 0, Long.MIN_VALUE, 7, 5, 20));
        Assert.assertEquals(UNSET, PartitionGeometry.foldedDedupSortVersion(UNSET, 0, 0, UNSET, 5, 20));
    }

    @Test
    public void testLegacyRecordReadsWithUnsetVersions() throws Exception {
        final FilesFacade ff = FilesFacadeImpl.INSTANCE;
        final java.io.File dir = temp.newFolder("legacy");
        // A two-piece record in the 48-byte piece layout, checksummed as 4.1.x-4.2.2 writes it.
        // writerTxn, physicalRows, liveRows, (checksum), lastWriteMicros, seqTxn
        final long[] header = {3, 100, 60, 0, 1_000, 11};
        final long[][] pieces = {{10, 20, 0, 30, 3, 500}, {25, 40, 40, 30, 3, 900}};
        final ByteBuffer record = ByteBuffer.allocate(PartitionGeometryFile.HEADER_SIZE + 2 * PartitionGeometryFile.PIECE_SIZE)
                .order(ByteOrder.LITTLE_ENDIAN);
        record.putInt(PartitionGeometryFile.MAGIC);
        record.putInt(pieces.length);
        record.putLong(header[0]);   // writer txn
        record.putLong(header[1]);   // physical rows
        record.putLong(header[2]);   // live rows
        record.putLong(0);           // checksum, patched below
        record.putLong(header[4]);   // last write micros
        record.putLong(header[5]);   // seq txn
        for (long[] piece : pieces) {
            for (long field : piece) {
                record.putLong(field);
            }
        }
        long h = 0xcbf29ce484222325L;
        h = mix(h, PartitionGeometryFile.MAGIC);
        h = mix(h, pieces.length);
        h = mix(h, header[0]);
        h = mix(h, header[1]);
        h = mix(h, header[2]);
        h = mix(h, header[4]);
        h = mix(h, header[5]);
        for (long[] piece : pieces) {
            for (long field : piece) {
                h = mix(h, field);
            }
        }
        record.putLong(PartitionGeometryFile.HEADER_OFFSET_CHECKSUM_64, h);
        Files.write(new java.io.File(dir, "_geometry.0").toPath(), record.array());

        try (PartitionGeometryFile file = new PartitionGeometryFile(MemoryTag.NATIVE_DEFAULT); Path path = new Path()) {
            path.of(dir.getAbsolutePath());
            Assert.assertEquals(header[0], file.readWriterTxn(ff, path, 0, 0));
            file.read(ff, path, 0, 0);
            Assert.assertEquals(2, file.getPieceCount());
            Assert.assertEquals(header[0], file.getWriterTxn());
            Assert.assertEquals(header[1], file.getPhysicalRows());
            Assert.assertEquals(header[2], file.getLiveRows());
            Assert.assertEquals(header[4], file.getLastWriteMicros());
            Assert.assertEquals(header[5], file.getSeqTxn());
            for (int p = 0; p < pieces.length; p++) {
                Assert.assertEquals(pieces[p][0], file.getPieceTimestampLo(p));
                Assert.assertEquals(pieces[p][1], file.getPieceTimestampHi(p));
                Assert.assertEquals(pieces[p][2], file.getPieceRowOffset(p));
                Assert.assertEquals(pieces[p][3], file.getPieceRowCount(p));
                Assert.assertEquals(pieces[p][4], file.getPieceWriterTxn(p));
                Assert.assertEquals(pieces[p][5], file.getPieceLastWriteMicros(p));
                Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(p));
            }
            Assert.assertEquals(PartitionGeometryFile.recordSize(2), file.getReadRecordSize());
            Assert.assertEquals(PartitionGeometryFile.HEADER_SIZE + PartitionGeometryFile.PIECE_SIZE, PartitionGeometryFile.MIN_RECORD_SIZE);
            Assert.assertEquals(PartitionGeometryFile.recordSize(2), file.getRecordSize());

            // A corrupt piece fails the base GEOM checksum.
            final ByteBuffer corrupt = ByteBuffer.wrap(record.array().clone()).order(ByteOrder.LITTLE_ENDIAN);
            corrupt.putLong(PartitionGeometryFile.HEADER_SIZE, 11);
            Files.write(new java.io.File(dir, "_geometry.1").toPath(), corrupt.array());
            try {
                file.read(ff, path, 1, 0);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "partition geometry checksum mismatch");
            }
        }
    }

    @Test
    public void testRecordRoundTripsDedupSortVersions() throws Exception {
        final FilesFacade ff = FilesFacadeImpl.INSTANCE;
        final java.io.File dir = temp.newFolder("current");
        try (PartitionGeometryFile file = new PartitionGeometryFile(MemoryTag.NATIVE_DEFAULT); Path path = new Path()) {
            path.of(dir.getAbsolutePath());
            file.beginRecord(5, 17, 3);
            file.addPiece(10, 20, 0, 30, 5, 100, 7);
            file.addPiece(25, 40, 40, 30, 5, 200, UNSET);
            file.addPiece(50, 60, 70, 10, 5, 300, 0);
            file.setPhysicalRows(80);
            file.setLiveRows(70);
            file.setLastWriteMicros(400);
            final long size = file.append(ff, path, 2, 0, CommitMode.NOSYNC);
            Assert.assertEquals(PartitionGeometryFile.maxRecordSize(3), size);
            Assert.assertEquals(size, file.getRecordSize());
            // A second record appends past the first (including its trailer).
            file.beginRecord(6, 18, 1);
            file.addPiece(10, 60, 0, 70, 6, 500, 9);
            final long second = file.append(ff, path, 2, size, CommitMode.NOSYNC);

            file.clear();
            file.read(ff, path, 2, 0);
            Assert.assertEquals(3, file.getPieceCount());
            Assert.assertEquals(17, file.getSeqTxn());
            Assert.assertEquals(80, file.getPhysicalRows());
            Assert.assertEquals(70, file.getLiveRows());
            Assert.assertEquals(400, file.getLastWriteMicros());
            Assert.assertEquals(7, file.getPieceDedupSortVersion(0));
            Assert.assertEquals(UNSET, file.getPieceDedupSortVersion(1));
            Assert.assertEquals(0, file.getPieceDedupSortVersion(2));
            Assert.assertEquals(25, file.getPieceTimestampLo(1));
            Assert.assertEquals(200, file.getPieceLastWriteMicros(1));
            Assert.assertEquals(size, file.getReadRecordSize());

            file.read(ff, path, 2, size);
            Assert.assertEquals(1, file.getPieceCount());
            Assert.assertEquals(9, file.getPieceDedupSortVersion(0));
            Assert.assertEquals(second, file.getReadRecordSize());

            // Flipping a base GEOM piece fails the base checksum.
            final byte[] bytes = Files.readAllBytes(new java.io.File(dir, "_geometry.2").toPath());
            final ByteBuffer corrupt = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
            corrupt.putLong(PartitionGeometryFile.HEADER_SIZE, 11);
            Files.write(new java.io.File(dir, "_geometry.3").toPath(), bytes);
            try {
                file.read(ff, path, 3, 0);
                Assert.fail();
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "partition geometry checksum mismatch");
            }
        }
    }

    private static long mix(long h, long v) {
        h ^= v;
        h *= 0x100000001b3L;
        return h;
    }
}
