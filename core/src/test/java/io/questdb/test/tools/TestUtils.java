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

import io.questdb.MessageBus;
import io.questdb.MessageBusImpl;
import io.questdb.ServerMain;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.DefaultDdlListener;
import io.questdb.cairo.DefaultLifecycleManager;
import io.questdb.cairo.LogRecordSinkAdapter;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableStructure;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.WriterInvariantChecker;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.InsertOperation;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.cairo.view.ViewState;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.cutlass.http.client.Fragment;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.Response;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.PerWorkerLockOwner;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.str.SizePrettyFunctionFactory;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.engine.table.AbstractAsyncFilteredRecordCursorFactory;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.network.Net;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.BinarySequence;
import io.questdb.std.CarrierLocal;
import io.questdb.std.Chars;
import io.questdb.std.CpuTopology;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.MutableCharSink;
import io.questdb.std.str.MutableUtf16Sink;
import io.questdb.std.str.Path;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.QuestDBTestNode;
import io.questdb.test.TestTimestampType;
import io.questdb.test.cairo.TableModel;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.cutlass.http.HttpUtils;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.AssumptionViolatedException;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;

import static io.questdb.cairo.TableUtils.*;
import static io.questdb.test.AbstractTest.CLOSEABLE;
import static org.junit.Assert.assertNotNull;

public final class TestUtils {
    public static final boolean INVALID = true;
    public static final boolean VALID = false;
    private static final Log LOG = LogFactory.getLog(TestUtils.class);
    private static final long THREAD_JOIN_CLEANUP_TIMEOUT_MILLIS = 1_000;
    private static final long THREAD_JOIN_TIMEOUT_MILLIS = 20_000;
    // per nest of classes, the Rnds generateRandom(Log) seeded from the clock or from -Dfuzz.s0
    // and -Dfuzz.s1 for the code of the nest
    private static final ConcurrentHashMap<Class<?>, AtomicLong> generatedRandomCounts = new ConcurrentHashMap<>();
    private static final StackWalker stackWalker = StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE);
    private static final Object threadAllocationLock = new Object();
    private static final Object threadCpuTimeLock = new Object();
    private static final CarrierLocal<StringSink> tlSink = new CarrierLocal<>(StringSink::new);
    private static boolean isThreadAllocationInitiallyEnabled;
    private static boolean isThreadCpuTimeInitiallyEnabled;
    private static int threadAllocationScopeCount;
    private static int threadCpuTimeScopeCount;

    private TestUtils() {
    }

    public static boolean areEqual(BinarySequence a, BinarySequence b) {
        if (a == b) return true;
        if (a == null || b == null) return false;

        if (a.length() != b.length()) return false;
        for (int i = 0; i < a.length(); i++) {
            if (a.byteAt(i) != b.byteAt(i)) return false;
        }
        return true;
    }

    public static void assertAsciiCompliance(@Nullable Utf8Sequence utf8Sequence) {
        if (utf8Sequence != null && utf8Sequence.isAscii()) {
            for (int i = 0, n = utf8Sequence.size(); i < n; i++) {
                if (utf8Sequence.byteAt(i) < 0) {
                    // isAscii()=true but value is not actually ASCII — this is always wrong.
                    // isAscii()=false is conservatively valid even for ASCII values (e.g. Parquet
                    // VarcharSlice uses column-level metadata and may not know per-value).
                    Utf8StringSink sink = new Utf8StringSink();
                    sink.put("ascii flag set to 'true' for non-ASCII value '").put(utf8Sequence).put("'. ");
                    Assert.fail(sink.toString());
                }
            }
        }
    }

    public static void assertConnect(long fd, long sockAddr) {
        long rc = connect(fd, sockAddr);
        if (rc != 0) {
            Assert.fail("could not connect, errno=" + Os.errno());
        }
    }

    public static void assertConnect(NetworkFacade nf, long fd, long pSockAddr) {
        long rc = nf.connect(fd, pSockAddr);
        if (rc != 0) {
            Assert.fail("could not connect, errno=" + nf.errno());
        }
    }

    public static void assertConnectAddrInfo(long fd, long sockAddrInfo) {
        long rc = connectAddrInfo(fd, sockAddrInfo);
        if (rc != 0) {
            Assert.fail("could not connect, errno=" + Os.errno());
        }
    }

    public static void assertContains(String message, CharSequence sequence, CharSequence term) {
        // Assume that "" is contained in any string.
        if (term.isEmpty()) {
            return;
        }
        if (Chars.contains(sequence, term)) {
            return;
        }
        Assert.fail((message != null ? message + ": '" : "'") + sequence + "' does not contain: " + term);
    }

    public static void assertContains(CharSequence sequence, CharSequence term) {
        assertContains(null, sequence, term);
    }

    public static void assertContainsEither(CharSequence sequence, CharSequence term1, CharSequence term2) {
        // Assume that "" is contained in any string.
        if (term1.isEmpty() || term2.isEmpty()) {
            return;
        }

        if (Chars.contains(sequence, term1)) {
            return;
        }
        if (Chars.contains(sequence, term2)) {
            return;
        }
        Assert.fail("'" + sequence + "' does not contain either: " + term1 + " or " + term2);
    }

    public static void assertContainsEither(CharSequence sequence, CharSequence... terms) {
        for (CharSequence term : terms) {
            if (Chars.contains(sequence, term)) {
                return;
            }
        }
        Assert.fail("'" + sequence + "' does not contain either: " + String.join(" or ", terms));
    }

    public static void assertCursor(
            CharSequence expected,
            RecordCursor cursor,
            RecordMetadata metadata,
            boolean header,
            MutableUtf16Sink sink
    ) {
        CursorPrinter.println(cursor, metadata, sink, header, false);
        assertEquals(expected, sink);
    }

    public static void assertCursor(
            CharSequence expected,
            RecordCursor cursor,
            RecordMetadata metadata,
            boolean header,
            boolean printTypes,
            MutableUtf16Sink sink
    ) {
        CursorPrinter.println(cursor, metadata, sink, header, printTypes);
        assertEquals(expected, sink);
    }

    public static void assertEquals(
            RecordCursor cursorExpected,
            RecordMetadata metadataExpected,
            RecordCursor cursorActual,
            RecordMetadata metadataActual,
            boolean genericStringMatch
    ) {
        StringSink sink = getTlSink();
        assertEquals(metadataExpected, metadataActual, genericStringMatch);
        Record r = cursorExpected.getRecord();
        Record l = cursorActual.getRecord();
        final int timestampIndex = metadataActual.getTimestampIndex();
        final int timestampType = metadataActual.getTimestampType();
        TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);

        long timestampValue = -1;
        HashMap<String, Integer> mapL = null;
        HashMap<String, Integer> mapR = null;
        AssertionError deferred = null;

        long rowIndex = 0;
        while (cursorExpected.hasNext()) {
            if (!cursorActual.hasNext()) {
                Assert.fail("Actual cursor does not have record at " + rowIndex);
            }
            rowIndex++;
            // Before a row can be stashed: the stash compares rows as printed, and printing ignores the flag.
            assertVarcharAsciiCompliance(metadataActual, l);
            assertVarcharAsciiCompliance(metadataExpected, r);
            if (timestampValue != -1) {
                // we are or were stashing record with the same timestamp
                long tsL = l.getTimestamp(timestampIndex);
                long tsR = r.getTimestamp(timestampIndex);

                if (tsL == timestampValue && tsR == timestampValue) {
                    // store both records
                    addRecordToMap(sink, l, metadataActual, mapL, genericStringMatch);
                    addRecordToMap(sink, r, metadataExpected, mapR, genericStringMatch);
                    continue;
                }

                // check if we can bail out early because current record timestamps do not match
                if (tsL != tsR) {
                    throw new AssertionError(String.format(
                            "Row %d column %s[%s] %s. Expected %s but found %s",
                            rowIndex, metadataActual.getColumnName(timestampIndex), timestampType,
                            "timestamp mismatch", driver.toMSecString(tsL), driver.toUSecString(tsR)
                    ));
                }

                // compare accumulated records
                try {
                    Assert.assertEquals(mapL, mapR);
                } catch (AssertionError ignore) {
                    throw deferred;
                }

                // something changed, reset the store
                timestampValue = -1;
                deferred = null;

                mapL.clear();
                mapR.clear();
            }
            try {
                assertColumnValues(metadataExpected, metadataActual, l, r, rowIndex, genericStringMatch);
            } catch (AssertionError e) {
                // Assertion error could be to do with unstable sort order,
                // lets try to eliminate this.
                if (timestampIndex == -1) {
                    // cannot do anything with tables without timestamp
                    throw e;
                } else {
                    long tsL = l.getTimestamp(timestampIndex);
                    long tsR = r.getTimestamp(timestampIndex);
                    if (tsL != tsR) {
                        // timestamps are not matching, bail out
                        throw e;
                    }

                    // will throw this later if our reordering doesn't work
                    deferred = e;

                    // this is first time we experienced this error
                    // do we have maps?
                    timestampValue = tsL;

                    if (mapL == null) {
                        mapL = new HashMap<>();
                        mapR = new HashMap<>();
                    }

                    // store both records
                    addRecordToMap(sink, l, metadataActual, mapL, genericStringMatch);
                    addRecordToMap(sink, r, metadataExpected, mapR, genericStringMatch);
                }
            }
        }

        if (deferred != null) {
            // looks like there was no more rows to do the comparison, so do it now
            try {
                Assert.assertEquals(mapL, mapR);
            } catch (AssertionError ignore) {
                throw deferred;
            }
        }

        Assert.assertFalse("Expected cursor misses record " + rowIndex, cursorActual.hasNext());
    }

    public static void assertEquals(File a, File b) {
        try (Path path = new Path()) {
            path.of(a.getAbsolutePath());
            long fda = TestFilesFacadeImpl.INSTANCE.openRO(path.$());
            Assert.assertNotEquals(-1, fda);

            try {
                path.of(b.getAbsolutePath());
                long fdb = TestFilesFacadeImpl.INSTANCE.openRO(path.$());
                Assert.assertNotEquals(-1, fdb);
                try {

                    Assert.assertEquals(Files.length(fda), Files.length(fdb));

                    long bufa = Unsafe.malloc(4096, MemoryTag.NATIVE_DEFAULT);
                    long bufb = Unsafe.malloc(4096, MemoryTag.NATIVE_DEFAULT);

                    long offset = 0;
                    try {

                        while (true) {
                            long reada = Files.read(fda, bufa, 4096, offset);
                            long readb = Files.read(fdb, bufb, 4096, offset);
                            Assert.assertEquals(reada, readb);

                            if (reada == 0) {
                                break;
                            }

                            offset += reada;

                            for (int i = 0; i < reada; i++) {
                                Assert.assertEquals(
                                        Unsafe.getByte(bufa + i),
                                        Unsafe.getByte(bufb + i)
                                );
                            }
                        }
                    } finally {
                        Unsafe.free(bufa, 4096, MemoryTag.NATIVE_DEFAULT);
                        Unsafe.free(bufb, 4096, MemoryTag.NATIVE_DEFAULT);
                    }
                } finally {
                    TestFilesFacadeImpl.INSTANCE.close(fdb);
                }
            } finally {
                TestFilesFacadeImpl.INSTANCE.close(fda);
            }
        }
    }

    public static void assertEquals(File a, CharSequence actual) {
        try (Path path = new Path()) {
            path.of(a.getAbsolutePath());
            long fda = TestFilesFacadeImpl.INSTANCE.openRO(path.$());
            Assert.assertNotEquals(-1, fda);

            try {
                long bufa = Unsafe.malloc(4096, MemoryTag.NATIVE_DEFAULT);
                final long str = toMemory(actual);
                long offset = 0;
                long strp = str;
                try {

                    while (true) {
                        long reada = Files.read(fda, bufa, 4096, offset);

                        if (reada == 0) {
                            break;
                        }

                        for (int i = 0; i < reada; i++) {
                            byte b = Unsafe.getByte(bufa + i);
                            if (b == 13) {
                                continue;
                            }
                            byte bb = Unsafe.getByte(strp);
                            strp++;
                            if (b != bb) {
                                Assert.fail("expected: '" + (char) (bb) + "'(" + bb + ")" + ", actual: '" + (char) (b)
                                        + "'(" + b + ")" + ", at: " + (offset + i - 1));
                            }
                        }

                        offset += reada;
                    }

                    Assert.assertEquals(strp - str, actual.length());
                } finally {
                    Unsafe.free(bufa, 4096, MemoryTag.NATIVE_DEFAULT);
                    Unsafe.free(str, actual.length(), MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                TestFilesFacadeImpl.INSTANCE.close(fda);
            }
        }
    }

    public static void assertEquals(CharSequence expected, Sinkable actual) {
        StringSink sink = getTlSink();
        actual.toSink(sink);
        assertEquals(null, expected, sink);
    }

    public static void assertEquals(CharSequence expected, Utf8Sequence actual) {
        StringSink sink = getTlSink();
        Utf8s.utf8ToUtf16(actual, sink);
        assertEquals(null, expected, sink);
    }

    public static void assertEquals(byte[] expected, Utf8Sequence actual) {
        if (expected == null && actual == null) {
            return;
        }

        if (expected != null && actual == null) {
            Assert.fail("Expected: \n`" + Arrays.toString(expected) + "`but have NULL");
        }

        if (expected == null) {
            Assert.fail("Expected: NULL but have \n`" + actual + "`\n");
        }

        if (expected.length != actual.size()) {
            Assert.fail("Expected size: " + expected.length + ", but have " + actual.size());
        }

        for (int i = 0; i < expected.length; i++) {
            if (expected[i] != actual.byteAt(i)) {
                Assert.fail("Expected byte: " + expected[i] + ", but have " + actual.byteAt(i) + " at index " + i);
            }
        }
    }

    public static void assertEquals(Utf8Sequence expected, Utf8Sequence actual) {
        if (expected == null && actual == null) {
            return;
        }

        if (expected != null && actual == null) {
            Assert.fail("Expected: \n`" + expected + "`\nbut have NULL. ");
        }

        if (expected == null) {
            Assert.fail("Expected: NULL but have \n`" + actual + "`\n");
        }

        if (expected.size() != actual.size()) {
            Assert.assertEquals(expected, actual);
        }

        StringSink sink = getTlSink();
        Utf8s.utf8ToUtf16(expected, sink);
        String expectedStr = sink.toString();
        sink.clear();
        Utf8s.utf8ToUtf16(actual, sink);
        assertEquals(expectedStr, sink);
    }

    public static void assertEquals(CharSequence expected, CharSequence actual) {
        assertEquals(null, expected, actual);
    }

    public static void assertEquals(String message, CharSequence expected, CharSequence actual) {
        if (expected == null && actual == null) {
            return;
        }

        if (expected != null && actual == null) {
            Assert.fail("Expected: \n`" + expected + "`but have NULL");
        }

        if (expected == null) {
            Assert.fail("Expected: NULL but have \n`" + actual + "`\n");
        }

        if (expected.length() != actual.length()) {
            Assert.assertEquals(message, expected, actual);
        }

        for (int i = 0; i < expected.length(); i++) {
            if (expected.charAt(i) != actual.charAt(i)) {
                Assert.assertEquals(message, expected, actual);
            }
        }
    }

    public static void assertEquals(BinarySequence bs, BinarySequence actBs, long actualLen) {
        if (bs == null) {
            Assert.assertNull(actBs);
            Assert.assertEquals(-1, actualLen);
        } else {
            Assert.assertEquals(bs.length(), actBs.length());
            Assert.assertEquals(bs.length(), actualLen);
            for (long l = 0, z = bs.length(); l < z; l++) {
                byte b1 = bs.byteAt(l);
                byte b2 = actBs.byteAt(l);
                if (b1 != b2) {
                    Assert.fail("Failed comparison at [" + l + "], expected: " + b1 + ", actual: " + b2);
                }
                Assert.assertEquals(bs.byteAt(l), actBs.byteAt(l));
            }
        }
    }

    public static void assertEquals(LongList expected, LongList actual) {
        Assert.assertEquals(expected.size(), actual.size());
        for (int i = 0, n = expected.size(); i < n; i++) {
            if (expected.getQuick(i) != actual.getQuick(i)) {
                Assert.assertEquals("index " + i, expected.getQuick(i), actual.getQuick(i));
            }
        }
    }

    public static void assertEquals(IntList expected, IntList actual) {
        Assert.assertEquals(expected.size(), actual.size());
        for (int i = 0, n = expected.size(); i < n; i++) {
            if (expected.getQuick(i) != actual.getQuick(i)) {
                Assert.assertEquals("index " + i, expected.getQuick(i), actual.getQuick(i));
            }
        }
    }

    public static <T> void assertEquals(ObjList<T> expected, ObjList<T> actual) {
        Assert.assertEquals(expected.size(), actual.size());
        for (int i = 0, n = expected.size(); i < n; i++) {
            if (expected.getQuick(i) != actual.getQuick(i)) {
                Assert.assertEquals("index " + i, expected.getQuick(i), actual.getQuick(i));
            }
        }
    }

    public static void assertEquals(
            SqlCompiler compiler, SqlExecutionContext sqlExecutionContext,
            String expectedSql, String actualSql
    ) throws SqlException {
        try (
                RecordCursorFactory f1 = compiler.compile(expectedSql, sqlExecutionContext).getRecordCursorFactory();
                RecordCursorFactory f2 = compiler.compile(actualSql, sqlExecutionContext).getRecordCursorFactory();
                RecordCursor c1 = f1.getCursor(sqlExecutionContext);
                RecordCursor c2 = f2.getCursor(sqlExecutionContext)
        ) {
            assertEquals(c1, f1.getMetadata(), c2, f2.getMetadata(), true);
        }
    }

    public static void assertEquals(ArrayView expected, ArrayView actual) {
        if (expected == null) {
            Assert.assertNull("expected NULL array", actual);
            return;
        }
        Assert.assertNotNull("expected NON-NULL array", actual);
        // Check that the number of dimensions matches
        final int expectedDimCount = expected.getDimCount();
        Assert.assertEquals("Array dimensionality mismatch", expectedDimCount, actual.getDimCount());
        if (expectedDimCount == 0) {
            return;
        }
        // Check if each dimension has the same length
        for (int i = 0; i < expectedDimCount; i++) {
            Assert.assertEquals(expected.getDimLen(i), actual.getDimLen(i));
        }
        // Compare elements using flat indexing
        assertEqualsRecursive(expected, actual, 0, 0, 0);
    }

    public static void assertEqualsExactOrder(
            RecordCursor cursorExpected, RecordMetadata metadataExpected,
            RecordCursor cursorActual, RecordMetadata metadataActual, boolean genericStringMatch
    ) {
        assertEquals(metadataExpected, metadataActual, genericStringMatch);
        Record r = cursorExpected.getRecord();
        Record l = cursorActual.getRecord();
        long rowIndex = 0;
        while (cursorExpected.hasNext()) {
            if (!cursorActual.hasNext()) {
                Assert.fail("Actual cursor does not have record at " + rowIndex);
            }
            rowIndex++;
            assertColumnValues(metadataExpected, metadataActual, l, r, rowIndex, genericStringMatch);
        }

        Assert.assertFalse("Expected cursor misses record " + rowIndex, cursorActual.hasNext());
    }

    public static void assertEqualsExactOrder(
            SqlCompiler compiler, SqlExecutionContext sqlExecutionContext,
            String expectedSql, String actualSql
    ) throws SqlException {
        try (RecordCursorFactory f1 = compiler.compile(expectedSql, sqlExecutionContext).getRecordCursorFactory();
             RecordCursorFactory f2 = compiler.compile(actualSql, sqlExecutionContext).getRecordCursorFactory();
             RecordCursor c1 = f1.getCursor(sqlExecutionContext); RecordCursor c2 = f2.getCursor(sqlExecutionContext)
        ) {
            assertEqualsExactOrder(c1, f1.getMetadata(), c2, f2.getMetadata(), true);
        }
    }

    public static void assertEqualsIgnoreCase(CharSequence expected, CharSequence actual) {
        assertEqualsIgnoreCase(null, expected, actual);
    }

    public static void assertEqualsIgnoreCase(String message, CharSequence expected, CharSequence actual) {
        if (expected == null && actual == null) {
            return;
        }

        if (expected != null && actual == null) {
            Assert.fail("Expected: \n`" + expected + "`but have NULL");
        }

        if (expected == null) {
            Assert.fail("Expected: NULL but have \n`" + actual + "`\n");
        }

        if (expected.length() != actual.length()) {
            Assert.assertEquals(message, expected, actual);
        }

        for (int i = 0; i < expected.length(); i++) {
            if (Character.toLowerCase(expected.charAt(i)) != Character.toLowerCase(actual.charAt(i))) {
                Assert.assertEquals(message, expected, actual);
            }
        }
    }

    public static void assertEventually(EventualCode assertion) throws Exception {
        assertEventually(assertion, 60);
    }

    /**
     * Runs {@code assertion} until it completes, for up to 30 seconds, retrying the failures
     * of {@code exceptionTypesToCatch} and of {@link AssertionError}. It leaves the caller's
     * set as it was.
     */
    public static void assertEventually(EventualCode assertion, Set<Class<?>> exceptionTypesToCatch) throws Exception {
        final Set<Class<?>> types = new HashSet<>(exceptionTypesToCatch);
        types.add(AssertionError.class);
        assertEventually(assertion, 30, types);
    }

    /**
     * Runs {@code assertion} until it completes, for up to {@code timeoutSeconds}. A failure of
     * one of {@code exceptionTypesToCatch}, or of a subclass, makes it try again; that includes
     * errors such as {@link AssertionError} when the caller lists them. Any other failure, and
     * the last one when the time is up, goes to the caller.
     */
    public static void assertEventually(EventualCode assertion, int timeoutSeconds, Set<Class<?>> exceptionTypesToCatch) throws Exception {
        long maxSleepingTimeMillis = 1000;
        long nextSleepingTimeMillis = 10;
        long startTime = System.nanoTime();
        long deadline = startTime + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        for (; ; ) {
            try {
                assertion.run();
                return;
            } catch (Throwable error) {
                if (!isInstanceOfAny(exceptionTypesToCatch, error) || System.nanoTime() >= deadline) {
                    throw error;
                }
            }
            Os.sleep(nextSleepingTimeMillis);
            nextSleepingTimeMillis = Math.min(maxSleepingTimeMillis, nextSleepingTimeMillis << 1);
        }
    }

    public static void assertEventually(EventualCode assertion, int timeoutSeconds) throws Exception {
        long maxSleepingTimeMillis = 1000;
        long nextSleepingTimeMillis = 10;
        long startTime = System.nanoTime();
        long deadline = startTime + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        for (; ; ) {
            try {
                assertion.run();
                return;
            } catch (AssertionError error) {
                if (System.nanoTime() >= deadline) {
                    throw error;
                }
            }
            Os.sleep(nextSleepingTimeMillis);
            nextSleepingTimeMillis = Math.min(maxSleepingTimeMillis, nextSleepingTimeMillis << 1);
        }
    }

    public static void assertException(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            CharSequence sql,
            CharSequence expectedMessage,
            int expectedPosition,
            MutableCharSink<?> sink
    ) throws SqlException {
        try {
            assertException(
                    engine,
                    sqlExecutionContext,
                    false,
                    sql,
                    sink
            );
            Assert.fail();
        } catch (CairoException | SqlException e) {
            assertContains(e.getMessage(), expectedMessage);
            Assert.assertEquals(expectedPosition, e.getPosition());
        }
    }

    public static void assertException(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            boolean fullFatJoins,
            CharSequence sql,
            MutableCharSink<?> sink
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(fullFatJoins);
            CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
            if (cq.getRecordCursorFactory() != null) {
                try (
                        RecordCursorFactory factory = cq.getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    sink.clear();
                    Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        // ignore the output, we're looking for an error
                        println(record, factory.getMetadata(), sink);
                        sink.clear();
                    }
                }
            } else if (cq.getOperation() != null) {
                try (
                        Operation op = cq.getOperation();
                        OperationFuture fut = op.execute(sqlExecutionContext, null)
                ) {
                    fut.await();
                }
            } else {
                // make sure to close update/insert operation
                try (
                        UpdateOperation ignore = cq.getUpdateOperation();
                        InsertOperation ignored = cq.popInsertOperation()
                ) {
                    CairoEngine.execute(compiler, sql, sqlExecutionContext, null);
                }
            }
        }
        Assert.fail("SQL statement should have failed");
    }

    /**
     * Asserts that the factory tree, walked down the base factories, contains an instance of the
     * expected class. Pinning the factory keeps a test honest: the reduce phase follows from the
     * factory the optimizer picks, so a query that quietly moved to a different one would still
     * run, still pass, and cover nothing.
     */
    public static void assertFactoryInTree(RecordCursorFactory factory, Class<?> expected) {
        assertFactoryInTree(factory, expected, null);
    }

    public static void assertFactoryInTree(RecordCursorFactory factory, Class<?> expected, @Nullable CharSequence context) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (expected.isInstance(f)) {
                return;
            }
        }
        Assert.fail("expected " + expected.getSimpleName() + " in the factory tree, but top was "
                + factory.getClass().getSimpleName() + (context != null ? ": " + context : ""));
    }

    public static void assertFileContentsEquals(Path expected, Path actual) throws IOException {
        try (BufferedInputStream expectedStream = new BufferedInputStream(new FileInputStream(expected.toString()));
             BufferedInputStream actualStream = new BufferedInputStream(new FileInputStream(actual.toString()))
        ) {
            int byte1, byte2;
            long length = 0;
            do {
                length++;
                byte1 = expectedStream.read();
                byte2 = actualStream.read();
            } while (byte1 == byte2 && byte1 > 0);

            if (byte1 != byte2) {
                Assert.fail("Files are different at offset " + (length - 1));
            }
        }
    }

    public static void assertIndexBlockCapacity(CairoEngine engine, String tableName, String columnName) {

        engine.releaseAllReaders();
        TableToken tt = engine.verifyTableName(tableName);
        try (TableReader rdr = engine.getReader(tt)) {
            TableReaderMetadata metadata = rdr.getMetadata();
            int symIndex = metadata.getColumnIndex(columnName);

            if (metadata.isColumnIndexed(symIndex)) {
                int expectedCapacity = metadata.getIndexValueBlockCapacity(symIndex);

                for (int partitionIndex = 0; partitionIndex < rdr.getPartitionCount(); partitionIndex++) {
                    IndexReader indexReader =
                            rdr.getIndexReader(0, symIndex, IndexReader.DIR_BACKWARD);
                    Assert.assertEquals(expectedCapacity, indexReader.getValueBlockCapacity() + 1);
                }
            }
        }
    }

    public static void assertInterruptedWaitDoesNotSpin(
            String operation,
            Runnable wait,
            @NotNull Object waitBlocker,
            Runnable release
    ) throws Exception {
        assertInterruptedWaitDoesNotSpin(operation, wait, waitBlocker, null, release);
    }

    public static void assertInterruptedWaitDoesNotSpin(
            String operation,
            Runnable wait,
            @NotNull Object waitBlocker,
            @Nullable EventualCode waitReady,
            Runnable release
    ) throws Exception {
        assertWaitDoesNotSpin(operation, wait, waitBlocker, waitReady, release, true);
    }

    public static void assertInterruptedWaitTimesOutWithoutSpin(
            String operation,
            long timeoutNanos,
            BooleanSupplier timedWait,
            BooleanSupplier releasedWait,
            Runnable release
    ) throws Exception {
        try (ThreadMetricsScope<ThreadMXBean> scope = threadCpuTimeScope()) {
            assertInterruptedWaitTimesOutWithoutSpin0(
                    scope.getBean(),
                    operation,
                    timeoutNanos,
                    timedWait,
                    releasedWait,
                    release
            );
        }
    }

    // When the runnable throws, LeakCheck.close() still runs and try-with-resources
    // attaches any leak assertion to the original exception as suppressed (JLS 14.20.3),
    // so a failing test surfaces failure-path leaks without masking the original error.
    public static void assertMemoryLeak(LeakProneCode runnable) throws Exception {
        try (LeakCheck check = new LeakCheck()) {
            runnable.run();
        }
    }

    public static void assertNonInterruptedWaitDoesNotSpin(
            String operation,
            Runnable wait,
            @NotNull Object waitBlocker,
            Runnable release
    ) throws Exception {
        assertWaitDoesNotSpin(operation, wait, waitBlocker, null, release, false);
    }

    /**
     * Asserts that the first parallel factory in the tree holds no per-worker slots. Call it once
     * the cursor is closed, so the frame sequence has been awaited and no worker is inside a locked
     * section. A reducer that acquires a slot and then throws before entering the try that releases
     * it leaves the slot held forever: {@link io.questdb.griffin.engine.PerWorkerLocks} has no reset
     * and the atom belongs to the factory, so every later execution of the same cached factory finds
     * one slot fewer, until the workers spin for a slot nobody will release.
     * <p>
     * An atom that holds no locks at all reports -1 and fails here rather than passing for the wrong
     * reason.
     *
     * @param factory the compiled factory, executed at least once and with its cursor closed
     * @param context what is being asserted, for the failure message
     */
    public static void assertNoSlotLeak(RecordCursorFactory factory, CharSequence context) {
        Assert.assertEquals(
                "worker slot leaked: " + context,
                0,
                findPerWorkerLocks(factory, context).getAcquiredSlotCount()
        );
    }

    /**
     * Compiles the query once and executes the same factory twice. A worker must acquire a slot
     * before the owner can reduce, and both executions must report the expected memory breach. Each execution verifies exact slot balance after close; the second also observes that the cached
     * factory remains reusable after the first failure without depending on a concrete factory class.
     */
    public static void assertNoSlotLeakOnBreach(
            SqlCompiler compiler,
            SqlExecutionContext ctx,
            String query
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
            final PerWorkerLocks locks = findPerWorkerLocks(factory, query);
            for (int i = 0; i < 2; i++) {
                // A fresh latch per execution, so the acquisition it records is this execution's.
                // An atom that owns no locks never reaches here, which is what stops a plan that
                // quietly stopped cloning per-worker state from passing.
                final CountDownLatch acquired = new CountDownLatch(1);
                locks.setTestAcquireLatch(acquired);
                try {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        //noinspection StatementWithEmptyBody
                        while (cursor.hasNext()) {
                            // drain until breach
                        }
                        Assert.fail("expected per-query memory breach for: " + query);
                    } catch (CairoException e) {
                        Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                        assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    }
                    assertNoSlotLeak(factory, query);
                    // The latch is the tally: a worker counts it down as it takes a slot, so a
                    // latch still standing means no worker ever entered the path under test and the
                    // zero above would be zero for the wrong reason. It also catches a pool trimmed
                    // below the work-stealing threshold, where the owner reduces every frame itself
                    // and no worker ever gets a chance to take a slot.
                    Assert.assertEquals(
                            "no worker acquired a slot for: " + query,
                            0,
                            acquired.getCount()
                    );
                } finally {
                    locks.setTestAcquireLatch(null);
                }
            }
        }
    }

    /**
     * Asserts that a {@code CharSequence} does NOT contain another {@code CharSequence}.
     *
     * @param sequence the {@code CharSequence} to check.
     * @param term     the {@code CharSequence} to search for (and assert its absence).
     * @see #assertNotContains(String, CharSequence, CharSequence)
     */
    public static void assertNotContains(CharSequence sequence, CharSequence term) {
        assertNotContains(null, sequence, term);
    }

    /**
     * Asserts that a {@code CharSequence} does NOT contain another {@code CharSequence}.
     * <p>
     * Fails if the {@code term} is empty (""), because the convention established by
     * {@link #assertContains(String, CharSequence, CharSequence)} considers an empty
     * term to be contained within any sequence.
     * </p>
     *
     * @param message  the identifying message for the {@link AssertionError} (<code>null</code> okay)
     * @param sequence the {@code CharSequence} to check.
     * @param term     the {@code CharSequence} to search for (and assert its absence).
     */
    public static void assertNotContains(String message, CharSequence sequence, CharSequence term) {
        if (term.isEmpty()) {
            String formatted = "";
            if (message != null) {
                formatted = message + " ";
            }
            Assert.fail(formatted + "Cannot assert that sequence does not contain an empty term; an empty term is always considered contained by definition.");
        }

        if (!Chars.contains(sequence, term)) {
            return;
        }

        String formatted = "";
        if (message != null) {
            formatted = message + " ";
        }
        Assert.fail(formatted + "Expected sequence <" + sequence + "> to NOT contain term <" + term + "> but it did.");
    }

    /**
     * Asserts that {@code configurationClass}, a wrapper around another
     * {@link WorkerPoolConfiguration}, overrides every method of that interface, so that no
     * method falls back to the interface default and drops the delegate's value. A method the
     * class inherits from a superclass counts as an override. {@code isLegacy()} is exempt: its
     * default derives from {@code getWorkerPoolMode()}.
     */
    public static void assertOverridesWorkerPoolConfiguration(Class<? extends WorkerPoolConfiguration> configurationClass) {
        final ArrayList<String> notOverridden = new ArrayList<>();
        for (Method method : WorkerPoolConfiguration.class.getMethods()) {
            if (Modifier.isStatic(method.getModifiers()) || method.getName().equals("isLegacy")) {
                continue;
            }
            final Method resolved;
            try {
                resolved = configurationClass.getMethod(method.getName(), method.getParameterTypes());
            } catch (NoSuchMethodException e) {
                throw new AssertionError(e);
            }
            if (resolved.getDeclaringClass().isInterface()) {
                notOverridden.add(method.getName());
            }
        }
        notOverridden.sort(null);
        Assert.assertEquals(
                configurationClass.getName() + " leaves WorkerPoolConfiguration methods to interface defaults",
                "[]",
                notOverridden.toString()
        );
    }

    /**
     * Cross-checks every WAL table's reported physical row count against its designated timestamp
     * column's actual on-disk file length. {@link TableReader#getPartitionPhysicalRowCount} is pure
     * {@code _geometry}/{@code _txn} bookkeeping - never itself read back from the files a commit wrote -
     * so a bug that mis-publishes it (an undergrown commit, a stale carry-forward after a rewrite) leaves
     * the file the writer actually produced as the only independent witness. The timestamp column is
     * fixed-width and always present, so its file length in rows is an exact floor: a shorter file than
     * the row count claims means the claim is wrong. Skips non-WAL and non-partitioned tables, and any
     * partition already converted to parquet - this bookkeeping only exists on the native, composite
     * write path, and a parquet partition's native column files are gone by design.
     */
    public static void assertPhysicalRowCountsMatchFiles(CairoEngine engine) {
        final ObjHashSet<TableToken> tableTokens = new ObjHashSet<>();
        engine.getTableTokens(tableTokens, false);
        final FilesFacade ff = engine.getConfiguration().getFilesFacade();
        for (int i = 0, n = tableTokens.size(); i < n; i++) {
            final TableToken tableToken = tableTokens.get(i);
            if (!tableToken.isWal()) {
                continue;
            }
            try (TableReader reader = engine.getReader(tableToken)) {
                if (!PartitionBy.isPartitioned(reader.getPartitionedBy())) {
                    continue;
                }
                final TableReaderMetadata metadata = reader.getMetadata();
                final int timestampIndex = metadata.getTimestampIndex();
                if (timestampIndex < 0) {
                    continue;
                }
                final CharSequence columnName = metadata.getColumnName(timestampIndex);
                final int writerIndex = metadata.getWriterIndex(timestampIndex);
                for (int p = 0, partitionCount = reader.getPartitionCount(); p < partitionCount; p++) {
                    if (reader.getTxFile().isPartitionParquet(p)) {
                        continue;
                    }
                    final long physicalRowCount = reader.getPartitionPhysicalRowCount(p);
                    if (physicalRowCount <= 0) {
                        continue;
                    }
                    final long partitionTimestamp = reader.getTxFile().getPartitionTimestampByIndex(p);
                    final long partitionNameTxn = reader.getTxFile().getPartitionNameTxn(p);
                    final long columnNameTxn = reader.getColumnVersionReader().getColumnNameTxn(partitionTimestamp, writerIndex);
                    final Path path = Path.getThreadLocal(engine.getConfiguration().getDbRoot()).concat(tableToken);
                    TableUtils.setPathForNativePartition(
                            path, metadata.getTimestampType(), reader.getPartitionedBy(), partitionTimestamp, partitionNameTxn
                    );
                    final long fileSize = ff.length(TableUtils.dFile(path, columnName, columnNameTxn));
                    final long minBytes = physicalRowCount * Long.BYTES;
                    Assert.assertTrue(
                            "physical row count exceeds ts column file size [table=" + tableToken.getTableName() +
                                    ", partitionIndex=" + p + ", partitionTimestamp=" + partitionTimestamp +
                                    ", physicalRowCount=" + physicalRowCount + ", minBytes=" + minBytes +
                                    ", fileSize=" + fileSize + ']',
                            fileSize >= minBytes
                    );
                }
            }
        }
    }

    /**
     * Asserts the {@link Utf8Sequence#ptr()} contract: a sequence that reports an off-heap address keeps
     * its UTF-8 bytes there. Hash maps, the QWP egress and regex functions copy or hash {@code size()}
     * bytes from {@code ptr()} instead of calling {@code byteAt()}, so a sequence that reports any other
     * address hands them the wrong bytes.
     */
    public static void assertPtrCompliance(@Nullable Utf8Sequence utf8Sequence) {
        if (utf8Sequence == null) {
            return;
        }
        final long ptr = utf8Sequence.ptr();
        final int size = utf8Sequence.size();
        if (ptr == -1 || size == 0) {
            return;
        }
        if (ptr <= 0) {
            Assert.fail("ptr() is not an address [class=" + utf8Sequence.getClass().getName() + ", ptr=" + ptr + ", size=" + size + ']');
        }
        for (int i = 0; i < size; i++) {
            if (Unsafe.getByte(ptr + i) != utf8Sequence.byteAt(i)) {
                Assert.fail("ptr() does not address the bytes of the sequence [class=" + utf8Sequence.getClass().getName()
                        + ", index=" + i + ", size=" + size + ']');
            }
        }
    }

    public static void assertReader(CharSequence expected, TableReader reader, MutableUtf16Sink sink) {
        try (TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)) {
            assertCursor(expected, cursor, reader.getMetadata(), true, sink);
        }
    }

    public static void assertResponse(HttpClient.Request request, int expectedStatusCode, String expectedHttpResponse) {
        try (HttpClient.ResponseHeaders responseHeaders = request.send()) {
            responseHeaders.await();
            assertEquals(String.valueOf(expectedStatusCode), responseHeaders.getStatusCode());
            HttpUtils.assertChunkedBody(responseHeaders, expectedHttpResponse);
        }
    }

    /**
     * Asserts that the actual lines are the same as the expected lines in the reverse order.
     * For example, assertion with expected: "123\n456\n789\n" and actual: "789\n456\n123\n" passes.
     * This method expects for the char sequences to end up with a newline character.
     */
    public static void assertReverseLinesEqual(@Nullable String message, CharSequence expected, CharSequence actual) {
        String cleanMessage = message == null ? "" : message;
        if (expected == null && actual == null) {
            return;
        }

        if (expected != null && actual == null) {
            Assert.fail(cleanMessage + "expected:<" + expected + "> but was: NULL");
        }

        if (expected == null) {
            Assert.fail(cleanMessage + "expected: NULL but was:<" + actual + ">");
        }

        if (expected.length() != actual.length()) {
            Assert.fail(cleanMessage + "expected:<" + reverseLines(expected) + "> but was:<" + actual + ">");
        }

        if (expected.isEmpty()) {
            // If expected is empty, so is actual here (otherwise it would have failed the last condition).
            return;
        }

        if (expected.charAt(expected.length() - 1) != '\n') {
            Assert.fail(cleanMessage + "expected must end up with a newline character");
        }

        if (actual.charAt(actual.length() - 1) != '\n') {
            Assert.fail(cleanMessage + "actual must end up with a newline character");
        }

        int expLo = expected.length();
        int actHi = -1;
        final int actLen = actual.length();
        while (expLo != 0) {
            int idx = Chars.lastIndexOf(expected, 0, expLo - 1, '\n');
            final int len = expLo - idx - 1;
            expLo = idx + 1;

            final int actLo = actHi + 1;
            idx = Chars.indexOf(actual, actLo, actLen, '\n');
            if (idx == -1 || idx - actHi != len) {
                Assert.fail(cleanMessage + "expected:<" + reverseLines(expected) + "> but was:<" + actual + ">");
            }
            actHi = idx;

            for (int j = 0; j < len; j++) {
                if (expected.charAt(expLo + j) != actual.charAt(actLo + j)) {
                    Assert.fail(cleanMessage + "expected:<" + reverseLines(expected) + "> but was:<" + actual + ">");
                }
            }
        }

        if (actHi != actLen - 1) {
            Assert.fail(cleanMessage + "expected:<" + reverseLines(expected) + "> but was:<" + actual + ">");
        }
    }

    public static void assertSqlCursors(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            CharSequence expected,
            CharSequence actual,
            Log log
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            assertSqlCursors(compiler, sqlExecutionContext, expected, actual, log);
        }
    }

    public static void assertSqlCursors(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            CharSequence expected,
            CharSequence actual,
            Log log,
            boolean genericStringMatch
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            assertSqlCursors(compiler, sqlExecutionContext, expected, actual, log, genericStringMatch);
        }
    }

    public static void assertSqlCursors(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            CharSequence expected,
            CharSequence actual,
            Log log
    ) throws SqlException {
        assertSqlCursors(compiler, sqlExecutionContext, expected, actual, log, false);
    }

    public static void assertSqlCursors(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            CharSequence expected,
            CharSequence actual,
            Log log,
            boolean genericStringMatch
    ) throws SqlException {
        try (
                RecordCursorFactory factory = compiler.compile(expected, sqlExecutionContext).getRecordCursorFactory();
                RecordCursorFactory factory2 = compiler.compile(actual, sqlExecutionContext).getRecordCursorFactory()
        ) {
            try (
                    RecordCursor cursor1 = factory.getCursor(sqlExecutionContext);
                    RecordCursor cursor2 = factory2.getCursor(sqlExecutionContext)
            ) {
                assertEquals(cursor1, factory.getMetadata(), cursor2, factory2.getMetadata(), genericStringMatch);
            } catch (AssertionError e) {
                log.error().$(e).$();
                try (
                        RecordCursor expectedCursor = factory.getCursor(sqlExecutionContext);
                        RecordCursor actualCursor = factory2.getCursor(sqlExecutionContext)
                ) {
                    logCursors(log, expectedCursor, factory.getMetadata(), actualCursor, factory2.getMetadata());
                } catch (Throwable th) {
                    e.addSuppressed(th);
                }
                throw e;
            }
        }
    }

    public static void assertSqlCursors(
            QuestDBTestNode node,
            ObjList<QuestDBTestNode> nodes,
            String expected,
            String actual,
            Log log,
            boolean genericStringMatch
    ) throws SqlException {
        try (
                SqlCompiler compiler = node.getEngine().getSqlCompiler();
                RecordCursorFactory factory = compiler.compile(expected, node.getSqlExecutionContext()).getRecordCursorFactory()
        ) {
            for (int i = 0, n = nodes.size(); i < n; i++) {
                final QuestDBTestNode dbNode = nodes.get(i);
                try (
                        SqlCompiler compiler2 = dbNode.getEngine().getSqlCompiler();
                        RecordCursorFactory factory2 = compiler2.compile(actual, dbNode.getSqlExecutionContext()).getRecordCursorFactory()
                ) {
                    try (
                            RecordCursor cursor1 = factory.getCursor(node.getSqlExecutionContext());
                            RecordCursor cursor2 = factory2.getCursor(dbNode.getSqlExecutionContext())
                    ) {
                        assertEquals(cursor1, factory.getMetadata(), cursor2, factory2.getMetadata(), genericStringMatch);
                    } catch (AssertionError e) {
                        log.error().$(e).$();
                        try (
                                RecordCursor expectedCursor = factory.getCursor(node.getSqlExecutionContext());
                                RecordCursor actualCursor = factory2.getCursor(dbNode.getSqlExecutionContext())
                        ) {
                            logCursors(log, expectedCursor, factory.getMetadata(), actualCursor, factory2.getMetadata());
                        } catch (Throwable th) {
                            e.addSuppressed(th);
                        }
                        throw e;
                    }
                }
            }
        }
    }

    public static void assertSqlWithTypes(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            CharSequence sql,
            MutableUtf16Sink sink,
            CharSequence expected
    ) throws SqlException {
        printSqlWithTypes(compiler, sqlExecutionContext, sql, sink);
        assertEquals(expected, sink);
    }

    // A VARCHAR value flagged ASCII must be ASCII.
    public static void assertVarcharAsciiCompliance(RecordMetadata metadata, Record record) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (metadata.getColumnType(i) == ColumnType.VARCHAR) {
                assertAsciiCompliance(record.getVarcharA(i));
            }
        }
    }

    public static void assertViewState(boolean expectedInvalid, ViewState viewState) {
        assertNotNull(viewState);
        try {
            viewState.lockForRead();
            Assert.assertEquals(expectedInvalid, viewState.isInvalid());
        } finally {
            viewState.unlockAfterRead();
        }
    }

    /**
     * Skips the calling test unless {@link #runOnOneCpu(LeakProneCode)} lowers the CPU count a
     * thread sees from at least {@code minCpuCount} to 1. Thread CPU sets apply on Linux only, and
     * both the calling thread's CPU set and the JVM's CPU count must hold {@code minCpuCount} CPUs:
     * a CPU quota caps the JVM's count below the CPU set.
     */
    public static void assumeRestrictableToOneCpu(int minCpuCount) throws IOException {
        Assume.assumeTrue("thread CPU sets apply on Linux only", Os.isLinux());
        Assume.assumeTrue("needs at least " + minCpuCount + " allowed CPUs", getThreadAllowedCpus().length >= minCpuCount);
        Assume.assumeTrue(
                "needs a JVM CPU count of at least " + minCpuCount,
                Runtime.getRuntime().availableProcessors() >= minCpuCount
        );
    }

    public static void await(CyclicBarrier barrier) {
        try {
            barrier.await();
        } catch (Throwable ignore) {
        }
    }

    public static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (Throwable ignore) {
        }
    }

    // Useful for debugging
    @SuppressWarnings("unused")
    public static long beHexToLong(String hex) {
        return Long.parseLong(reverseBeHex(hex), 16);
    }

    // Useful for debugging
    @SuppressWarnings("unused")
    public static String beHexToTs(String hex, TimestampDriver driver) {
        long l = beHexToLong(hex);
        return driver.toUSecString(l);
    }

    /**
     * Generates a cartesian product from multiple sets of values.
     * <p>
     * This utility method creates all possible combinations of elements where each combination
     * takes exactly one element from each input set. It's primarily used to generate comprehensive
     * test parameters for parameterized tests.
     * <p>
     * Example usage:
     * <pre>{@code
     * Object[][] parameters = cartesianProduct(new Object[][]{
     *     JoinType.values(),     // First set: all join types
     *     {true, false},         // Second set: boolean values
     *     LimitType.values(),    // Third set: all limit types
     *     {true, false}          // Fourth set: more boolean values
     * });
     * }</pre>
     *
     * @param values A non-empty array of arrays, where each inner array represents a set of values.
     *               None of the inner arrays can be empty.
     * @return A two-dimensional array containing all possible combinations of the input values,
     * where each row is one combination.
     * @throws AssertionError If the input array is empty or any inner array is empty
     */
    public static Object[][] cartesianProduct(@NotNull Object[][] values) {
        if (values.length == 0) {
            throw new AssertionError("Expected at least one set of values");
        }
        return cartesianProduct(values, 0);
    }

    public static int connect(long fd, long sockAddr) {
        Assert.assertTrue(fd > -1);
        // clients may run out of ephemeral ports, that are still lingering
        // enable port reuse to avoid WSAEADDRINUSE(10048)
        Net.setReusePort(fd);
        Net.setReuseAddress(fd);
        return Net.connect(fd, sockAddr);
    }

    public static long connectAddrInfo(long fd, long sockAddrInfo) {
        Assert.assertTrue(fd > -1);
        return Net.connectAddrInfo(fd, sockAddrInfo);
    }

    public static void copyDirectory(Path src, Path dst, int dirMode) {
        if (Files.mkdirs(dst, dirMode) != 0) {
            Assert.fail("Cannot create " + dst + ". Error: " + Os.errno());
        }
        FilesFacade ff = TestFilesFacadeImpl.INSTANCE;
        Assert.assertEquals(0, ff.copyRecursive(src, dst, dirMode));
    }

    public static void copyMimeTypes(String targetDir) throws IOException {
        try (InputStream stream = Files.class.getResourceAsStream("/io/questdb/site/conf/mime.types")) {
            Assert.assertNotNull(stream);
            final File target = new File(targetDir, "conf/mime.types");
            Assert.assertTrue(target.getParentFile().mkdirs());
            try (FileOutputStream fos = new FileOutputStream(target)) {
                byte[] buffer = new byte[1024 * 1204];
                int len;
                while ((len = stream.read(buffer)) > 0) {
                    fos.write(buffer, 0, len);
                }
            }
        }
    }

    /**
     * Copies the section of {@code fileName} ({@code _txn}, {@code _cv} or {@code _meta}) saved in a table's
     * save point generation into the file {@code dst}, which the file readers can load.
     */
    public static void copySavePointSection(FilesFacade ff, CharSequence dbRoot, TableToken tt, int generation, String fileName, LPSZ dst) {
        try (Path p = new Path()) {
            final long[] section = savePointSection(ff, p, dbRoot, tt, generation, fileName);
            final long srcFd = ff.openRO(p.$());
            final long dstFd = ff.openRW(dst, CairoConfiguration.O_NONE);
            try {
                Assert.assertTrue("must open " + p + " and " + dst, srcFd > -1 && dstFd > -1);
                Assert.assertTrue(ff.truncate(dstFd, 0));
                Assert.assertEquals(section[1], ff.copyData(srcFd, dstFd, section[0], 0, section[1]));
            } finally {
                ff.close(dstFd);
                ff.close(srcFd);
            }
        }
    }

    /**
     * The number of times {@code part} occurs in {@code text}, without overlaps.
     */
    public static int countOccurrences(String text, String part) {
        int count = 0;
        for (int i = text.indexOf(part); i > -1; i = text.indexOf(part, i + part.length())) {
            count++;
        }
        return count;
    }

    public static void createPopulateTable(
            SqlCompiler compiler, SqlExecutionContext sqlExecutionContext, TableModel tableModel,
            int totalRows, String startDate, int partitionCount
    ) throws NumericException, SqlException {
        createPopulateTable(
                tableModel.getTableName(),
                compiler,
                sqlExecutionContext,
                tableModel,
                totalRows,
                startDate,
                partitionCount
        );
    }

    public static void createPopulateTable(
            CharSequence tableName,
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            TableModel tableModel,
            int totalRows,
            String startDate,
            int partitionCount
    ) throws NumericException, SqlException {
        CairoEngine.execute(
                compiler,
                createPopulateTableStmt(tableName, tableModel, totalRows, startDate, partitionCount),
                sqlExecutionContext,
                null
        );
    }

    public static String createPopulateTableStmt(
            CharSequence tableName,
            TableModel tableModel,
            int totalRows,
            String startDate,
            int partitionCount
    ) throws NumericException {
        int timestampType = TableUtils.getTimestampType(tableModel);
        TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        long fromTimestamp = driver.parseFloorLiteral(startDate);
        int partitionBy = tableModel.getPartitionBy();
        long increment = partitionIncrement(
                driver,
                partitionBy,
                fromTimestamp,
                totalRows,
                partitionCount
        );
        if (PartitionBy.isPartitioned(partitionBy)) {
            final TimestampDriver.PartitionAddMethod partitionAddMethod =
                    PartitionBy.getPartitionAddMethod(
                            timestampType,
                            partitionBy
                    );
            assert partitionAddMethod != null;
            long toTs = partitionAddMethod.calculate(fromTimestamp, partitionCount) - fromTimestamp - driver.fromSeconds(1);
            increment = totalRows > 0 ? Math.max(toTs / totalRows, 1) : 0;
        }

        StringBuilder sql = new StringBuilder();
        StringBuilder indexes = new StringBuilder();
        sql.append("create atomic table ").append(tableName).append(" as (").append(Misc.EOL).append("select").append(Misc.EOL);
        for (int i = 0; i < tableModel.getColumnCount(); i++) {
            int colType = ColumnType.tagOf(tableModel.getColumnType(i));
            CharSequence colName = tableModel.getColumnName(i);
            switch (colType) {
                case ColumnType.INT:
                    sql.append("cast(x as int) ").append(colName);
                    break;
                case ColumnType.STRING:
                    sql.append("CAST(x as STRING) ").append(colName);
                    break;
                case ColumnType.VARCHAR:
                    sql.append("CAST(x as VARCHAR) ").append(colName);
                    break;
                case ColumnType.LONG:
                    sql.append("x ").append(colName);
                    break;
                case ColumnType.DOUBLE:
                    sql.append("x / 1000.0 ").append(colName);
                    break;
                case ColumnType.TIMESTAMP:
                    sql.append("CAST(").append(fromTimestamp).append("L AS ").append(ColumnType.nameOf(timestampType)).append(") + x * ")
                            .append(increment).append("  ").append(colName);
                    break;
                case ColumnType.SYMBOL:
                    sql.append("rnd_symbol(4,4,4,2) ").append(colName);
                    if (tableModel.isIndexed(i)) {
                        indexes.append(",index(").append(colName).append(") ");
                    }
                    break;
                case ColumnType.BOOLEAN:
                    sql.append("rnd_boolean() ").append(colName);
                    break;
                case ColumnType.FLOAT:
                    sql.append("CAST(x / 1000.0 AS FLOAT) ").append(colName);
                    break;
                case ColumnType.DATE:
                    sql.append("CAST(").append(fromTimestamp).append("L AS DATE) ").append(colName);
                    break;
                case ColumnType.LONG256:
                    sql.append("CAST(x AS LONG256) ").append(colName);
                    break;
                case ColumnType.BYTE:
                    sql.append("CAST(x AS BYTE) ").append(colName);
                    break;
                case ColumnType.CHAR:
                    sql.append("CAST(x AS CHAR) ").append(colName);
                    break;
                case ColumnType.SHORT:
                    sql.append("CAST(x AS SHORT) ").append(colName);
                    break;
                case ColumnType.IPv4:
                    sql.append("CAST(x AS IPv4) ").append(colName);
                    break;
                default:
                    throw new UnsupportedOperationException();
            }
            if (i < tableModel.getColumnCount() - 1) {
                sql.append("," + Misc.EOL);
            }
        }

        sql.append(Misc.EOL + "from long_sequence(").append(totalRows).append(")");
        sql.append(")" + Misc.EOL);
        sql.append(indexes);
        if (tableModel.getTimestampIndex() != -1) {
            CharSequence timestampCol = tableModel.getColumnName(tableModel.getTimestampIndex());
            sql.append(" timestamp(").append(timestampCol).append(")");
        }
        if (PartitionBy.isPartitioned(tableModel.getPartitionBy())) {
            sql.append(" Partition By ").append(PartitionBy.toString(tableModel.getPartitionBy()));
        }

        if (tableModel.isWalEnabled()) {
            sql.append(" WAL ");
        }
        return sql.toString();
    }

    public static SqlExecutionContext createSqlExecutionCtx(CairoEngine engine) {
        return new SqlExecutionContextImpl(engine, 1)
                .with(
                        engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        null
                );
    }

    public static SqlExecutionContext createSqlExecutionCtx(CairoEngine engine, BindVariableService bindVariableService) {
        SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1);
        ctx.with(
                engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(),
                bindVariableService
        );
        return ctx;
    }

    public static SqlExecutionContextImpl createSqlExecutionCtx(CairoEngine engine, int workerCount) {
        return new SqlExecutionContextImpl(engine, workerCount)
                .with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext());
    }

    public static SqlExecutionContextImpl createSqlExecutionCtx(
            CairoEngine engine, BindVariableService bindVariableService, int workerCount
    ) {
        return new SqlExecutionContextImpl(engine, workerCount)
                .with(
                        engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        bindVariableService
                );
    }

    public static TableToken createTable(CairoEngine engine, TableStructure structure) {
        return createTable(engine, structure, engine.getNextTableId());
    }

    public static void createTable(
            TableModel model,
            CairoConfiguration configuration,
            int tableVersion,
            int tableId,
            TableToken tableToken
    ) {
        try (
                Path path = new Path();
                MemoryMARW mem = Vm.getCMARWInstance()
        ) {
            TableUtils.createTable(configuration, mem, null, path, model, tableVersion, tableId, tableToken.getDirName());
        }
    }

    public static TableToken createTable(CairoEngine engine, TableStructure structure, int tableId) {
        try (MemoryMARW mem = Vm.getCMARWInstance(); Path path = new Path()) {
            return TestUtils.createTable(engine, mem, path, structure, tableId, structure.getTableName());
        }
    }

    public static TableToken createTable(
            CairoEngine engine,
            MemoryMARW memory,
            Path path,
            TableStructure structure,
            int tableId,
            CharSequence tableName
    ) {
        TableToken token = engine.lockTableName(tableName, tableId, structure.isView(), structure.isMatView(), structure.isWalEnabled());
        if (token == null) {
            throw new RuntimeException("table already exists: " + tableName);
        }
        path.of(engine.getConfiguration().getDbRoot()).concat(token);
        TableUtils.createTable(engine.getConfiguration(), memory, engine.getTelemetry(), path, structure, ColumnType.VERSION, tableId, token.getDirName());
        // Publish the generation-zero epoch anchor, as CairoEngine's create path does before it registers
        // the sequencer. Otherwise only TableWriter writes the anchor, so a table built here and never written
        // to has none, and RecoveryCoordinator refuses to fall back to live state for an adaptive table without
        // a save point: the whole engine fails on the next startup, not just that table.
        if (structure.isWalEnabled() && !structure.isView()) {
            final CairoConfiguration configuration = engine.getConfiguration();
            if (configuration.getCommitMode() == CommitMode.ADAPTIVE) {
                final int timestampIndex = structure.getTimestampIndex();
                final int timestampType = timestampIndex < 0 ? ColumnType.TIMESTAMP : structure.getColumnType(timestampIndex);
                DurableEpochManifest.publishInitial(
                        configuration,
                        token,
                        timestampType,
                        structure.getPartitionBy()
                );
            }
        }
        if (structure.isWalEnabled()) {
            engine.getTableSequencerAPI().registerTable(tableId, structure, token);
        }
        // Last, as in CairoEngine: once the name resolves, the WAL apply job can open the table and its sequencer.
        engine.registerTableToken(token);
        return token;
    }

    public static void createTestPath(CharSequence root) {
        try (Path path = new Path()) {
            path.of(root);
            if (Files.exists(path.$())) {
                return;
            }
            Files.mkdirs(path.of(root).slash(), 509);
        }
    }

    public static Timestamp createTimestamp(long epochMicros) {
        // constructor requires epoch millis
        Timestamp ts = new Timestamp(epochMicros / 1000);
        ts.setNanos((int) ((epochMicros % 1_000_000) * 1000));
        return ts;
    }

    public static void drainCopyImportJobQueue(CairoEngine engine) throws Exception {
        try (CopyImportRequestJob copyRequestJob = new CopyImportRequestJob(engine, 1)) {
            copyRequestJob.drain(0);
        }
    }

    @SuppressWarnings("StatementWithEmptyBody")
    public static void drainCursor(RecordCursor cursor) {
        while (cursor.hasNext()) {
        }
    }

    public static void drainHttpResponse(Response response, DirectUtf8Sink sink) {
        Fragment fragment;
        while ((fragment = response.recv(2_000)) != null) {
            sink.putNonAscii(fragment.lo(), fragment.hi());
        }
    }

    public static void drainPurgeJob(CairoEngine engine) {
        drainPurgeJob(engine, engine.getConfiguration().getFilesFacade());
    }

    public static void drainPurgeJob(CairoEngine engine, FilesFacade filesFacade) {
        try (WalPurgeJob job = new WalPurgeJob(
                engine,
                filesFacade,
                engine.getConfiguration().getMicrosecondClock()
        )) {
            job.drain(0);
        }
    }

    public static void drainWalQueue(CairoEngine engine) {
        try (
                final ApplyWal2TableJob walApplyJob = new ApplyWal2TableJob(engine, 0);
                final CheckWalTransactionsJob checkWalTransactionsJob = new CheckWalTransactionsJob(engine)
        ) {
            walApplyJob.drain(0);
            checkWalTransactionsJob.run();
            // run once again as there might be notifications to handle now
            walApplyJob.drain(0);
        }
    }

    public static String dumpMetadataCache(CairoEngine engine) {
        try (MetadataCacheReader ro = engine.getMetadataCache().readLock()) {
            StringSink sink = new StringSink();
            ro.toSink(sink);
            return sink.toString();
        }
    }

    public static boolean equals(CharSequence expected, CharSequence actual) {
        if (expected == null && actual == null) {
            return true;
        }

        if (expected == null || actual == null) {
            return false;
        }

        if (expected.length() != actual.length()) {
            return false;
        }

        for (int i = 0; i < expected.length(); i++) {
            if (expected.charAt(i) != actual.charAt(i)) {
                return false;
            }
        }
        return true;
    }

    public static void execute(
            @Nullable WorkerPool pool,
            CustomisableRunnable runnable,
            CairoConfiguration configuration,
            Log log
    ) throws Exception {
        final int workerCount = pool != null ? pool.getWorkerCount() : 1;
        final BindVariableServiceImpl bindVariableService = new BindVariableServiceImpl(configuration);
        try (
                final CairoEngine engine = new CairoEngine(configuration);
                final SqlCompiler compiler = engine.getSqlCompiler();
                final SqlExecutionContext sqlExecutionContext = createSqlExecutionCtx(engine, bindVariableService, workerCount)
        ) {
            try {
                if (pool != null) {
                    setupWorkerPool(pool, engine);
                    pool.start(log);
                }

                runnable.run(engine, compiler, sqlExecutionContext);
            } finally {
                if (pool != null) {
                    pool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);
                }
            }
            Assert.assertEquals(0, engine.getBusyWriterCount());
            Assert.assertEquals(0, engine.getBusyReaderCount());
        }
    }

    public static void execute(Connection conn, String sql, String... bindVars) throws SQLException {
        //noinspection SqlSourceToSinkFlow
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            for (int i = 0; i < bindVars.length; i++) {
                stmt.setString(i + 1, bindVars[i]);
            }
            stmt.execute();
        }
    }

    public static void executeSQLViaPostgres(String username, String password, int pgPort, String... sqls) throws SQLException {
        try (final Connection connection = getConnectionForUser(username, password, pgPort)) {
            for (String sql : sqls) {
                execute(connection, sql);
            }
        }
    }

    /**
     * Returns the only parallel filter in the plan of the factory, which reaches inputs that {@code getBaseFactory()}
     * does not expose, such as the one of UNNEST. Fails when there is none.
     */
    public static AbstractAsyncFilteredRecordCursorFactory<?> findAsyncFilter(RecordCursorFactory factory, SqlExecutionContext ctx) {
        final AbstractAsyncFilteredRecordCursorFactory<?>[] found = new AbstractAsyncFilteredRecordCursorFactory<?>[1];
        final TextPlanSink sink = new TextPlanSink() {
            @Override
            public PlanSink child(Plannable p) {
                if (p instanceof AbstractAsyncFilteredRecordCursorFactory<?> filter) {
                    Assert.assertNull("one parallel filter", found[0]);
                    found[0] = filter;
                }
                return super.child(p);
            }
        };
        // QueryProgress prints the plan of its base in place of its own
        final RecordCursorFactory root = factory instanceof QueryProgress ? factory.getBaseFactory() : factory;
        if (root instanceof AbstractAsyncFilteredRecordCursorFactory<?> filter) {
            return filter;
        }
        sink.of(root, ctx);
        Assert.assertNotNull("no parallel filter under " + factory.getClass().getName(), found[0]);
        return found[0];
    }

    /**
     * Returns the first atom found walking down the factory tree, failing when there is none.
     */
    public static StatefulAtom findAtom(RecordCursorFactory factory, CharSequence context) {
        StatefulAtom atom = null;
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            atom = f.getAtom();
            if (atom != null) {
                break;
            }
        }
        Assert.assertNotNull(
                "no parallel factory with an atom in the tree, top was " + factory.getClass().getSimpleName() + ": " + context,
                atom
        );
        return atom;
    }

    /**
     * Returns the per-worker locks of the first atom in the factory tree, failing when the atom
     * guards no per-worker state. An atom that holds no locks can neither take a slot nor leak one,
     * so asserting slot balance against it would pass for the wrong reason.
     */
    public static PerWorkerLocks findPerWorkerLocks(RecordCursorFactory factory, CharSequence context) {
        final StatefulAtom atom = findAtom(factory, context);
        Assert.assertTrue(
                atom.getClass().getSimpleName() + " owns no per-worker locks, so this query cannot"
                        + " exercise the slot-leak path: " + context,
                atom instanceof PerWorkerLockOwner
        );
        final PerWorkerLocks locks = ((PerWorkerLockOwner) atom).getPerWorkerLocks();
        Assert.assertNotNull(
                atom.getClass().getSimpleName() + " built no per-worker locks, so this query cannot"
                        + " exercise the slot-leak path: " + context,
                locks
        );
        return locks;
    }

    public static @Nullable Thread findThread(String name) {
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (name.equals(t.getName()) && t.isAlive()) {
                return t;
            }
        }
        return null;
    }

    /**
     * Passes pairs of strings to the consumer, with whether the two are equal once each of their chars goes through
     * {@link Character#toLowerCase(char)}: every char against itself, its lower, upper and title case, the char that
     * differs from it in bit 0x20 and the next char; strings of different length; and random strings that mix ASCII,
     * Latin-1 and other chars, some spelled in another case.
     */
    public static void forEachCaseVariantPair(Rnd rnd, CaseVariantPairConsumer consumer) {
        // pairs that differ in case, and pairs that do not, for every char
        final char[] others = new char[6];
        for (int i = 0; i <= Character.MAX_VALUE; i++) {
            final char c = (char) i;
            others[0] = c;
            others[1] = Character.toLowerCase(c);
            others[2] = Character.toUpperCase(c);
            others[3] = Character.toTitleCase(c);
            others[4] = (char) (c ^ 0x20);
            others[5] = (char) (c + 1);
            final String l = String.valueOf(c);
            for (char other : others) {
                final String r = String.valueOf(other);
                consumer.accept(l, r, isEqualIgnoringCase(l, r));
            }
        }

        // empty strings, and strings of different length
        for (String[] pair : new String[][]{{"", ""}, {"", "k"}, {"Trades", "trade"}, {"Trades", "TRADES_1"}}) {
            consumer.accept(pair[0], pair[1], isEqualIgnoringCase(pair[0], pair[1]));
        }

        // strings mixing ASCII, Latin-1 and other chars, some spelled in another case; U+0130, U+0131 and U+212A
        // are the dotted capital I, the dotless small i and the Kelvin sign
        final char[] alphabet = {'a', 'B', 'z', 'Z', '_', '0', '@', '[', '`', '{', 'é', 'É', 'ß', '\u0130', '\u0131', 'Ω', 'ω', '\u212A'};
        final StringBuilder l = new StringBuilder();
        final StringBuilder r = new StringBuilder();
        for (int i = 0; i < 10_000; i++) {
            l.setLength(0);
            r.setLength(0);
            for (int j = 0, n = rnd.nextInt(12); j < n; j++) {
                final char c = alphabet[rnd.nextInt(alphabet.length)];
                l.append(c);
                final int spelling = rnd.nextInt(4);
                r.append(spelling == 0 ? Character.toUpperCase(c) : spelling == 1 ? Character.toLowerCase(c) : spelling == 2 ? alphabet[rnd.nextInt(alphabet.length)] : c);
            }
            final String ls = l.toString();
            final String rs = r.toString();
            consumer.accept(ls, rs, isEqualIgnoringCase(ls, rs));
        }
    }

    @NotNull
    public static Rnd generateRandom(Log log) {
        // only the clock readings go through mixSeed(): -Dfuzz.s0 and -Dfuzz.s1, set to the printed seeds,
        // reproduce the run
        final Rnd rnd = generateRandom(
                log,
                seedOf("fuzz.s0", mixSeed(System.nanoTime())),
                seedOf("fuzz.s1", mixSeed(System.currentTimeMillis()))
        );
        generatedRandomCounts.computeIfAbsent(stackWalker.getCallerClass().getNestHost(), _ -> new AtomicLong()).incrementAndGet();
        return rnd;
    }

    @NotNull
    public static Rnd generateRandom(Log log, long s0, long s1) {
        if (log != null) {
            log.info().$("random seeds: ").$(s0).$("L, ").$(s1).$('L').$();
        }
        System.out.printf("random seeds: %dL, %dL%n", s0, s1);
        Rnd rnd = new Rnd(s0, s1);
        // Random impl is biased on first few calls, always return same bool,
        // so we need to make a few calls to get it going randomly
        rnd.nextBoolean();
        rnd.nextBoolean();
        return rnd;
    }

    public static String getCsvRoot() {
        return getTestResourcePath("/csv");
    }

    /**
     * Returns how many Rnds {@link #generateRandom(Log)} has seeded in this JVM for the code of the
     * nest of {@code cls}: its top-level class and every class nested in that one. Each of them
     * logs seeds of its own, which {@code -Dfuzz.s0} and {@code -Dfuzz.s1} replace with one pair
     * for all, so a test that must replay from the one pair it logged checks that its code seeded
     * no other Rnd. {@link #generateRandom(Log, long, long)} takes its seeds from the caller and
     * does not count.
     */
    public static long getGeneratedRandomCount(Class<?> cls) {
        final AtomicLong count = generatedRandomCounts.get(cls.getNestHost());
        return count != null ? count.get() : 0;
    }

    public static int getJavaVersion() {
        String version = System.getProperty("java.version");
        if (version.startsWith("1.")) {
            version = version.substring(2, 3);
        } else {
            int dot = version.indexOf(".");
            if (dot != -1) {
                version = version.substring(0, dot);
            }
        }
        return Integer.parseInt(version);
    }

    public static long getMetricValue(CairoEngine engine, String tag) {
        try (DirectUtf8Sink metricsSink = new DirectUtf8Sink(1024)) {
            engine.getMetrics().scrapeIntoPrometheus(metricsSink);
            String[] lines = metricsSink.toString().split("\n");
            Optional<String> metricsLine = Arrays.stream(lines)
                    .filter(line -> line.startsWith(tag + ' ')).findFirst();
            Assert.assertTrue(tag + " missing", metricsLine.isPresent());
            return Long.parseLong(metricsLine.get().substring(tag.length() + 1));
        }
    }

    public static String getPgConnectionUri(int pgPort) {
        return "jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb";
    }

    public static String getResourcePath(String resourceName) {
        URL resource = ServerMain.class.getResource(resourceName);
        assertNotNull("Someone accidentally deleted resource " + resourceName + "?", resource);
        try {
            return Paths.get(resource.toURI()).toFile().getAbsolutePath();
        } catch (URISyntaxException e) {
            throw new RuntimeException("Could not determine resource path", e);
        }
    }

    @NotNull
    public static NetworkFacade getSendDelayNetworkFacade(int startDelayDelayAfter) {
        return new NetworkFacadeImpl() {
            final AtomicInteger totalSent = new AtomicInteger();

            @Override
            public int sendRaw(long fd, long buffer, int bufferLen) {
                if (startDelayDelayAfter == 0) {
                    return super.sendRaw(fd, buffer, bufferLen);
                }

                int sentNow = totalSent.get();
                if (bufferLen > 0) {
                    if (sentNow >= startDelayDelayAfter) {
                        totalSent.set(0);
                        return 0;
                    }

                    int result = super.sendRaw(fd, buffer, Math.min(bufferLen, startDelayDelayAfter - sentNow));
                    totalSent.addAndGet(result);
                    return result;
                }
                return 0;
            }
        };
    }

    public static int getSystemTablesCount(CairoEngine engine) {
        final ObjHashSet<TableToken> tableBucket = new ObjHashSet<>();
        engine.getTableTokens(tableBucket, false);
        int systemTableCount = 0;
        for (int i = 0, n = tableBucket.size(); i < n; i++) {
            final TableToken tt = tableBucket.get(i);
            if (tt.isSystem()) {
                systemTableCount++;
            }
        }
        return systemTableCount;
    }

    public static String getTestResourcePath(String resourceName) {
        URL resource = TestUtils.class.getResource(resourceName);
        assertNotNull("Someone accidentally deleted test resource " + resourceName + "?", resource);
        try {
            return Paths.get(resource.toURI()).toFile().getAbsolutePath();
        } catch (URISyntaxException e) {
            throw new RuntimeException("Could not determine resource path", e);
        }
    }

    /**
     * The CPUs the calling thread may run on, from {@code /proc/thread-self/status}. Linux only.
     */
    public static int[] getThreadAllowedCpus() throws IOException {
        for (String line : java.nio.file.Files.readAllLines(Paths.get("/proc/thread-self/status"))) {
            if (line.startsWith("Cpus_allowed_list:")) {
                return CpuTopology.parseCpuList(line.substring("Cpus_allowed_list:".length()));
            }
        }
        throw new AssertionError("no Cpus_allowed_list in /proc/thread-self/status");
    }

    public static TestTimestampType getTimestampType() {
        return getTimestampType(generateRandom(LOG));
    }

    public static TestTimestampType getTimestampType(Rnd rnd) {
        return rnd.nextBoolean() ? TestTimestampType.MICRO : TestTimestampType.NANO;
    }

    public static WorkerPoolMode getWorkerPoolMode(Rnd rnd) {
        return rnd.nextBoolean() ? WorkerPoolMode.FIBER_HOST : WorkerPoolMode.LEGACY;
    }

    public static TableWriter getWriter(CairoEngine engine, CharSequence tableName) {
        return getWriter(engine, engine.verifyTableName(tableName));
    }

    public static TableWriter getWriter(CairoEngine engine, TableToken tableToken) {
        return engine.getWriter(tableToken, "test");
    }

    public static String insertFromSelectPopulateTableStmt(
            TableModel tableModel,
            int totalRows,
            String startDate,
            int partitionCount
    ) throws NumericException {
        TimestampDriver driver = ColumnType.getTimestampDriver(TableUtils.getTimestampType(tableModel));
        long fromTimestamp = driver.parseFloorLiteral(startDate);
        long increment = partitionIncrement(
                driver,
                tableModel.getPartitionBy(),
                fromTimestamp,
                totalRows,
                partitionCount
        );

        StringBuilder insertFromSelect = new StringBuilder();
        insertFromSelect.append("INSERT ATOMIC INTO ")
                .append(tableModel.getTableName()).append(" SELECT").append(Misc.EOL);
        for (int i = 0; i < tableModel.getColumnCount(); i++) {
            CharSequence colName = tableModel.getColumnName(i);
            switch (ColumnType.tagOf(tableModel.getColumnType(i))) {
                case ColumnType.INT:
                    insertFromSelect.append("CAST(x as INT) ").append(colName);
                    break;
                case ColumnType.STRING:
                    insertFromSelect.append("CAST(x as STRING) ").append(colName);
                    break;
                case ColumnType.VARCHAR:
                    insertFromSelect.append("rnd_varchar(1, 15, 1) ").append(colName);
                    break;
                case ColumnType.LONG:
                    insertFromSelect.append("x ").append(colName);
                    break;
                case ColumnType.DOUBLE:
                    insertFromSelect.append("x / 1000.0 ").append(colName);
                    break;
                case ColumnType.TIMESTAMP:
                    insertFromSelect.append("CAST(").append(fromTimestamp).append("L AS ").append(ColumnType.nameOf(tableModel.getColumnType(i))).append(") + x * ")
                            .append(increment).append("  ").append(colName);
                    break;
                case ColumnType.SYMBOL:
                    insertFromSelect.append("rnd_symbol(4,4,4,2) ").append(colName);
                    break;
                case ColumnType.BOOLEAN:
                    insertFromSelect.append("rnd_boolean() ").append(colName);
                    break;
                case ColumnType.FLOAT:
                    insertFromSelect.append("CAST(x / 1000.0 AS FLOAT) ").append(colName);
                    break;
                case ColumnType.DATE:
                    insertFromSelect.append("CAST(").append(fromTimestamp).append("L AS DATE) ").append(colName);
                    break;
                case ColumnType.LONG256:
                    insertFromSelect.append("CAST(x AS LONG256) ").append(colName);
                    break;
                case ColumnType.BYTE:
                    insertFromSelect.append("CAST(x AS BYTE) ").append(colName);
                    break;
                case ColumnType.CHAR:
                    insertFromSelect.append("CAST(x AS CHAR) ").append(colName);
                    break;
                case ColumnType.SHORT:
                    insertFromSelect.append("CAST(x AS SHORT) ").append(colName);
                    break;
                case ColumnType.UUID:
                    insertFromSelect.append("rnd_uuid4() ").append(colName);
                    break;
                case ColumnType.LONG128:
                    insertFromSelect.append("to_long128(x, 0) ").append(colName);
                    break;
                case ColumnType.IPv4:
                    insertFromSelect.append("CAST(x as IPv4) ").append(colName);
                    break;
                default:
                    throw new UnsupportedOperationException();
            }
            if (i < tableModel.getColumnCount() - 1) {
                insertFromSelect.append("," + Misc.EOL);
            }
        }
        insertFromSelect.append(Misc.EOL + "FROM long_sequence(").append(totalRows).append(")");
        insertFromSelect.append(";" + Misc.EOL);
        return insertFromSelect.toString();
    }

    public static String ipv4ToString(int ip) {
        StringSink sink = getTlSink();
        Numbers.intToIPv4Sink(sink, ip);
        return sink.toString();
    }

    public static String ipv4ToString2(long ipAndBroadcast) {
        StringSink sink = getTlSink();
        Numbers.intToIPv4Sink(sink, (int) (ipAndBroadcast >> 32));
        sink.put('/');
        Numbers.intToIPv4Sink(sink, (int) (ipAndBroadcast));
        return sink.toString();
    }

    /**
     * Helper method to bias probability of "wal" tests to 80%
     *
     * @return true when tests should run in WAL-enabled mode, false otherwise.
     */
    public static boolean isWal() {
        return isWal(generateRandom(LOG));
    }

    public static boolean isWal(Rnd rnd) {
        return rnd.nextInt(100) < 80;
    }

    /**
     * Loads a second copy of {@link SqlException} with assertions disabled for it, so that
     * {@code position()} returns the carrier-local flyweight instead of the fresh instance its
     * {@code assert} allocates under {@code -ea}. Only that class is defined here; everything it
     * refers to still comes from the parent loader.
     */
    public static Class<?> loadSqlExceptionWithAssertionsDisabled() throws Exception {
        final String className = SqlException.class.getName();
        final byte[] bytes;
        try (InputStream is = SqlException.class.getResourceAsStream("SqlException.class")) {
            Assert.assertNotNull("SqlException.class must be readable as a resource", is);
            bytes = is.readAllBytes();
        }
        final ClassLoader loader = new ClassLoader(SqlException.class.getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (!className.equals(name)) {
                    return super.loadClass(name, resolve);
                }
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                    loaded = defineClass(name, bytes, 0, bytes.length);
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
        };
        loader.setClassAssertionStatus(className, false);
        return loader.loadClass(className);
    }

    /**
     * Logs the cursors of a failed comparison at DEBUG level, from where they are. The caller adds whatever this
     * throws to its assertion as suppressed, so that a failure to read or log the rows cannot replace the assertion.
     */
    public static void logCursors(
            Log log,
            RecordCursor expectedCursor,
            RecordMetadata expectedMetadata,
            RecordCursor actualCursor,
            RecordMetadata actualMetadata
    ) {
        log.xDebugW().$();

        LogRecordSinkAdapter recordSinkAdapter = new LogRecordSinkAdapter();
        LogRecord record = log.xDebugW().$("java.lang.AssertionError: expected:<");
        CursorPrinter.printHeader(expectedMetadata, recordSinkAdapter.of(record));
        record.$();
        CursorPrinter.println(expectedCursor, expectedMetadata, false, log);

        record = log.xDebugW().$("> but was:<");
        CursorPrinter.printHeader(actualMetadata, recordSinkAdapter.of(record));
        record.$();

        CursorPrinter.println(actualCursor, actualMetadata, false, log);
        log.xDebugW().$(">").$();
    }

    public static int maxDayOfMonth(int month) {
        return switch (month) {
            case 1, 3, 5, 7, 8, 10, 12 -> 31;
            case 2 -> 28;
            case 4, 6, 9, 11 -> 30;
            default -> throw new IllegalArgumentException("[1..12]");
        };
    }

    public static void messTxnUnallocated(FilesFacade ff, Path path, Rnd rnd, TableToken tableToken) {
        path.concat(tableToken).concat(TableUtils.TXN_FILE_NAME);
        try (MemoryMARW txFile = Vm.getCMARWInstance(
                ff, path.$(), Files.PAGE_SIZE, -1,
                MemoryTag.NATIVE_MIG_MMAP, CairoConfiguration.O_NONE
        )
        ) {
            long version = txFile.getLong(TableUtils.TX_BASE_OFFSET_VERSION_64);
            boolean isA = (version & 1L) == 0L;
            long baseOffset = isA ? txFile.getInt(TX_BASE_OFFSET_A_32) : txFile.getInt(TX_BASE_OFFSET_B_32);
            long start = baseOffset + TX_OFFSET_SEQ_TXN_64 + 8;
            long lim = baseOffset + TX_OFFSET_MAP_WRITER_COUNT_32;
            for (long i = start; i < lim; i++) {
                txFile.putByte(i, rnd.nextByte());
            }
            txFile.close(false);
        }
    }

    public static TableWriter newOffPoolWriter(CairoConfiguration configuration, TableToken tableToken, CairoEngine engine) {
        return newOffPoolWriter(configuration, tableToken, new MessageBusImpl(configuration), engine);
    }

    public static TableWriter newOffPoolWriter(
            CairoConfiguration configuration,
            TableToken tableToken,
            MessageBus messageBus,
            CairoEngine engine
    ) {
        return new TableWriter(
                configuration,
                tableToken,
                null,
                messageBus,
                true,
                DefaultLifecycleManager.INSTANCE,
                configuration.getDbRoot(),
                DefaultDdlListener.INSTANCE,
                engine
        );
    }

    public static void printSql(
            CairoEngine engine, SqlExecutionContext sqlExecutionContext, CharSequence sql, MutableUtf16Sink sink
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            printSql(compiler, sqlExecutionContext, sql, sink);
        }
    }

    public static void printSql(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            CharSequence sql,
            MutableUtf16Sink sink
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                RecordMetadata metadata = factory.getMetadata();
                sink.clear();
                CursorPrinter.println(metadata, sink);

                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    println(record, metadata, sink);
                }
            }
        }
    }

    public static String printSqlToString(
            CairoEngine engine, SqlExecutionContext sqlExecutionContext, CharSequence sql, MutableUtf16Sink sink
    ) throws SqlException {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            printSql(compiler, sqlExecutionContext, sql, sink);
            return sink.toString();
        }
    }

    public static void printSqlWithTypes(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            CharSequence sql,
            MutableUtf16Sink sink
    ) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                RecordMetadata metadata = factory.getMetadata();
                CursorPrinter.println(cursor, metadata, sink, true, true);
            }
        }
    }

    public static void println(Record record, RecordMetadata metadata, CharSink<?> sink) {
        CursorPrinter.println(record, metadata, sink);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (metadata.getColumnType(i) == ColumnType.VARCHAR) {
                final Utf8Sequence value = record.getVarcharA(i);
                assertAsciiCompliance(value);
                assertPtrCompliance(value);
            }
        }
    }

    public static void putUtf8(TableWriter.Row r, String s, int columnIndex, boolean symbol) {
        byte[] bytes = s.getBytes(Files.UTF_8);
        long len = bytes.length;
        long p = Unsafe.malloc(len, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < len; i++) {
                Unsafe.putByte(p + i, bytes[i]);
            }
            DirectUtf8String seq = new DirectUtf8String();
            seq.of(p, p + len);
            if (symbol) {
                r.putSymUtf8(columnIndex, seq);
            } else {
                r.putStrUtf8(columnIndex, seq);
            }
        } finally {
            Unsafe.free(p, len, MemoryTag.NATIVE_DEFAULT);
        }
    }

    public static StringSink putWithLeadingZeroIfNeeded(StringSink seq, int len, int value) {
        seq.clear(len);
        if (value < 10) {
            seq.put('0');
        }
        seq.put(value);
        return seq;
    }

    public static String randomSymbolIndexTypeName(Rnd rnd) {
        return switch (rnd.nextInt(4)) {
            case 0 -> "BITMAP";
            case 1 -> "POSTING";
            case 2 -> "POSTING DELTA";
            case 3 -> "POSTING EF";
            default -> throw new AssertionError();
        };
    }

    public static String randomiseCase(Rnd rnd, String columName) {
        int changeCase = rnd.nextInt(3);
        if (changeCase == 0) {
            return columName;
        }
        StringSink sink = Misc.getThreadLocalSink();
        sink.put(columName);

        for (int i = 0; i < changeCase; i++) {
            int pos = rnd.nextInt(columName.length());
            char ch = columName.charAt(pos);
            if (Character.isLowerCase(ch)) {
                sink.setCharAt(pos, Character.toUpperCase(ch));
            } else {
                sink.setCharAt(pos, Character.toLowerCase(ch));
            }
        }
        return sink.toString();
    }

    /**
     * Reads the {@code seqTxn} stamped into the footer of the {@code _pm}
     * snapshot identified by {@code parquetFileSize} (the MVCC version token
     * from {@code _txn} field 3), opening and mapping the file for the
     * duration of the call. Returns {@code -1} when the file is missing or
     * unreadable, when no footer in the chain matches {@code parquetFileSize},
     * or when the matched footer carries no {@code seqTxn}.
     */
    public static long readSeqTxnForVersion(FilesFacade ff, LPSZ path, long parquetFileSize) {
        final ParquetMetaFileReader reader = new ParquetMetaFileReader();
        long addr = 0;
        long size = 0;
        try {
            addr = ParquetMetaFileReader.openAndMapRO(ff, path, reader);
            if (addr == 0) {
                return -1;
            }
            // Capture the mapping size before clear() zeros it; needed for munmap.
            size = reader.getFileSize();
            if (!reader.resolveFooter(parquetFileSize)) {
                return -1;
            }
            return reader.getResolvedSeqTxn();
        } finally {
            reader.clear();
            if (addr != 0) {
                ff.munmap(addr, size, MemoryTag.MMAP_PARQUET_METADATA_READER);
            }
        }
    }

    public static String readStringFromFile(File file) {
        try {
            try (FileInputStream fis = new FileInputStream(file)) {
                byte[] buffer = new byte[(int) fis.getChannel().size()];
                int totalRead = 0;
                int read;
                while (totalRead < buffer.length && (read = fis.read(buffer, totalRead, buffer.length - totalRead)) > 0) {
                    totalRead += read;
                }
                return new String(buffer, Files.UTF_8);
            }
        } catch (IOException e) {
            throw new RuntimeException("Cannot read from " + file.getAbsolutePath(), e);
        }
    }

    public static boolean remove(LPSZ lpsz) {
        if (Files.remove(lpsz)) {
            return true;
        }

        // could not remove file, logging error
        final FilesFacade ff = FilesFacadeImpl.INSTANCE;
        LOG.error().$("Could not remove file [path=").$safe(lpsz).$(", errno=").$(ff.errno()).I$();
        return false;
    }

    public static void removeTestPath(CharSequence root) {
        try (Path path = new Path()) {
            path.of(root);
            FilesFacade ff = TestFilesFacadeImpl.INSTANCE;
            path.slash();
            // Eager deletion (haltOnFail=false): some tests intentionally leave background worker threads
            // running into teardown -- e.g. BackupTest.testBackupShutdownTimeout forces a backup-shutdown
            // timeout that abandons its native upload/compression threads, "relying on process shutdown". Those
            // threads race this cleanup and delete tree entries concurrently. haltOnFail=true aborts on the
            // first already-gone entry (a benign "does not exist", errno 2/3 on Windows) and leaves the rest of
            // the tree behind; eager mode keeps deleting and only fails if the root cannot ultimately be emptied.
            if (ff.exists(path.$()) && !Files.rmdir(path, false)) {
                final int errno = Os.errno();
                // The racing deleter may have removed the root from under us -- treat "does not exist" as success.
                // A genuine leak (an open file handle) instead leaves the root non-empty and still surfaces here.
                if (errno != CairoException.ERRNO_FILE_DOES_NOT_EXIST && errno != CairoException.ERRNO_FILE_DOES_NOT_EXIST_WIN) {
                    StringSink dir = new StringSink();
                    dir.put(path.$());
                    Assert.fail("Test dir " + dir + " cleanup error: " + errno);
                }
            }

            path.parent().concat(RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME);
            if (ff.exists(path.$()) && !ff.removeQuiet(path.$())) {
                StringSink dir = new StringSink();
                dir.put(path.$());
                Assert.fail("Checkpoint dir " + dir + " trigger cleanup error:: " + ff.errno());
            }
        }
    }

    public static String replaceSizeToMatchOS(
            String expected,
            String tableName,
            CairoConfiguration configuration,
            CairoEngine engine,
            StringSink sink
    ) {
        return replaceSizeToMatchOS(expected, new Utf8String(configuration.getDbRoot()), tableName, engine, sink);
    }

    public static String replaceSizeToMatchOS(
            String expected,
            Utf8Sequence root,
            String tableName,
            CairoEngine engine,
            StringSink sink
    ) {
        ObjObjHashMap<String, Long> sizes = findPartitionSizes(root, tableName, engine, sink);
        ObjObjHashMap<String, Long> seqTxns = findPartitionSeqTxns(root, tableName, engine);
        String[] lines = expected.split("\n");
        sink.clear();
        sink.put(lines[0]).put('\n');
        StringSink auxSink = new StringSink();
        for (int i = 1; i < lines.length; i++) {
            String line = lines[i];
            String nameColumn = line.split("\t")[2];
            Long s = sizes.get(nameColumn);
            long size = s != null ? s : 0L;
            SizePrettyFunctionFactory.toSizePretty(auxSink, size);
            line = line.replaceAll("SIZE", String.valueOf(size));
            line = line.replaceAll("HUMAN", auxSink.toString());
            // no seqTxn (non-WAL/legacy native, or a detached/attachable row absent from the
            // live _txn) renders null; only a real stamp (> 0) shows a number.
            Long st = seqTxns.get(nameColumn);
            line = line.replaceAll("SEQTXN", st != null && st > 0 ? String.valueOf(st) : "null");
            sink.put(line).put('\n');
        }
        return sink.toString();
    }

    /**
     * Rethrows the first worker failure collected by {@link #runConcurrently}, preserving its message and
     * stack trace.
     * <p>
     * Exposed for the shape {@code runConcurrently} cannot express: readers that spin until told to stop while
     * the calling thread drives a disturbance. Collect into an {@link AtomicReference} with
     * {@code compareAndSet(null, th)}, join the workers with {@link #joinThreads}, then call this.
     */
    public static void rethrowFirst(AtomicReference<Throwable> firstError) {
        final Throwable error = firstError.get();
        if (error != null) {
            throw new AssertionError("a worker thread failed: " + error, error);
        }
    }

    // Useful for debugging
    @SuppressWarnings("unused")
    public static String reverseBeHex(String hex) {
        var sb = new char[hex.length()];
        for (int i = 0; i < hex.length(); i += 2) {
            sb[hex.length() - i - 1] = hex.charAt(i + 1);
            sb[hex.length() - i - 2] = hex.charAt(i);
        }
        return new String(sb);
    }

    /**
     * Runs {@code worker} on {@code threadCount} threads released together by a barrier, joins them, and
     * rethrows the first failure any of them hit. Workers use ordinary JUnit assertions.
     * <p>
     * The rethrow is the point. An AssertionError thrown on a spawned thread is otherwise swallowed, and
     * counting failures instead reports them as "expected:&lt;0&gt; but was:&lt;3&gt;" -- no message, no stack
     * trace, no failing value.
     */
    /**
     * Rewrites the {@code created_by} QuestDB's parquet writer stamps on every footer of a file into one of the same
     * length, so the file reads as another writer's.
     */
    public static void rewriteParquetCreatedBy(String path) throws IOException {
        final java.nio.file.Path file = Paths.get(path);
        final byte[] bytes = java.nio.file.Files.readAllBytes(file);
        final byte[] createdBy = "QuestDB version 9.0".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        boolean isFound = false;
        for (int i = 0, n = bytes.length - createdBy.length; i <= n; i++) {
            if (Arrays.equals(bytes, i, i + createdBy.length, createdBy, 0, createdBy.length)) {
                bytes[i] = 'X';
                isFound = true;
            }
        }
        Assert.assertTrue("created_by not found", isFound);
        java.nio.file.Files.write(file, bytes);
    }

    public static void runConcurrently(int threadCount, IntConsumer worker) throws Exception {
        final CyclicBarrier barrier = new CyclicBarrier(threadCount);
        final AtomicReference<Throwable> firstError = new AtomicReference<>();
        final Thread[] threads = new Thread[threadCount];
        for (int t = 0; t < threadCount; t++) {
            final int index = t;
            final Thread thread = new Thread(() -> {
                try {
                    barrier.await();
                    worker.accept(index);
                } catch (Throwable th) {
                    firstError.compareAndSet(null, th);
                }
            }, "concurrent-test-worker-" + t);
            thread.setDaemon(true);
            threads[t] = thread;
            thread.start();
        }
        joinThreads(threads);
        rethrowFirst(firstError);
    }

    /**
     * Runs {@code code} on a new thread restricted to the first CPU the calling thread may use, once
     * {@link Runtime#availableProcessors()} reports that single CPU to it, the way a worker of a
     * network pool split by CPU socket runs on its socket's CPUs. A failure on that thread fails the
     * calling test through {@link #rethrowFirst(AtomicReference)}. Linux only.
     */
    /**
     * Runs the {@code main} of {@code mainClass} in a JVM of its own, with assertions enabled as the server runs, on the
     * test classes and the QuestDB classes, and returns what it printed to its standard output once it exited with 0;
     * its standard error, where QuestDB prints its startup notices, shows only when it fails. A test runs a main when
     * the classes the JVM has initialized already, as the test's own JVM has, could hide what it checks.
     */
    public static String runMainInNewJvm(Class<?> mainClass, String... args) throws Exception {
        File javaExecutable = new File(new File(System.getProperty("java.home"), "bin"), "java");
        if (!javaExecutable.exists()) {
            javaExecutable = new File(javaExecutable.getPath() + ".exe");
        }
        final String classPath = Paths.get(mainClass.getProtectionDomain().getCodeSource().getLocation().toURI())
                + File.pathSeparator
                + Paths.get(CairoEngine.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        final ArrayList<String> command = new ArrayList<>(List.of(
                javaExecutable.getAbsolutePath(),
                "-ea",
                "--enable-native-access=ALL-UNNAMED",
                "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--sun-misc-unsafe-memory-access=allow",
                "-cp",
                classPath,
                mainClass.getName()
        ));
        command.addAll(List.of(args));
        final File outputFile = File.createTempFile(mainClass.getSimpleName(), ".out");
        final File errorFile = File.createTempFile(mainClass.getSimpleName(), ".err");
        try {
            final Process process = new ProcessBuilder(command).redirectOutput(outputFile).redirectError(errorFile).start();
            try {
                process.getOutputStream().close();
                if (!process.waitFor(120, TimeUnit.SECONDS)) {
                    Assert.fail(mainClass.getName() + " timed out:\n" + java.nio.file.Files.readString(errorFile.toPath(), StandardCharsets.UTF_8));
                }
                Assert.assertEquals(java.nio.file.Files.readString(errorFile.toPath(), StandardCharsets.UTF_8), 0, process.exitValue());
                return java.nio.file.Files.readString(outputFile.toPath(), StandardCharsets.UTF_8);
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly().onExit().join();
                }
            }
        } finally {
            Assert.assertTrue(outputFile.delete());
            Assert.assertTrue(errorFile.delete());
        }
    }

    public static void runOnOneCpu(LeakProneCode code) throws Exception {
        final int cpu = getThreadAllowedCpus()[0];
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread thread = new Thread(() -> {
            try {
                Assert.assertEquals(0, Os.setCurrentThreadCpus(new int[]{cpu}));
                // in a container, the JVM caches the CPU count across threads for a few milliseconds
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                int cpuCount;
                while ((cpuCount = Runtime.getRuntime().availableProcessors()) != 1 && System.nanoTime() < deadline) {
                    Os.pause();
                }
                Assert.assertEquals("the restricted thread sees only its own CPU", 1, cpuCount);
                code.run();
            } catch (Throwable th) {
                failure.set(th);
            }
        });
        thread.start();
        thread.join();
        rethrowFirst(failure);
    }

    /**
     * Runs the code on a new thread with a stack of {@code stackSize} bytes, 0 for the default size, and rethrows what
     * it throws.
     */
    public static void runOnStack(long stackSize, LeakProneCode code) throws Exception {
        final Throwable[] failure = new Throwable[1];
        final Thread thread = new Thread(null, () -> {
            try {
                code.run();
            } catch (Throwable th) {
                failure[0] = th;
            } finally {
                Path.clearThreadLocals();
            }
        }, "sized-stack", stackSize);
        thread.start();
        thread.join();
        if (failure[0] instanceof Exception e) {
            throw e;
        }
        if (failure[0] instanceof Error e) {
            throw e;
        }
    }

    /**
     * Joins all workers against one bounded deadline. Workers still alive at the deadline are interrupted and
     * given a short bounded cleanup window before the method fails.
     */
    public static void joinThreads(Thread... threads) throws InterruptedException {
        joinThreads(THREAD_JOIN_TIMEOUT_MILLIS, threads);
    }

    static void joinThreads(long timeoutMillis, Thread... threads) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        boolean timedOut = false;
        try {
            for (int i = 0, n = threads.length; i < n; i++) {
                final Thread thread = threads[i];
                final long remainingNanos = deadline - System.nanoTime();
                if (thread.isAlive() && remainingNanos > 0) {
                    joinNanos(thread, remainingNanos);
                }
                timedOut |= thread.isAlive();
            }
        } finally {
            for (int i = 0, n = threads.length; i < n; i++) {
                final Thread thread = threads[i];
                if (thread.isAlive()) {
                    thread.interrupt();
                }
            }

            final long cleanupDeadline = System.nanoTime()
                    + TimeUnit.MILLISECONDS.toNanos(THREAD_JOIN_CLEANUP_TIMEOUT_MILLIS);
            for (int i = 0, n = threads.length; i < n; i++) {
                final Thread thread = threads[i];
                final long remainingNanos = cleanupDeadline - System.nanoTime();
                if (thread.isAlive() && remainingNanos > 0) {
                    joinNanos(thread, remainingNanos);
                }
            }
        }

        for (int i = 0, n = threads.length; i < n; i++) {
            final Thread thread = threads[i];
            Assert.assertFalse("worker thread did not terminate after interruption: " + thread.getName(), thread.isAlive());
        }
        Assert.assertFalse("worker threads did not finish within " + timeoutMillis + "ms", timedOut);
    }

    private static void joinNanos(Thread thread, long timeoutNanos) throws InterruptedException {
        final long timeoutMillis = TimeUnit.NANOSECONDS.toMillis(timeoutNanos);
        final int remainderNanos = (int) (timeoutNanos - TimeUnit.MILLISECONDS.toNanos(timeoutMillis));
        thread.join(timeoutMillis, remainderNanos);
    }

    /**
     * Points {@code p} at a table's save point file for {@code generation} and returns the offset and length of
     * the section that holds {@code fileName} ({@code _txn}, {@code _cv} or {@code _meta}): the sections follow
     * the header in that order, and the header records their sizes at 48, 64 and 80.
     */
    public static long[] savePointSection(FilesFacade ff, Path p, CharSequence dbRoot, TableToken tt, int generation, String fileName) {
        p.of(dbRoot).concat(tt).concat(DurableEpochManifest.FILE_NAME).put('.').put(generation);
        final long fd = ff.openRO(p.$());
        Assert.assertTrue("must open " + p, fd > -1);
        final long txnSize = ff.readNonNegativeLong(fd, 48);
        final long cvSize = ff.readNonNegativeLong(fd, 64);
        final long metaSize = ff.readNonNegativeLong(fd, 80);
        ff.close(fd);
        final long header = DurableEpochManifest.FILE_SIZE;
        return switch (fileName) {
            case TableUtils.TXN_FILE_NAME -> new long[]{header, txnSize};
            case TableUtils.COLUMN_VERSION_FILE_NAME -> new long[]{header + txnSize, cvSize};
            case TableUtils.META_FILE_NAME -> new long[]{header + txnSize + cvSize, metaSize};
            default -> throw new IllegalArgumentException(fileName);
        };
    }

    public static void setupWorkerPool(WorkerPool workerPool, CairoEngine cairoEngine) throws SqlException {
        WorkerPoolUtils.setupQueryJobs(workerPool, cairoEngine, true);
        WorkerPoolUtils.setupWriterJobs(workerPool, cairoEngine);
    }

    /**
     * The descriptor a partition frame factory keeps for the table whose columns {@code metadata} lists.
     */
    public static TableDescriptor tableDescriptor(RecordMetadata metadata) {
        final ObjList<String> columnNames = new ObjList<>(metadata.getColumnCount());
        boolean hasConvertedColumns = false;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final TableColumnMetadata column = metadata.getColumnMetadata(i);
            columnNames.add(column.getColumnName());
            hasConvertedColumns |= column.isTypeConverted();
        }
        return new TableDescriptor(columnNames, metadata.getTimestampIndex(), metadata.getTimestampType(), hasConvertedColumns);
    }

    /**
     * Enables the JVM-wide thread-allocation counter, or skips the calling test when
     * the JVM does not support it. Closing the returned scope restores the setting
     * that the first overlapping scope observed.
     */
    public static ThreadMetricsScope<com.sun.management.ThreadMXBean> threadAllocationScope() {
        if (!(ManagementFactory.getThreadMXBean() instanceof com.sun.management.ThreadMXBean bean)) {
            throw new AssumptionViolatedException("thread allocation measurement not supported");
        }
        Assume.assumeTrue("thread allocation measurement not supported", bean.isThreadAllocatedMemorySupported());
        synchronized (threadAllocationLock) {
            if (threadAllocationScopeCount == 0) {
                isThreadAllocationInitiallyEnabled = bean.isThreadAllocatedMemoryEnabled();
                if (!isThreadAllocationInitiallyEnabled) {
                    bean.setThreadAllocatedMemoryEnabled(true);
                }
            }
            Assume.assumeTrue("thread allocation measurement not enabled", bean.isThreadAllocatedMemoryEnabled());
            threadAllocationScopeCount++;
        }
        return new ThreadMetricsScope<>(bean, () -> releaseThreadAllocationScope(bean));
    }

    /**
     * Enables the JVM-wide thread CPU-time counter, or skips the calling test when
     * the JVM does not support it. Closing the returned scope restores the setting
     * that the first overlapping scope observed.
     */
    public static ThreadMetricsScope<ThreadMXBean> threadCpuTimeScope() {
        ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        Assume.assumeTrue("current thread CPU time measurement not supported", bean.isCurrentThreadCpuTimeSupported());
        synchronized (threadCpuTimeLock) {
            if (threadCpuTimeScopeCount == 0) {
                isThreadCpuTimeInitiallyEnabled = bean.isThreadCpuTimeEnabled();
                if (!isThreadCpuTimeInitiallyEnabled) {
                    bean.setThreadCpuTimeEnabled(true);
                }
            }
            Assume.assumeTrue("thread CPU time measurement not enabled", bean.isThreadCpuTimeEnabled());
            threadCpuTimeScopeCount++;
        }
        return new ThreadMetricsScope<>(bean, () -> releaseThreadCpuTimeScope(bean));
    }

    public static long toMemory(CharSequence sequence) {
        long ptr = Unsafe.malloc(sequence.length(), MemoryTag.NATIVE_DEFAULT);
        Utf8s.strCpyAscii(sequence, sequence.length(), ptr);
        return ptr;
    }

    public static void txnPartitionConditionally(Path path, int txn) {
        if (txn > -1) {
            path.put('.').put(txn);
        }
    }

    public static void unchecked(CheckedRunnable runnable) {
        try {
            runnable.run();
        } catch (Throwable e) {
            throw new RuntimeException(e);
        }
    }

    public static void unchecked(CheckedRunnable runnable, AtomicInteger failureCounter) {
        try {
            runnable.run();
        } catch (Throwable e) {
            failureCounter.incrementAndGet();
            throw new RuntimeException(e);
        }
    }

    public static <T> T unchecked(CheckedSupplier<T> runnable) {
        try {
            return runnable.get();
        } catch (Throwable e) {
            throw new RuntimeException(e);
        }
    }

    public static int unchecked(CheckedIntFunction runnable) {
        try {
            return runnable.get();
        } catch (Throwable e) {
            throw new RuntimeException(e);
        }
    }

    public static void writeStringToFile(File file, String s) throws IOException {
        try (FileOutputStream fos = new FileOutputStream(file)) {
            fos.write(s.getBytes(Files.UTF_8));
        }
    }

    private static void assertCharEquals(
            RecordMetadata metaL, RecordMetadata metaR, Record lr, Record rr, boolean genericStringMatch, int col
    ) {
        if (genericStringMatch && metaL.getColumnType(col) != metaR.getColumnType(col)) {
            char right = readAsChar(metaR, rr, col);
            char left = readAsChar(metaL, lr, col);
            Assert.assertEquals(left, right);
            return;
        }
        Assert.assertEquals(rr.getChar(col), lr.getChar(col));
    }

    private static void assertColumnValues(
            RecordMetadata metadataExpected, RecordMetadata metadataActual, Record lr, Record rr,
            long rowIndex, boolean genericStringMatch
    ) {
        int columnType = 0;
        for (int i = 0, n = metadataExpected.getColumnCount(); i < n; i++) {
            String columnName = metadataExpected.getColumnName(i);
            try {
                columnType = metadataExpected.getColumnType(i);
                int tagType = ColumnType.tagOf(columnType);
                switch (tagType) {
                    case ColumnType.DATE:
                        Assert.assertEquals(rr.getDate(i), lr.getDate(i));
                        break;
                    case ColumnType.TIMESTAMP:
                        TimestampDriver driver = ColumnType.getTimestampDriver(columnType);
                        if (rr.getTimestamp(i) != lr.getTimestamp(i)) {
                            Assert.assertEquals(driver.toMSecString(rr.getTimestamp(i)), driver.toMSecString(lr.getTimestamp(i)));
                        }
                        break;
                    case ColumnType.DOUBLE:
                        Assert.assertEquals(rr.getDouble(i), lr.getDouble(i), 1E-6);
                        break;
                    case ColumnType.FLOAT:
                        Assert.assertEquals(rr.getFloat(i), lr.getFloat(i), 1E-4);
                        break;
                    case ColumnType.INT:
                        Assert.assertEquals(rr.getInt(i), lr.getInt(i));
                        break;
                    case ColumnType.IPv4:
                        Assert.assertEquals(rr.getIPv4(i), lr.getIPv4(i));
                        break;
                    case ColumnType.GEOINT:
                        Assert.assertEquals(rr.getGeoInt(i), lr.getGeoInt(i));
                        break;
                    case ColumnType.SYMBOL:
                    case ColumnType.STRING:
                    case ColumnType.VARCHAR:
                        assertStringEquals(metadataActual, metadataExpected, lr, rr, genericStringMatch, i);
                        break;
                    case ColumnType.SHORT:
                        Assert.assertEquals(rr.getShort(i), lr.getShort(i));
                        break;
                    case ColumnType.CHAR:
                        assertCharEquals(metadataActual, metadataExpected, lr, rr, genericStringMatch, i);
                        break;
                    case ColumnType.GEOSHORT:
                        Assert.assertEquals(rr.getGeoShort(i), lr.getGeoShort(i));
                        break;
                    case ColumnType.LONG:
                        Assert.assertEquals(rr.getLong(i), lr.getLong(i));
                        break;
                    case ColumnType.GEOLONG:
                        Assert.assertEquals(rr.getGeoLong(i), lr.getGeoLong(i));
                        break;
                    case ColumnType.GEOBYTE:
                        Assert.assertEquals(rr.getGeoByte(i), lr.getGeoByte(i));
                        break;
                    case ColumnType.BYTE:
                        Assert.assertEquals(rr.getByte(i), lr.getByte(i));
                        break;
                    case ColumnType.BOOLEAN:
                        Assert.assertEquals(rr.getBool(i), lr.getBool(i));
                        break;
                    case ColumnType.BINARY:
                        Assert.assertTrue(areEqual(rr.getBin(i), lr.getBin(i)));
                        break;
                    case ColumnType.LONG256:
                        assertEquals(rr.getLong256A(i), lr.getLong256A(i));
                        break;
                    case ColumnType.LONG128:
                        // fall-through
                    case ColumnType.UUID:
                        Assert.assertEquals(rr.getLong128Hi(i), lr.getLong128Hi(i));
                        Assert.assertEquals(rr.getLong128Lo(i), lr.getLong128Lo(i));
                        break;
                    case ColumnType.ARRAY:
                        assertEquals(rr.getArray(i, columnType), lr.getArray(i, columnType));
                        break;
                    case ColumnType.DECIMAL8:
                        Assert.assertEquals(rr.getDecimal8(i), lr.getDecimal8(i));
                        break;
                    case ColumnType.DECIMAL16:
                        Assert.assertEquals(rr.getDecimal16(i), lr.getDecimal16(i));
                        break;
                    case ColumnType.DECIMAL32:
                        Assert.assertEquals(rr.getDecimal32(i), lr.getDecimal32(i));
                        break;
                    case ColumnType.DECIMAL64:
                        Assert.assertEquals(rr.getDecimal64(i), lr.getDecimal64(i));
                        break;
                    case ColumnType.DECIMAL128: {
                        Decimal128 expected = new Decimal128();
                        Decimal128 actual = new Decimal128();
                        rr.getDecimal128(i, expected);
                        lr.getDecimal128(i, actual);
                        Assert.assertEquals(expected.getHigh(), actual.getHigh());
                        Assert.assertEquals(expected.getLow(), actual.getLow());
                        break;
                    }
                    case ColumnType.DECIMAL256: {
                        Decimal256 expected = new Decimal256();
                        Decimal256 actual = new Decimal256();
                        rr.getDecimal256(i, expected);
                        lr.getDecimal256(i, actual);
                        Assert.assertEquals(expected.getLh(), actual.getLh());
                        Assert.assertEquals(expected.getLl(), actual.getLl());
                        Assert.assertEquals(expected.getHh(), actual.getHh());
                        Assert.assertEquals(expected.getHl(), actual.getHl());
                        break;
                    }
                    default:
                        // Unknown record type.
                        assert false;
                        break;
                }
            } catch (AssertionError e) {
                String expected = recordToString(rr, metadataExpected, genericStringMatch);
                String actual = recordToString(lr, metadataActual, genericStringMatch);
                Assert.assertEquals(
                        String.format(String.format(
                                "Row %d column %s[%s]",
                                rowIndex, columnName, ColumnType.nameOf(columnType)
                        )), expected, actual
                );
                // If above didn't fail because of types not included or double precision not enough, throw here anyway
                throw new AssertionError(String.format(
                        "Row %d column %s[%s] %s", rowIndex, columnName,
                        ColumnType.nameOf(columnType), e.getMessage()
                ));
            }
        }
    }

    private static void assertEquals(RecordMetadata metadataExpected, RecordMetadata metadataActual, boolean genericStringMatch) {
        Assert.assertEquals("Column count must be same", metadataExpected.getColumnCount(), metadataActual.getColumnCount());
        for (int i = 0, n = metadataExpected.getColumnCount(); i < n; i++) {
            Assert.assertEquals("Column name " + i, metadataExpected.getColumnName(i), metadataActual.getColumnName(i));
            int columnType1 = metadataExpected.getColumnType(i);
            columnType1 = genericStringMatch && (ColumnType.isSymbol(columnType1) || columnType1 == ColumnType.VARCHAR
                    || columnType1 == ColumnType.CHAR) ? ColumnType.STRING : columnType1;
            int columnType2 = metadataActual.getColumnType(i);
            columnType2 = genericStringMatch && (ColumnType.isSymbol(columnType2) || columnType2 == ColumnType.VARCHAR
                    || columnType2 == ColumnType.CHAR) ? ColumnType.STRING : columnType2;
            Assert.assertEquals("Column type " + i, columnType1, columnType2);
        }
    }

    private static void assertEquals(Long256 expected, Long256 actual) {
        if (expected == actual) return;
        if (actual == null) {
            Assert.fail("Expected " + toHexString(expected) + ", but was: null");
        }

        if (
                expected.getLong0() != actual.getLong0()
                        || expected.getLong1() != actual.getLong1()
                        || expected.getLong2() != actual.getLong2()
                        || expected.getLong3() != actual.getLong3()
        ) {
            Assert.assertEquals(toHexString(expected), toHexString(actual));
        }
    }

    private static void assertEqualsRecursive(
            ArrayView expected,
            ArrayView actual,
            int dim,
            int expectedFlatIndex,
            int actualFlatIndex
    ) {
        // last dimension
        int dimLen = actual.getDimLen(dim);
        if (dim == actual.getDimCount() - 1) {
            for (int i = 0; i < dimLen; i++) {
                Assert.assertEquals(
                        expected.getDouble(expectedFlatIndex + i * expected.getStride(dim)),
                        actual.getDouble(actualFlatIndex + i * actual.getStride(dim)),
                        Numbers.TOLERANCE
                );
            }
        } else {
            for (int i = 0; i < dimLen; i++) {
                assertEqualsRecursive(
                        expected,
                        actual,
                        dim + 1,
                        expectedFlatIndex + i * expected.getStride(dim),
                        actualFlatIndex + i * actual.getStride(dim)
                );
            }
        }
    }

    private static void assertInterruptedWaitTimesOutWithoutSpin0(
            ThreadMXBean bean,
            String operation,
            long timeoutNanos,
            BooleanSupplier timedWait,
            BooleanSupplier releasedWait,
            Runnable release
    ) throws Exception {
        // Resolve Os native and FFM bindings before the measured thread starts.
        Os.sleep(1);

        final AtomicLong cpuNanos = new AtomicLong(-1);
        final AtomicLong elapsedNanos = new AtomicLong(-1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final AtomicBoolean hasCompletedAfterRelease = new AtomicBoolean();
        final AtomicBoolean hasTimedOut = new AtomicBoolean();
        final AtomicBoolean isInterruptedAfter = new AtomicBoolean();
        final AtomicBoolean isInterruptedAfterTimeout = new AtomicBoolean();
        final CountDownLatch timeoutComplete = new CountDownLatch(1);
        final Thread waiter = new Thread(() -> {
            try {
                Thread.currentThread().interrupt();
                final long cpuBefore = bean.getCurrentThreadCpuTime();
                final long startNanos = System.nanoTime();
                Assert.assertTrue("CPU time measurement is disabled", cpuBefore >= 0);
                hasTimedOut.set(!timedWait.getAsBoolean());
                elapsedNanos.set(System.nanoTime() - startNanos);
                final long cpuAfter = bean.getCurrentThreadCpuTime();
                Assert.assertTrue("CPU time moved backwards", cpuAfter >= cpuBefore);
                cpuNanos.set(cpuAfter - cpuBefore);
                isInterruptedAfterTimeout.set(Thread.currentThread().isInterrupted());
                timeoutComplete.countDown();
                hasCompletedAfterRelease.set(releasedWait.getAsBoolean());
            } catch (Throwable th) {
                failure.set(th);
                timeoutComplete.countDown();
            } finally {
                isInterruptedAfter.set(Thread.currentThread().isInterrupted());
            }
        }, "interrupted-timed-waiter");
        waiter.setDaemon(true);
        waiter.start();

        final boolean isTimeoutComplete;
        try {
            isTimeoutComplete = timeoutComplete.await(10, TimeUnit.SECONDS);
        } finally {
            try {
                release.run();
            } finally {
                LockSupport.unpark(waiter);
                waiter.join(TimeUnit.SECONDS.toMillis(10));
            }
        }

        if (failure.get() != null) {
            throw new AssertionError(operation + " waiter failed", failure.get());
        }
        Assert.assertTrue(operation + " timeout did not complete", isTimeoutComplete);
        Assert.assertFalse(operation + " waiter did not stop", waiter.isAlive());
        Assert.assertTrue(operation + " did not time out", hasTimedOut.get());
        Assert.assertTrue(operation + " did not complete after release", hasCompletedAfterRelease.get());
        Assert.assertTrue(operation + " did not restore the interrupt flag on timeout", isInterruptedAfterTimeout.get());
        Assert.assertTrue(operation + " did not preserve the interrupt flag", isInterruptedAfter.get());
        Assert.assertTrue(
                operation + " returned after " + elapsedNanos.get() + "ns, before the " + timeoutNanos + "ns timeout",
                elapsedNanos.get() >= timeoutNanos
        );
        Assert.assertTrue(operation + " CPU time was not recorded", cpuNanos.get() >= 0);
        Assert.assertTrue(
                operation + " burned " + cpuNanos.get() + "ns of CPU time",
                cpuNanos.get() < TimeUnit.MILLISECONDS.toNanos(100)
        );
    }

    private static void assertStringEquals(
            RecordMetadata metaL, RecordMetadata metaR, Record lr, Record rr, boolean genericStringMatch, int col
    ) {
        int colTypeL = metaL.getColumnType(col);
        int colTypeR = metaR.getColumnType(col);
        // Two values of equal bytes compare equal whatever their ASCII flags say, and a wrong flag
        // makes string functions return wrong results.
        if (colTypeL == ColumnType.VARCHAR) {
            assertAsciiCompliance(lr.getVarcharA(col));
        }
        if (colTypeR == ColumnType.VARCHAR) {
            assertAsciiCompliance(rr.getVarcharA(col));
        }
        if (genericStringMatch && colTypeL != colTypeR) {
            if (colTypeL != ColumnType.VARCHAR && colTypeR != ColumnType.VARCHAR) {
                CharSequence left = readAsCharSequence(colTypeL, lr, col);
                CharSequence right = readAsCharSequence(colTypeR, rr, col);
                TestUtils.assertEquals(left, right);
            } else {
                if (colTypeL == ColumnType.VARCHAR) {
                    Utf8Sequence left = lr.getVarcharA(col);
                    CharSequence right = readAsCharSequence(colTypeR, rr, col);
                    if (!Utf8s.equalsUtf16Nc(right, left)) {
                        Assert.fail("Expected " + right + ", but was: " + left);
                    }
                    assertPtrCompliance(left);
                } else {
                    CharSequence left = readAsCharSequence(colTypeL, lr, col);
                    Utf8Sequence right = rr.getVarcharA(col);
                    if (!Utf8s.equalsUtf16Nc(left, right)) {
                        Assert.fail("Expected " + right + ", but was: " + left);
                    }
                    assertPtrCompliance(right);
                }
            }
            return;
        }

        switch (colTypeL) {
            case ColumnType.SYMBOL:
                TestUtils.assertEquals(rr.getSymA(col), lr.getSymA(col));
                break;
            case ColumnType.STRING:
                TestUtils.assertEquals(rr.getStrA(col), lr.getStrA(col));
                break;
            case ColumnType.VARCHAR: {
                final Utf8Sequence expected = rr.getVarcharA(col);
                final Utf8Sequence actual = lr.getVarcharA(col);
                TestUtils.assertEquals(expected, actual);
                assertPtrCompliance(expected);
                assertPtrCompliance(actual);
                break;
            }
            default:
                throw new UnsupportedOperationException("Unexpected column type: " + ColumnType.nameOf(colTypeL));
        }
    }

    private static void assertWaitDoesNotSpin(
            String operation,
            Runnable wait,
            @NotNull Object waitBlocker,
            @Nullable EventualCode waitReady,
            Runnable release,
            boolean isInitiallyInterrupted
    ) throws Exception {
        try (ThreadMetricsScope<ThreadMXBean> scope = threadCpuTimeScope()) {
            assertWaitDoesNotSpin0(
                    scope.getBean(),
                    operation,
                    wait,
                    waitBlocker,
                    waitReady,
                    release,
                    isInitiallyInterrupted
            );
        }
    }

    private static void assertWaitDoesNotSpin0(
            ThreadMXBean bean,
            String operation,
            Runnable wait,
            @NotNull Object waitBlocker,
            @Nullable EventualCode waitReady,
            Runnable release,
            boolean isInitiallyInterrupted
    ) throws Exception {
        // Resolve Os native and FFM bindings before the measured thread starts.
        Os.sleep(1);

        final AtomicLong cpuNanos = new AtomicLong(-1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final AtomicBoolean isInterruptedAfter = new AtomicBoolean();
        final AtomicBoolean isWaitComplete = new AtomicBoolean();
        final CountDownLatch waiterStarted = new CountDownLatch(1);
        final Thread waiter = new Thread(() -> {
            if (isInitiallyInterrupted) {
                Thread.currentThread().interrupt();
            }
            final long cpuBefore = bean.getCurrentThreadCpuTime();
            waiterStarted.countDown();
            try {
                Assert.assertTrue("CPU time measurement is disabled", cpuBefore >= 0);
                wait.run();
                isWaitComplete.set(true);
                final long cpuAfter = bean.getCurrentThreadCpuTime();
                Assert.assertTrue("CPU time moved backwards", cpuAfter >= cpuBefore);
                cpuNanos.set(cpuAfter - cpuBefore);
            } catch (Throwable th) {
                failure.set(th);
            } finally {
                isInterruptedAfter.set(Thread.currentThread().isInterrupted());
            }
        }, "waiter");
        waiter.setDaemon(true);
        waiter.start();

        try {
            Assert.assertTrue(
                    operation + " waiter did not start",
                    waiterStarted.await(10, TimeUnit.SECONDS)
            );
            assertEventually(
                    () -> Assert.assertSame(
                            operation + " waiter did not enter the target park",
                            waitBlocker,
                            LockSupport.getBlocker(waiter)
                    ),
                    5
            );
            if (waitReady != null) {
                assertEventually(waitReady, 5);
            }
            Thread.sleep(500);
            Assert.assertFalse(operation + " returned before release", isWaitComplete.get());
        } finally {
            try {
                release.run();
            } finally {
                LockSupport.unpark(waiter);
                waiter.join(TimeUnit.SECONDS.toMillis(10));
            }
        }

        Assert.assertFalse(operation + " waiter did not stop", waiter.isAlive());
        if (failure.get() != null) {
            throw new AssertionError(operation + " waiter failed", failure.get());
        }
        Assert.assertTrue(operation + " did not complete", isWaitComplete.get());
        Assert.assertEquals(
                operation + " changed the interrupt flag",
                isInitiallyInterrupted,
                isInterruptedAfter.get()
        );
        Assert.assertTrue(operation + " CPU time was not recorded", cpuNanos.get() >= 0);
        Assert.assertTrue(
                operation + " burned " + cpuNanos.get() + "ns of CPU time",
                cpuNanos.get() < TimeUnit.MILLISECONDS.toNanos(100)
        );
    }

    private static Object[][] cartesianProduct(Object[][] values, int offset) {
        Object[] currentLvlValues = values[offset];
        if (currentLvlValues.length == 0) {
            throw new AssertionError("Expected at least one value [offset=" + offset + "]");
        }

        if (values.length - offset == 1) {
            // the last level
            Object[][] result = new Object[currentLvlValues.length][1];
            for (int i = 0; i < currentLvlValues.length; i++) {
                result[i][0] = currentLvlValues[i];
            }
            return result;
        }

        Object[][] lowerLvlValues = cartesianProduct(values, offset + 1);
        Object[][] res = new Object[currentLvlValues.length * lowerLvlValues.length][lowerLvlValues[0].length + 1];
        for (int i = 0; i < currentLvlValues.length; i++) {
            for (int j = 0; j < lowerLvlValues.length; j++) {
                int m = i * lowerLvlValues.length + j;
                res[m][0] = currentLvlValues[i];
                System.arraycopy(lowerLvlValues[j], 0, res[m], 1, lowerLvlValues[0].length);
            }
        }
        return res;
    }

    // Independent oracle for the SHOW PARTITIONS / table_partitions() seqTxn column: reads
    // each live partition's seqTxn straight from _txn (native) or the _pm footer (parquet),
    // never via the factory under test. Keyed by the rendered partition name. Absent names
    // (detached/attachable rows) resolve to -1 in the substitution loop, matching the factory.
    private static ObjObjHashMap<String, Long> findPartitionSeqTxns(
            Utf8Sequence root,
            String tableName,
            CairoEngine engine
    ) {
        ObjObjHashMap<String, Long> seqTxns = new ObjObjHashMap<>();
        TableToken tableToken = engine.verifyTableName(tableName);
        FilesFacade ff = engine.getConfiguration().getFilesFacade();
        StringSink nameSink = new StringSink();
        try (
                TableReader reader = engine.getReader(tableToken);
                Path path = new Path().of(root).concat(tableToken)
        ) {
            int rootLen = path.size();
            TxReader txReader = reader.getTxFile();
            int partitionBy = reader.getPartitionedBy();
            int timestampType = reader.getMetadata().getTimestampType();
            for (int i = 0, n = txReader.getPartitionCount(); i < n; i++) {
                long timestamp = txReader.getPartitionTimestampByIndex(i);
                nameSink.clear();
                PartitionBy.setSinkForPartition(nameSink, timestampType, partitionBy, timestamp);
                long seqTxn;
                if (txReader.isPartitionParquet(i)) {
                    // _txn field 3 holds the parquet file size; the seqTxn is in the _pm footer.
                    path.trimTo(rootLen);
                    TableUtils.setPathForNativePartition(path, timestampType, partitionBy, timestamp, txReader.getPartitionNameTxn(i));
                    seqTxn = readSeqTxnForVersion(
                            ff,
                            path.concat(TableUtils.PARQUET_METADATA_FILE_NAME).$(),
                            txReader.getPartitionParquetFileSize(i)
                    );
                } else {
                    seqTxn = txReader.getNativePartitionSeqTxn(i);
                }
                seqTxns.put(nameSink.toString(), seqTxn);
            }
        }
        return seqTxns;
    }

    private static ObjObjHashMap<String, Long> findPartitionSizes(
            Utf8Sequence root,
            String tableName,
            CairoEngine engine,
            StringSink sink
    ) {
        ObjObjHashMap<String, Long> sizes = new ObjObjHashMap<>();
        TableToken tableToken = engine.verifyTableName(tableName);
        try (Path path = new Path().of(root).concat(tableToken)) {
            int len = path.size();
            long pFind = Files.findFirst(path.$());
            try {
                do {
                    long namePtr = Files.findName(pFind);
                    if (Files.notDots(namePtr)) {
                        sink.clear();
                        Utf8s.utf8ToUtf16Z(namePtr, sink);
                        path.trimTo(len).concat(sink).$();
                        int n = sink.length();
                        int limit = n;
                        for (int i = 0; i < n; i++) {
                            if (sink.charAt(i) == '.' && i < n - 1) {
                                char c = sink.charAt(i + 1);
                                if (c >= '0' && c <= '9') {
                                    limit = i;
                                    break;
                                }
                            }
                        }
                        sink.clear(limit);
                        sizes.put(sink.toString(), Files.getDirSize(path));
                    }
                } while (Files.findNext(pFind) > 0);
            } finally {
                Files.findClose(pFind);
            }
        }
        return sizes;
    }

    private static StringSink getTlSink() {
        StringSink ss = tlSink.get();
        ss.clear();
        return ss;
    }

    // The expected result of forEachCaseVariantPair(): equal length, and equal chars once each goes through
    // Character.toLowerCase().
    private static boolean isEqualIgnoringCase(String l, String r) {
        if (l.length() != r.length()) {
            return false;
        }
        for (int i = 0, n = l.length(); i < n; i++) {
            if (Character.toLowerCase(l.charAt(i)) != Character.toLowerCase(r.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isInstanceOfAny(Set<Class<?>> types, Throwable error) {
        for (Class<?> type : types) {
            if (type.isInstance(error)) {
                return true;
            }
        }
        return false;
    }

    private static long partitionIncrement(TimestampDriver driver, int partitionBy, long fromTimestamp, int totalRows, int partitionCount) {
        long increment = 0;
        if (PartitionBy.isPartitioned(partitionBy)) {
            final TimestampDriver.PartitionAddMethod partitionAddMethod = PartitionBy.getPartitionAddMethod(driver.getTimestampType(), partitionBy);
            assert partitionAddMethod != null;
            long toTs = partitionAddMethod.calculate(fromTimestamp, partitionCount) - fromTimestamp - driver.fromSeconds(1);
            increment = totalRows > 0 ? Math.max(toTs / totalRows, 1) : 0;
        }
        return increment;
    }

    private static char readAsChar(RecordMetadata metaR, Record rr, int col) {
        switch (metaR.getColumnType(col)) {
            case ColumnType.CHAR:
                return rr.getChar(col);
            case ColumnType.SYMBOL:
                CharSequence symbol = rr.getSymA(0);
                Assert.assertTrue(symbol == null || symbol.length() == 1);
                return symbol == null ? 0 : symbol.charAt(0);
            case ColumnType.STRING:
                CharSequence str = rr.getStrA(col);
                Assert.assertTrue(str == null || str.length() == 1);
                return str != null ? str.charAt(0) : 0;
            case ColumnType.VARCHAR:
                Utf8Sequence vc = rr.getVarcharA(col);
                Assert.assertTrue(vc == null || vc.size() == 1);
                return vc == null ? 0 : vc.asAsciiCharSequence().charAt(0);
            default:
                throw new UnsupportedOperationException("Unexpected column type: " + ColumnType.nameOf(metaR.getColumnType(col)));
        }
    }

    @Nullable
    private static CharSequence readAsCharSequence(int columnType, Record rr, int col) {
        return switch (columnType) {
            case ColumnType.SYMBOL -> rr.getSymA(col);
            case ColumnType.STRING -> rr.getStrA(col);
            case ColumnType.VARCHAR -> {
                Utf8Sequence vc = rr.getVarcharA(col);
                yield vc == null ? null : vc.toString();
            }
            default ->
                    throw new UnsupportedOperationException("Unexpected column type: " + ColumnType.nameOf(columnType));
        };
    }

    private static String recordToString(Record record, RecordMetadata metadata, boolean genericStringMatch) {
        StringSink sink = getTlSink();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            CursorPrinter.printColumn(record, metadata, i, sink, genericStringMatch, false);
            if (i < n - 1) {
                sink.put('\t');
            }
        }
        return sink.toString();
    }

    private static void releaseThreadAllocationScope(com.sun.management.ThreadMXBean bean) {
        synchronized (threadAllocationLock) {
            assert threadAllocationScopeCount > 0;
            if (--threadAllocationScopeCount == 0 && !isThreadAllocationInitiallyEnabled) {
                bean.setThreadAllocatedMemoryEnabled(false);
            }
        }
    }

    private static void releaseThreadCpuTimeScope(ThreadMXBean bean) {
        synchronized (threadCpuTimeLock) {
            assert threadCpuTimeScopeCount > 0;
            if (--threadCpuTimeScopeCount == 0 && !isThreadCpuTimeInitiallyEnabled) {
                bean.setThreadCpuTimeEnabled(false);
            }
        }
    }

    private static CharSequence reverseLines(CharSequence expected) {
        String[] lines = expected.toString().split("\n");
        StringSink sink = new StringSink(expected.length());
        for (int i = 0, n = lines.length; i < n; i++) {
            sink.put(lines[n - i - 1]).put('\n');
        }
        return sink;
    }

    /**
     * Reads a seed override off a system property, falling back to the clock-derived
     * default. A failing fuzz run prints its seeds; passing them back through
     * {@code -Dfuzz.s0=<s0> -Dfuzz.s1=<s1>} replays the same draw, which is what makes a
     * CI fuzz failure actionable at all. Without an override the seeds stay clock-derived,
     * so ordinary runs keep exploring new cases.
     */
    private static long seedOf(String propertyName, long defaultSeed) {
        final String value = System.getProperty(propertyName);
        if (value == null) {
            return defaultSeed;
        }
        try {
            return Numbers.parseLong(value);
        } catch (NumericException e) {
            throw new IllegalArgumentException("invalid seed override [" + propertyName + "=" + value + ']');
        }
    }

    private static String toHexString(Long256 expected) {
        return Long.toHexString(expected.getLong0())
                + " " + Long.toHexString(expected.getLong1())
                + " " + Long.toHexString(expected.getLong2())
                + " " + Long.toHexString(expected.getLong3());
    }

    static void addAllRecordsToMap(StringSink sink, RecordCursor cursor, RecordMetadata metadata, Map<String, Integer> map) {
        cursor.toTop();
        Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            addRecordToMap(sink, record, metadata, map, false);
        }
    }

    static void addRecordToMap(
            StringSink sink, Record record, RecordMetadata metadata, Map<String, Integer> map, boolean genericStringMatch
    ) {
        sink.clear();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            CursorPrinter.printColumn(record, metadata, i, sink, genericStringMatch, true, "<null>");
        }
        String printed = sink.toString();
        map.compute(
                printed, (_, i) -> {
                    if (i == null) {
                        return 1;
                    }
                    return i + 1;
                }
        );
    }

    static Connection getConnectionForUser(String username, String password, int pgPort) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", username);
        properties.setProperty("password", password);
        return DriverManager.getConnection(getPgConnectionUri(pgPort), properties);
    }

    /**
     * Spreads a clock reading over all 64 bits of a seed: returns the first value of SplitMix64 seeded with it. Rnd
     * carries the bits of its seeds into the high bits of its values slowly, so Rnds seeded with close raw readings,
     * such as those of tests that start close together, draw nearly the same first values.
     */
    static long mixSeed(long value) {
        long z = value + 0x9e3779b97f4a7c15L;
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    @FunctionalInterface
    public interface CaseVariantPairConsumer {
        void accept(String l, String r, boolean isEqualIgnoringCase);
    }

    public interface CheckedIntFunction {
        int get() throws Throwable;
    }

    @FunctionalInterface
    public interface CheckedRunnable {
        void run() throws Throwable;
    }

    public interface CheckedSupplier<T> {
        T get() throws Throwable;
    }

    public interface EventualCode {
        void run() throws Exception;
    }

    @FunctionalInterface
    public interface LeakProneCode {
        void run() throws Exception;
    }

    public static class LeakCheck implements QuietCloseable {
        private final int addrInfoCount;
        private final long cachedFileCount;
        private final long fileCount;
        private final String fileDebugInfo;
        private final long mem;
        private final long[] memoryUsageByTag = new long[MemoryTag.SIZE];
        private final int sockAddrCount;
        private final long writerInvariantViolationCount;

        public LeakCheck() {
            writerInvariantViolationCount = WriterInvariantChecker.getViolationCount();
            Files.getMmapCache().asyncMunmap();
            Path.clearThreadLocals();
            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
            CLOSEABLE.forEach(Misc::free);
            mem = Unsafe.getMemUsed();
            for (int i = MemoryTag.MMAP_DEFAULT; i < MemoryTag.SIZE; i++) {
                memoryUsageByTag[i] = Unsafe.getMemUsedByTag(i);
            }

            Assert.assertTrue("Initial file unsafe mem should be >= 0", mem >= 0);
            fileCount = Files.getOpenFileCount();
            cachedFileCount = Files.getOpenCachedFileCount();
            fileDebugInfo = Files.getOpenFdDebugInfo();
            Assert.assertTrue("Initial file count should be >= 0", fileCount >= 0);

            addrInfoCount = Net.getAllocatedAddrInfoCount();
            Assert.assertTrue("Initial allocated addrinfo count should be >= 0", addrInfoCount >= 0);

            sockAddrCount = Net.getAllocatedSockAddrCount();
            Assert.assertTrue("Initial allocated sockaddr count should be >= 0", sockAddrCount >= 0);
        }

        @Override
        public void close() {
            Path.clearThreadLocals();
            Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
            CLOSEABLE.forEach(Misc::free);
            final long writerInvariantViolations = WriterInvariantChecker.getViolationCount() - writerInvariantViolationCount;
            if (writerInvariantViolations > 0) {
                Assert.fail("writer invariant violated " + writerInvariantViolations + " time(s), last: "
                        + WriterInvariantChecker.getLastViolation());
            }
            if (cachedFileCount != Files.getOpenCachedFileCount() || fileCount != Files.getOpenFileCount()) {
                Assert.fail(
                        "expected: cached file descriptors: " + cachedFileCount +
                                ", expected OS file descriptors: " + fileCount +
                                ", list: " + fileDebugInfo +
                                " actual: cached file descriptors: " + Files.getOpenCachedFileCount() +
                                ", OS file descriptors: " + Files.getOpenFileCount() +
                                ", list: " + Files.getOpenFdDebugInfo()
                );
            }

            Files.getMmapCache().asyncMunmap();

            // Checks that the same tag used for allocation and freeing native memory
            long memAfter = Unsafe.getMemUsed();
            long memNativeSqlCompilerDiff = 0;
            long memNativeMemoryTrackerDiff = 0;
            Assert.assertTrue(memAfter > -1);
            if (mem != memAfter) {
                for (int i = MemoryTag.MMAP_DEFAULT; i < MemoryTag.SIZE; i++) {
                    long actualMemByTag = Unsafe.getMemUsedByTag(i);
                    if (memoryUsageByTag[i] != actualMemByTag) {
                        if (i == MemoryTag.NATIVE_SQL_COMPILER) {
                            // SqlCompiler memory is not released immediately as compilers are pooled
                            Assert.assertTrue(actualMemByTag >= memoryUsageByTag[i]);
                            memNativeSqlCompilerDiff = actualMemByTag - memoryUsageByTag[i];
                        } else if (i == MemoryTag.NATIVE_MEMORY_TRACKER) {
                            // A deficit is legitimate: a nested leak check can baseline a tracker the
                            // enclosing scope pooled, then the teardown's engine.clear() drains it. A
                            // surplus, by contrast, is a tracker acquired and never released - a leak.
                            Assert.assertTrue(
                                    "Memory usage by tag: " + MemoryTag.nameOf(i)
                                            + ", difference: " + (actualMemByTag - memoryUsageByTag[i]),
                                    actualMemByTag <= memoryUsageByTag[i]
                            );
                            memNativeMemoryTrackerDiff = actualMemByTag - memoryUsageByTag[i];
                        } else {
                            Assert.assertEquals(
                                    "Memory usage by tag: " + MemoryTag.nameOf(i)
                                            + ", difference: " + (actualMemByTag - memoryUsageByTag[i]),
                                    memoryUsageByTag[i], actualMemByTag
                            );
                            Assert.assertTrue(actualMemByTag > -1);
                        }
                    }
                }
                Assert.assertEquals(mem + memNativeSqlCompilerDiff + memNativeMemoryTrackerDiff, memAfter);
            }

            int addrInfoCountAfter = Net.getAllocatedAddrInfoCount();
            Assert.assertTrue(addrInfoCountAfter > -1);
            if (addrInfoCount != addrInfoCountAfter) {
                Assert.fail("AddrInfo allocation count before the test: " + addrInfoCount
                        + ", after the test: " + addrInfoCountAfter);
            }

            int sockAddrCountAfter = Net.getAllocatedSockAddrCount();
            Assert.assertTrue(sockAddrCountAfter > -1);
            if (sockAddrCount != sockAddrCountAfter) {
                Assert.fail("SockAddr allocation count before the test: " + sockAddrCount
                        + ", after the test: " + sockAddrCountAfter);
            }
        }
    }

    public static final class ThreadMetricsScope<T extends ThreadMXBean> implements AutoCloseable {
        private final T bean;
        private final Runnable release;
        private boolean isClosed;

        private ThreadMetricsScope(T bean, Runnable release) {
            this.bean = bean;
            this.release = release;
        }

        @Override
        public void close() {
            if (!isClosed) {
                isClosed = true;
                release.run();
            }
        }

        public T getBean() {
            return bean;
        }
    }
}
