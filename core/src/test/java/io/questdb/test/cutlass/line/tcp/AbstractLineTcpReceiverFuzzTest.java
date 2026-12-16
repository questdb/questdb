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

package io.questdb.test.cutlass.line.tcp;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.line.tcp.LineTcpReceiver;
import io.questdb.griffin.SqlException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.datetime.nanotime.NanosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.cutlass.line.tcp.load.LineData;
import io.questdb.test.cutlass.line.tcp.load.TableData;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.cairo.ColumnType.*;

abstract class AbstractLineTcpReceiverFuzzTest extends AbstractLineTcpReceiverTest {

    protected static final Log LOG = LogFactory.getLog(AbstractLineTcpReceiverTest.class);
    static final int UPPERCASE_TABLE_RANDOMIZE_FACTOR = 2;
    private static final int MAX_NUM_OF_SKIPPED_COLS = 2;
    private static final int NEW_COLUMN_RANDOMIZE_FACTOR = 2;
    private static final int SEND_SYMBOLS_WITH_SPACE_RANDOMIZE_FACTOR = 2;
    protected final short[] colTypes = new short[]{STRING, DOUBLE, DOUBLE, DOUBLE, STRING, DOUBLE};
    private final String[][] colNameBases = new String[][]{
            {"terület", "TERÜLet", "tERülET", "TERÜLET"},
            {"temperature", "TEMPERATURE", "Temperature", "TempeRaTuRe"},
            {"humidity", "HUMIdity", "HumiditY", "HUmiDIty", "HUMIDITY", "Humidity"},
            {"hőmérséklet", "HŐMÉRSÉKLET", "HŐmérséKLEt", "hőMÉRséKlET"},
            {"notes", "NOTES", "NotEs", "noTeS"},
            {"ветер", "Ветер", "ВЕТЕР", "вЕТЕр", "ВетЕР"}
    };
    private final String[] colValueBases = new String[]{"europe", "8", "2", "1", "note", "6"};
    private final char[] nonAsciiChars = {'ó', 'í', 'Á', 'ч', 'Ъ', 'Ж', 'ю', 0x3000, 0x3080, 0x3a55};
    private final String[][] tagNameBases = new String[][]{
            {"location", "Location", "LOCATION", "loCATion", "LocATioN"},
            {"city", "ciTY", "CITY"}
    };
    private final String[] tagValueBases = new String[]{"us-midwest", "London"};
    private final AtomicLong timestampMicros = new AtomicLong(1465839830102300L);
    protected int numOfIterations;
    protected int numOfLines;
    protected int numOfTables;
    protected int numOfThreads;
    protected boolean pinTablesToThreads;
    protected Rnd random;
    protected ConcurrentHashMap<CharSequence> tableNames;
    protected LowerCaseCharSequenceObjHashMap<TableData> tables;
    protected long waitBetweenIterationsMillis;
    protected boolean walEnabled;
    // the cairo.max.uncommitted.rows of the view-backfill mode, see initBackfillViewParameters()
    private int backfillMaxUncommittedRows;
    private int columnReorderingFactor = -1;
    private int columnSkipFactor = -1;
    private boolean diffCasesInColNames = false;
    private int duplicatesFactor = -1;
    private volatile String errorMsg = null;
    private boolean exerciseTags = true;
    private boolean isBackfillViewMode;
    private int newColumnFactor = -1;
    private int nonAsciiValueFactor = -1;
    private boolean sendSymbolsWithSpace = false;
    private SOCountDownLatch threadPushFinished;
    private long timestampMark = -1;

    public AbstractLineTcpReceiverFuzzTest() {
        this.walEnabled = TestUtils.isWal();
    }

    public void runTest() throws Exception {
        if (isBackfillViewMode) {
            runInContext(receiver -> new BackfillViewRun(receiver).run(), false, BackfillViewRun.NO_COMMIT_MILLIS);
        } else {
            runTest(this::handleWriterPoolEvent, 250);
        }
    }

    @Before
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, walEnabled);
        random = TestUtils.generateRandom(getLog());
    }

    private CharSequence addColumn(LineData line, int colIndex) {
        final CharSequence colName = generateColumnName(colIndex, false);
        final CharSequence colValue = generateColumnValue(colIndex);
        line.addColumn(colName, colValue);
        return colName;
    }

    private void addDuplicateColumn(LineData line, int colIndex, CharSequence colName) {
        if (shouldFuzz(duplicatesFactor)) {
            final CharSequence colValueDupe = generateColumnValue(colIndex);
            line.addColumn(colName, colValueDupe);
        }
    }

    private void addDuplicateTag(LineData line, int tagIndex, CharSequence tagName) {
        if (shouldFuzz(duplicatesFactor)) {
            final CharSequence tagValueDupe = generateTagValue(tagIndex);
            line.addTag(tagName, tagValueDupe);
        }
    }

    private void addNewColumn(LineData line) {
        if (shouldFuzz(newColumnFactor)) {
            final int extraColIndex = random.nextInt(colNameBases.length);
            final CharSequence colNameNew = generateColumnName(extraColIndex, true);
            final CharSequence colValueNew = generateColumnValue(extraColIndex);
            line.addColumn(colNameNew, colValueNew);
        }
    }

    private void addNewTag(LineData line) {
        if (shouldFuzz(newColumnFactor)) {
            final int extraTagIndex = random.nextInt(tagNameBases.length);
            final CharSequence tagNameNew = generateTagName(extraTagIndex, true);
            final CharSequence tagValueNew = generateTagValue(extraTagIndex);
            line.addTag(tagNameNew, tagValueNew);
        }
    }

    private CharSequence addTag(LineData line, int tagIndex) {
        final CharSequence tagName = generateTagName(tagIndex, false);
        final CharSequence tagValue = generateTagValue(tagIndex);
        line.addTag(tagName, tagValue);
        return tagName;
    }

    private void assertTable(TableData table) throws SqlException {
        if (table.size() < 1) {
            return;
        }
        final CharSequence tableName = tableNames.get(table.getName());
        if (tableName == null) {
            throw new RuntimeException("Table name is missing");
        }
        try (TableReader reader = getReader(tableName)) {
            getLog().info().$("table.getName(): ").$safe(table.getName()).$(", tableName: ").$safe(tableName)
                    .$(", table.size(): ").$(table.size()).$(", reader.size(): ").$(reader.size()).$();
            final TableReaderMetadata metadata = reader.getMetadata();
            final CharSequence expected = table.generateRows(metadata);
            getLog().info().$safe(table.getName()).$(" expected:\n").$safe(expected).$();

            if (timestampMark < 0L) {
                try (TestTableReaderRecordCursor cursor = new TestTableReaderRecordCursor().of(reader)) {
                    // Assert reader min timestamp
                    long txnMinTs = reader.getMinTimestamp();
                    int timestampIndex = reader.getMetadata().getTimestampIndex();
                    if (cursor.hasNext()) {
                        long dataMinTs = cursor.getRecord().getLong(timestampIndex);
                        Assert.assertEquals(dataMinTs, txnMinTs);
                        cursor.toTop();
                    }

                    try {
                        assertCursorTwoPass(expected, cursor, metadata);
                    } catch (AssertionError e) {
                        throw new AssertionError("Table: " + table.getName(), e);
                    }
                }
            } else {
                final String sql = tableName + " where timestamp > " + timestampMark;
                try (RecordCursorFactory factory = select(sql)) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        // Extract for safe logging
                        CharSequence name = table.getName();
                        int size = table.size();
                        long cursorSize = cursor.size();

                        getLog().info().$("table.getName(): ").$(name).$(", tableName: ").$safe(tableName)
                                .$(", table.size(): ").$(size).$(", cursor.size(): ").$(cursorSize).$();
                        assertCursorTwoPass(expected, cursor, metadata);
                    }
                }
            }
        }
    }

    private String generateColumnName(int index, boolean randomize) {
        return generateName(colNameBases[index], randomize);
    }

    private String generateColumnValue(int index) {
        return generateValue(colTypes[index], colValueBases[index]);
    }

    private String generateName(String[] names, boolean randomize) {
        final int caseIndex = diffCasesInColNames ? random.nextInt(names.length) : 0;
        final String postfix = randomize ? Integer.toString(random.nextInt(NEW_COLUMN_RANDOMIZE_FACTOR)) : "";
        return names[caseIndex] + postfix;
    }

    private int[] generateOrdering(int numOfCols) {
        final int[] columnOrdering = new int[numOfCols];
        if (shouldFuzz(columnReorderingFactor)) {
            final List<Integer> indexes = new ArrayList<>();
            for (int i = 0; i < columnOrdering.length; i++) {
                indexes.add(i);
            }
            Collections.shuffle(indexes);
            for (int i = 0; i < columnOrdering.length; i++) {
                columnOrdering[i] = indexes.get(i);
            }
        } else {
            for (int i = 0; i < columnOrdering.length; i++) {
                columnOrdering[i] = i;
            }
        }
        return columnOrdering;
    }

    private String generateTagName(int index, boolean randomize) {
        return generateName(tagNameBases[index], randomize);
    }

    private String generateTagValue(int index) {
        return generateValue(SYMBOL, tagValueBases[index]);
    }

    private String generateValue(short type, String valueBase) {
        final String postfix;
        switch (type) {
            case DOUBLE:
                postfix = random.nextInt(9) + ".0";
                return valueBase + postfix;
            case SYMBOL:
                postfix = Character.toString(shouldFuzz(nonAsciiValueFactor) ? nonAsciiChars[random.nextInt(nonAsciiChars.length)] : random.nextChar());
                if (sendSymbolsWithSpace && random.nextInt(SEND_SYMBOLS_WITH_SPACE_RANDOMIZE_FACTOR) == 0) {
                    final int spaceIndex = random.nextInt(valueBase.length() - 1);
                    valueBase = valueBase.substring(0, spaceIndex) + "  " + valueBase.substring(spaceIndex);
                }
                return valueBase + postfix;
            case STRING:
                postfix = Character.toString(shouldFuzz(nonAsciiValueFactor) ? nonAsciiChars[random.nextInt(nonAsciiChars.length)] : random.nextChar());
                return "\"" + valueBase + postfix + "\"";
            default:
                return valueBase;
        }
    }

    private int[] getColumnIndexes() {
        return skipColumns(generateOrdering(colNameBases.length));
    }

    private CharSequence getTableName(int tableIndex) {
        return getTableName(tableIndex, false);
    }

    private int[] getTagIndexes() {
        return skipColumns(generateOrdering(tagNameBases.length));
    }

    // Tracks the names of the weather tables and the permits of their writers, from the writer pools' events.
    private void handleWriterPoolEvent(byte factoryType, long thread, TableToken token, short event, short segment, short position) {
        String tableName = token.getTableName();
        if (walEnabled) {
            // There is no locking as such in WAL, so we treat writer return as an unlock event.
            if (PoolListener.isWalOrWriter(factoryType) && event == PoolListener.EV_GET) {
                handleWriterUnlockEvent(tableName);
                handleWriterGetEvent(tableName);
            }
            if (PoolListener.isWalOrWriter(factoryType) && event == PoolListener.EV_RETURN) {
                handleWriterUnlockEvent(tableName);
                handleWriterReturnEvent(tableName);
            }
        } else {
            if (factoryType == PoolListener.SRC_SEQUENCER_METADATA && event == PoolListener.EV_UNLOCKED) {
                handleWriterUnlockEvent(tableName);
            }
            if (PoolListener.isWalOrWriter(factoryType) && event == PoolListener.EV_GET) {
                handleWriterGetEvent(tableName);
            }
            if (PoolListener.isWalOrWriter(factoryType) && event == PoolListener.EV_RETURN) {
                handleWriterReturnEvent(tableName);
            }
        }
    }

    private boolean shouldFuzz(int fuzzFactor) {
        return fuzzFactor > 0 && random.nextInt(fuzzFactor) == 0;
    }

    private int[] skipColumns(int[] originalColumnIndexes) {
        if (shouldFuzz(columnSkipFactor)) {
            // avoid list here and just copy slices of the original array into the new one
            final List<Integer> indexes = new ArrayList<>();
            for (int originalColumnIndex : originalColumnIndexes) {
                indexes.add(originalColumnIndex);
            }
            final int numOfSkippedCols = random.nextInt(MAX_NUM_OF_SKIPPED_COLS) + 1;
            for (int i = 0; i < numOfSkippedCols; i++) {
                final int skipIndex = random.nextInt(indexes.size());
                indexes.remove(skipIndex);
            }
            final int[] columnIndexes = new int[indexes.size()];
            for (int i = 0; i < columnIndexes.length; i++) {
                columnIndexes[i] = indexes.get(i);
            }
            return columnIndexes;
        }
        return originalColumnIndexes;
    }

    // return false means data is not in the table yet and should be called again
    boolean checkTable(TableData table) throws SqlException {
        final CharSequence tableName = tableNames.get(table.getName());
        if (tableName == null) {
            getLog().info().$safe(table.getName()).$(" has not been created yet").$();
            return false;
        }

        if (timestampMark < 0L) {
            try (TableReader reader = getReader(tableName)) {
                getLog().info().$("table.getName(): ").$safe(table.getName()).$(", tableName: ").$safe(tableName)
                        .$(", table.size(): ").$(table.size()).$(", reader.size(): ").$(reader.size()).$();
                return table.size() <= reader.size();
            } catch (CairoException ex) {
                if (ex.getFlyweightMessage().toString().contains("table does not exist")) {
                    getLog().info().$("table.getName(): ").$safe(table.getName()).$(", tableName: ").$safe(tableName)
                            .$(", table.size(): ").$(table.size()).$(", reader.size(): table does not exist").$();
                    return table.size() <= 0;
                } else {
                    throw ex;
                }
            }
        }

        final String sql = tableName + " where timestamp > " + timestampMark;
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                // Extract vars for safe logging
                long size = 0;
                while (cursor.hasNext()) {
                    size++;
                }
                int tableSize = table.size();
                CharSequence name = table.getName();

                getLog().info().$("table.getName(): ")
                        .$safe(name).$(", tableName: ").$safe(tableName)
                        .$(", table.size(): ").$(tableSize)
                        .$(", cursor.size(): ").$(size).$();
                return tableSize <= size;
            }
        } catch (SqlException ex) {
            if (ex.getFlyweightMessage().toString().contains("table does not exist")
                    || ex.getFlyweightMessage().toString().contains("table directory is of unknown format")) {

                // Extract vars for safe logging
                int size = table.size();
                CharSequence name = table.getName();

                getLog().info().$("table.getName(): ")
                        .$safe(name).$(", tableName: ").$safe(tableName)
                        .$(", table.size(): ").$(size)
                        .$(", cursor.size(): table does not exist")
                        .$();

                return size <= 0;
            } else {
                throw ex;
            }
        }
    }

    protected void clearTables() {
        final ObjList<CharSequence> names = tables.keys();
        for (int i = 0, n = names.size(); i < n; i++) {
            final CharSequence tableName = names.get(i);
            final TableData table = tables.get(tableName);
            table.clear();
        }
    }

    protected LineData generateLine() {
        final LineData line = new LineData(timestampMicros.incrementAndGet());
        if (exerciseTags) {
            final int[] tagIndexes = getTagIndexes();
            for (final int tagIndex : tagIndexes) {
                final CharSequence tagName = addTag(line, tagIndex);
                addDuplicateTag(line, tagIndex, tagName);
                addNewTag(line);
            }
        }
        final int[] columnIndexes = getColumnIndexes();
        for (final int colIndex : columnIndexes) {
            final CharSequence colName = addColumn(line, colIndex);
            addDuplicateColumn(line, colIndex, colName);
            addNewColumn(line);
        }
        return line;
    }

    protected abstract Log getLog();

    protected CharSequence getTableName(int tableIndex, boolean randomCase) {
        final String tableName;
        if (randomCase) {
            tableName = random.nextInt(UPPERCASE_TABLE_RANDOMIZE_FACTOR) == 0 ? "WEATHER" : "weather";
        } else {
            tableName = "weather";
        }
        return tableName + tableIndex;
    }

    @Override
    protected int getWorkerCount() {
        return 4;
    }

    void handleWriterGetEvent(CharSequence name) {
        final TableData table = tables.get(name);
        if (table != null) {
            table.obtainPermit();
        }
    }

    void handleWriterReturnEvent(CharSequence name) {
        final TableData table = tables.get(name);
        if (table != null) {
            table.returnPermit();
        }
    }

    void handleWriterUnlockEvent(CharSequence name) {
        if (tables.get(name) != null) {
            final String tableName = name.toString();
            tableNames.putIfAbsent(tableName.toLowerCase(), tableName);
        }
    }

    void ingest(ObjList<Socket> sockets) {
        threadPushFinished.setCount(numOfThreads);
        AtomicInteger failureCounter = new AtomicInteger();
        for (int i = 0; i < numOfThreads; i++) {
            startThread(i, sockets.get(i), threadPushFinished, failureCounter);
        }
        threadPushFinished.await();
        Assert.assertEquals(0, failureCounter.get());
    }

    /**
     * Turns on the view-backfill mode. Next to the weather lines, the threads send rows of two materialized views with
     * REFRESH LIMIT 1 HOUR, one over a TIMESTAMP and one over a TIMESTAMP_NS base table, lines of those base tables,
     * and lines the server refuses. Each session of a thread opens a connection and closes it. The server commits the
     * rows a connection wrote to a table at every {@code cairo.max.uncommitted.rows} rows, drawn from 2 to 8, and when
     * the connection closes. It refuses a view commit whose last row's bucket ends after the 11:00 floor of the views'
     * frozen zone, discarding every row the connection wrote to the view since the writer's last commit. The run models
     * the commits of each connection, waits until the server closed every connection, and checks every row of the
     * tables and the views against the model.
     *
     * @param isDisconnectOnError whether the server drops a connection at its first refused line
     */
    void initBackfillViewParameters(boolean isDisconnectOnError) {
        isBackfillViewMode = true;
        disconnectOnError = isDisconnectOnError;
        // the server commits at the max-uncommitted-rows threshold and when a connection closes, never on a timer
        commitIntervalFraction = 0;
        commitIntervalDefault = BackfillViewRun.NO_COMMIT_MILLIS;
        backfillMaxUncommittedRows = 2 + random.nextInt(7);
        node1.setProperty(PropertyKey.CAIRO_MAX_UNCOMMITTED_ROWS, backfillMaxUncommittedRows);
        // Materialized views are WAL tables. The weather tables are WAL tables too: a non-WAL table commits its last
        // rows when its writer is idle, which this mode never is long enough for.
        walEnabled = true;
        node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
    }

    void initFuzzParameters(
            int duplicatesFactor, int columnReorderingFactor, int columnSkipFactor, int newColumnFactor, int nonAsciiValueFactor,
            boolean diffCasesInColNames, boolean exerciseTags, boolean sendSymbolsWithSpace
    ) {
        this.duplicatesFactor = duplicatesFactor;
        this.columnReorderingFactor = columnReorderingFactor;
        this.columnSkipFactor = columnSkipFactor;
        this.nonAsciiValueFactor = nonAsciiValueFactor;
        this.newColumnFactor = newColumnFactor;
        this.diffCasesInColNames = diffCasesInColNames;
        this.exerciseTags = exerciseTags;
        this.sendSymbolsWithSpace = sendSymbolsWithSpace;
    }

    void initLoadParameters(int numOfLines, int numOfIterations, int numOfThreads, int numOfTables, long waitBetweenIterationsMillis) {
        initLoadParameters(numOfLines, numOfIterations, numOfThreads, numOfTables, waitBetweenIterationsMillis, false);
    }

    void initLoadParameters(int numOfLines, int numOfIterations, int numOfThreads, int numOfTables, long waitBetweenIterationsMillis, boolean pinTablesToThreads) {
        assert !pinTablesToThreads || (numOfThreads == numOfTables);

        this.numOfLines = numOfLines;
        this.numOfIterations = numOfIterations;
        this.numOfThreads = numOfThreads;
        this.numOfTables = numOfTables;
        this.waitBetweenIterationsMillis = waitBetweenIterationsMillis;
        this.pinTablesToThreads = pinTablesToThreads;

        threadPushFinished = new SOCountDownLatch();
        tables = new LowerCaseCharSequenceObjHashMap<>();
        tableNames = new ConcurrentHashMap<>();
    }

    protected void markTimestamp() {
        timestampMark = timestampMicros.get();
    }

    protected void mayDrainWalQueue() {
        if (walEnabled) {
            drainWalQueue();
        }
    }

    protected CharSequence pickTableName(int threadId) {
        return getTableName(pinTablesToThreads ? threadId : random.nextInt(numOfTables), true);
    }

    void runTest(PoolListener listener, long minIdleMsBeforeWriterRelease) throws Exception {
        runInContext(_ -> {
            Assert.assertEquals(0, tables.size());
            for (int i = 0; i < numOfTables; i++) {
                final CharSequence tableName = getTableName(i);
                tables.put(tableName, new TableData(tableName));
            }

            engine.setPoolListener(listener);

            final ObjList<Socket> sockets = new ObjList<>(numOfThreads);
            try {
                for (int i = 0; i < numOfThreads; i++) {
                    final Socket socket = newSocket();
                    sockets.add(socket);
                }
                ingest(sockets);
                waitDone(sockets);

                for (int i = 0; i < numOfTables; i++) {
                    final CharSequence tableName = getTableName(i);
                    final TableData table = tables.get(tableName);
                    assertTable(table);
                }
            } catch (Exception e) {
                getLog().error().$(e).$();
                setError(e.getMessage());
            } finally {
                for (int i = 0; i < sockets.size(); i++) {
                    final Socket socket = sockets.get(i);
                    socket.close();
                }
                engine.setPoolListener((_, _, _, _, _, _) -> {
                });
            }
        }, false, minIdleMsBeforeWriterRelease);

        if (errorMsg != null) {
            Assert.fail(errorMsg);
        }
    }

    void setError(String errorMsg) {
        this.errorMsg = errorMsg;
    }

    protected void startThread(int threadId, Socket socket, SOCountDownLatch threadPushFinished, AtomicInteger failureCounter) {
        new Thread(() -> {
            try {
                for (int n = 0; n < numOfIterations; n++) {
                    for (int j = 0; j < numOfLines; j++) {
                        final LineData line = generateLine();
                        final CharSequence tableName = pickTableName(threadId);
                        final TableData table = tables.get(tableName);
                        table.addLine(line);
                        sendToSocket(socket, line.toLine(tableName));
                    }
                    Os.sleep(waitBetweenIterationsMillis);
                }
            } catch (Exception e) {
                failureCounter.incrementAndGet();
                Assert.fail("Data sending failed [e=" + e + "]");
            } finally {
                threadPushFinished.countDown();
            }
        }).start();
    }

    protected void waitDone(ObjList<Socket> sockets) throws SqlException {
        for (int i = 0; i < numOfTables; i++) {
            final CharSequence tableName = getTableName(i);
            final TableData table = tables.get(tableName);
            if (table.size() > 0) {
                waitForTable(table);
            }
        }
    }

    void waitForTable(TableData table) throws SqlException {
        // if CI is very slow the table could be released before ingestion stops
        // then acquired again for further data ingestion
        // because of the above we will wait in a loop with a timeout for the data to appear in the table
        // in most cases we should not hit the sleep() below
        table.await();
        for (int i = 0; i < 180; i++) {
            mayDrainWalQueue();
            if (checkTable(table)) {
                return;
            }
            Os.sleep(1000);
        }
        throw new RuntimeException("Timed out on waiting for the data, table=" + table.getName());
    }

    /**
     * The run of the view-backfill mode, see {@link #initBackfillViewParameters(boolean)}.
     * <p>
     * The model follows, per connection and view, the group: the rows the connection wrote to the view since the
     * writer's last commit. The group commits at its N-th row, N being the max uncommitted rows, and when the
     * connection closes. A commit holding a managed row, one whose bucket ends after the 11:00 floor, is refused with
     * the whole group, and at the threshold the line that met the commit is refused too; any other commit lands the
     * group. The server refuses some lines on their own, before they could touch the groups. A refused line ends the
     * session with disconnect-on-error, and is skipped without it. The checks run once the server closed every
     * connection, so they see every row that is going to land, and assert the rows exactly.
     */
    private final class BackfillViewRun {
        // longer than any run: no commit interval elapses, and no writer is idle that long
        static final long NO_COMMIT_MILLIS = 600_000;
        private static final String[] BASES = {"backfill_base", "backfill_base_ns"};
        // bytes that are not UTF-8: a lone continuation byte, a byte UTF-8 never uses, and a lead byte without its
        // continuation
        private static final byte[][] INVALID_UTF8 = {{(byte) 0x80}, {(byte) 0xFF}, {(byte) 0xC3, '('}};
        private static final String NOLIMIT_VIEW = "nolimit_view";
        private static final long NO_LINE_TIMESTAMP = -1;
        private static final int SHAPE_COUNT = Shape.values().length;
        // symbols of 1- to 4-byte UTF-8 characters
        private static final String[] SYMBOLS = {"s0", "s1", "ü2", "価3", "\uD83D\uDE00" + "4", "s5"};
        // how a view line carries its row's timestamp: as a "ts=<micros>t" field, a "ts=<nanos>n" field or the line's
        private static final int TIMESTAMP_FIELD_MICROS = 1;
        private static final int TIMESTAMP_FIELD_NANOS = 2;
        private static final int TIMESTAMP_LINE = 0;
        // timestamps in micros, on 2024-09-10 unless the name says otherwise
        private static final long TS_0500 = 1_725_944_400_000_000L;
        private static final long TS_0900 = 1_725_958_800_000_000L;
        private static final long TS_0910 = 1_725_959_400_000_000L;
        // the start of the views' last frozen bucket
        private static final long TS_1000 = 1_725_962_400_000_000L;
        // the frozen boundary bucket floor of the views: the 12:00 maximum of the base tables less the REFRESH LIMIT
        private static final long TS_1100 = 1_725_966_000_000_000L;
        private static final long TS_1130 = 1_725_967_800_000_000L;
        private static final long TS_1200 = 1_725_969_600_000_000L;
        private static final long TS_2024_09_08 = 1_725_753_600_000_000L;
        private static final long TS_2099_01_01 = 4_070_908_800_000_000L;
        // 9999-12-31T23:59:59.999999, the largest TIMESTAMP designated timestamp
        private static final long TS_MAX_MICROS = 253_402_300_799_999_999L;
        // 2261-12-31T23:59:59.999999999, in nanos, the largest TIMESTAMP_NS designated timestamp
        private static final long TS_MAX_NANOS = 9_214_646_399_999_999_999L;
        // the smallest micros whose nanos overflow a long, past 2262-04-11
        private static final long TS_NANOS_OVERFLOW_MICROS = 9_223_372_036_854_776L;
        // the views, over the base tables of the same index
        private static final String[] VIEWS = {"backfill_view", "backfill_view_ns"};
        private static final long WAIT_MILLIS = 60_000;
        private final AtomicInteger acceptedCloseGroups = new AtomicInteger();
        private final AtomicInteger acceptedThresholdGroups = new AtomicInteger();
        private final AtomicInteger baseLines = new AtomicInteger();
        private final AtomicInteger closeRefusals = new AtomicInteger();
        private final AtomicInteger doomedLines = new AtomicInteger();
        // per base table, the rows the model expects besides those of the setup
        private final ObjList<ConcurrentLinkedQueue<Row>> expectedBaseRows = new ObjList<>();
        // per view, the rows the model expects below 11:00 besides the one of the setup
        private final ObjList<ConcurrentLinkedQueue<Row>> expectedViewRows = new ObjList<>();
        // per view, the WAL writers of the view that the server's I/O threads hold
        private final AtomicIntegerArray heldViewWriters = new AtomicIntegerArray(VIEWS.length);
        // the prices, which identify the rows
        private final AtomicLong idSeq = new AtomicLong(100);
        // per view and shape, the rows of the shape that landed
        private final AtomicIntegerArray landedShapes = new AtomicIntegerArray(VIEWS.length * SHAPE_COUNT);
        private final AtomicInteger partialLines = new AtomicInteger();
        private final LineTcpReceiver receiver;
        // the base lines in the 11:00 bucket, which the refreshes of the views replace
        private final AtomicInteger refreshedBucketBaseLines = new AtomicInteger();
        // per refused line kind, the refused lines that a group pending at the time outlived and landed after
        private final AtomicIntegerArray refusalsBeforeLandedGroup = new AtomicIntegerArray(Refusal.values().length);
        // per view and shape, the rows of the shape whose group the server refused
        private final AtomicIntegerArray refusedShapes = new AtomicIntegerArray(VIEWS.length * SHAPE_COUNT);
        private final CountDownLatch release = new CountDownLatch(1);
        private final long testThreadId = Thread.currentThread().threadId();
        private final AtomicReference<Throwable> threadFailure = new AtomicReference<>();
        private final AtomicInteger thresholdRefusals = new AtomicInteger();
        private final AtomicInteger thresholdRefusalsAfterOtherTableLines = new AtomicInteger();
        // keeps the timestamps of the rows unique, but for the edge and epoch rows
        private final AtomicLong tsSeq = new AtomicLong();

        BackfillViewRun(LineTcpReceiver receiver) {
            this.receiver = receiver;
            for (int i = 0; i < VIEWS.length; i++) {
                expectedBaseRows.add(new ConcurrentLinkedQueue<>());
                expectedViewRows.add(new ConcurrentLinkedQueue<>());
            }
        }

        private static void assertLogCount(LogCapture capture, String regex, int expectedCount) {
            Assert.assertEquals(regex, expectedCount, capture.countLoggedRE(regex));
        }

        private static void assertPinned(String shape, int count) {
            Assert.assertTrue("the run generated no " + shape, count > 0);
        }

        private static int bit(Shape shape) {
            return 1 << shape.ordinal();
        }

        // Counts the shapes of a row of view v.
        private static void countShapes(AtomicIntegerArray counts, int v, int shapes) {
            for (Shape shape : Shape.values()) {
                if ((shapes & bit(shape)) != 0) {
                    counts.incrementAndGet(v * SHAPE_COUNT + shape.ordinal());
                }
            }
        }

        private static String randomCase(Rnd rnd, String name) {
            final StringBuilder sb = new StringBuilder(name.length());
            for (int i = 0, n = name.length(); i < n; i++) {
                final char c = name.charAt(i);
                sb.append(rnd.nextBoolean() ? Character.toUpperCase(c) : c);
            }
            return sb.toString();
        }

        private static String render(ObjList<Row> rows, boolean isNanos) {
            // as ORDER BY ts, price: rows that share a timestamp have prices, which are unique
            rows.sort((a, b) -> a.timestamp() != b.timestamp() ? Long.compare(a.timestamp(), b.timestamp()) : Long.compare(a.price(), b.price()));
            final StringSink sink = new StringSink();
            sink.put("sym\tprice\tts\n");
            for (int i = 0, n = rows.size(); i < n; i++) {
                final Row row = rows.getQuick(i);
                if (row.symbol() != null) {
                    sink.put(row.symbol());
                }
                sink.put('\t');
                if (row.price() == Numbers.LONG_NULL) {
                    sink.put("null");
                } else {
                    sink.put(row.price()).put(".0");
                }
                sink.put('\t');
                if (isNanos) {
                    NanosFormatUtils.appendDateTimeNSec(sink, row.timestamp());
                } else {
                    MicrosFormatUtils.appendDateTimeUSec(sink, row.timestamp());
                }
                sink.put('\n');
            }
            return sink.toString();
        }

        private static int viewIndex(String tableName) {
            for (int v = 0; v < VIEWS.length; v++) {
                if (VIEWS[v].equals(tableName)) {
                    return v;
                }
            }
            return -1;
        }

        void run() throws Exception {
            createViews();
            for (int i = 0; i < numOfTables; i++) {
                final CharSequence tableName = getTableName(i);
                tables.put(tableName, new TableData(tableName));
            }
            getLog().info().$("backfill view run [maxUncommittedRows=").$(backfillMaxUncommittedRows)
                    .$(", disconnectOnError=").$(disconnectOnError)
                    .$(", threads=").$(numOfThreads)
                    .$(", tables=").$(numOfTables)
                    .$(", lines=").$(numOfLines)
                    .$(", sessions=").$(numOfIterations)
                    .I$();
            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                engine.setPoolListener(this::onPoolEvent);
                final CountDownLatch finished = startThreads();
                try {
                    awaitThreads(finished);
                } finally {
                    finished.await();
                }
                awaitConnectionsClosed();
                drainWalAndMatViewQueues();
                capture.drain();
                logShapes();
                assertTables();
                assertViewsHealthy();
                // the refused lines and commits are the senders' bad data, not server faults
                assertLogCount(capture, "Z C i\\.q\\.c\\.l\\.t\\.", 0);
                assertLogCount(capture, "closing writer because of error", 0);
                assertLogCount(capture, "(cannot commit writer transaction|could not commit \\[table=)[^\\n]*\\n\\s+at ", 0);
                assertShapesPinned();
            } finally {
                engine.setPoolListener((_, _, _, _, _, _) -> {
                });
                capture.stop();
            }
        }

        private void assertShapesPinned() {
            assertPinned("threshold refusal after lines of other tables", thresholdRefusalsAfterOtherTableLines.get());
            assertPinned("close refusal", closeRefusals.get());
            assertPinned("group landed at the threshold", acceptedThresholdGroups.get());
            assertPinned("group landed at the close", acceptedCloseGroups.get());
            for (Refusal refusal : Refusal.values()) {
                assertPinned(refusal + " refusal before a landed group", refusalsBeforeLandedGroup.get(refusal.ordinal()));
            }
            for (int v = 0; v < VIEWS.length; v++) {
                for (Shape shape : new Shape[]{Shape.EDGE, Shape.EPOCH, Shape.FIELD_MICROS, Shape.FIELD_NANOS, Shape.NULL_PRICE, Shape.NULL_SYMBOL}) {
                    assertPinned(shape + " row landed in " + VIEWS[v], landedShapes.get(v * SHAPE_COUNT + shape.ordinal()));
                }
                if (!disconnectOnError) {
                    assertPinned("row landed in " + VIEWS[v] + " after a refused line of its connection", landedShapes.get(v * SHAPE_COUNT + Shape.AFTER_REFUSAL.ordinal()));
                }
                for (Shape shape : new Shape[]{Shape.BOUNDARY, Shape.MAX_TIMESTAMP}) {
                    assertPinned(shape + " row refused by " + VIEWS[v], refusedShapes.get(v * SHAPE_COUNT + shape.ordinal()));
                }
            }
            assertPinned("partial line", partialLines.get());
            assertPinned("base line", baseLines.get());
            assertPinned("base line in the refreshed bucket", refreshedBucketBaseLines.get());
            if (disconnectOnError) {
                assertPinned("line after a dropped connection's refused line", doomedLines.get());
            }
        }

        private void assertTables() throws Exception {
            for (int i = 0; i < numOfTables; i++) {
                assertTable(tables.get(getTableName(i)));
            }
            for (int b = 0; b < BASES.length; b++) {
                final boolean isNanos = b == 1;
                final long unit = isNanos ? 1000 : 1;
                final ObjList<Row> rows = new ObjList<>();
                for (Row row : expectedBaseRows.getQuick(b)) {
                    rows.add(row);
                }
                rows.add(new Row(1, "a", TS_0910 * unit, 0));
                rows.add(new Row(3, "a", TS_1130 * unit, 0));
                rows.add(new Row(2, "a", TS_1200 * unit, 0));
                assertQuery("SELECT sym, price, ts FROM " + BASES[b] + " ORDER BY ts, price")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns(render(rows, isNanos));
            }
            for (int v = 0; v < VIEWS.length; v++) {
                final boolean isNanos = v == 1;
                final ObjList<Row> rows = new ObjList<>();
                for (Row row : expectedViewRows.getQuick(v)) {
                    rows.add(row);
                }
                rows.add(new Row(1, "a", TS_0900 * (isNanos ? 1000 : 1), 0));
                // SELECT * catches a column the view gained
                assertQuery("SELECT * FROM " + VIEWS[v] + " WHERE ts < '2024-09-10T11:00' ORDER BY ts, price")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(render(rows, isNanos));
                // the refreshes replaced the 11:00 bucket, which holds base lines of the run, and kept the 12:00 one
                assertSqlCursors(
                        "SELECT sym, last(price) price, ts FROM " + BASES[v] + " WHERE ts >= '2024-09-10T11:00' SAMPLE BY 1h ORDER BY ts, sym",
                        "SELECT * FROM " + VIEWS[v] + " WHERE ts >= '2024-09-10T11:00' ORDER BY ts, sym"
                );
            }
            assertSqlCursors(
                    "SELECT sym, last(price) price, ts FROM " + BASES[0] + " SAMPLE BY 1h ORDER BY ts, sym",
                    "SELECT * FROM " + NOLIMIT_VIEW + " ORDER BY ts, sym"
            );
        }

        private void assertViewsHealthy() throws Exception {
            assertQuery("SELECT view_name, view_status, backfill_max_ts FROM materialized_views() ORDER BY view_name")
                    .noLeakCheck()
                    .returns("""
                            view_name\tview_status\tbackfill_max_ts
                            backfill_view\tvalid\t2024-09-10T11:00:00.000000Z
                            backfill_view_ns\tvalid\t2024-09-10T11:00:00.000000Z
                            nolimit_view\tvalid\t
                            """);
            assertQuery("SELECT name FROM wal_tables() WHERE suspended")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("name\n");
            for (int v = 0; v < VIEWS.length; v++) {
                Assert.assertEquals("writers of " + VIEWS[v] + " not returned to the pool", 0, heldViewWriters.get(v));
            }
        }

        // Each session saw the server close its connection, which the server counted once it accepted the connection.
        // It uncounts the connection after the connection's clear() returned, which commits the connection's rows, so
        // at zero the server committed every row it is going to.
        private void awaitConnectionsClosed() {
            final long deadline = System.currentTimeMillis() + WAIT_MILLIS;
            int connectionCount;
            while ((connectionCount = getConnectionCount()) > 0) {
                Assert.assertTrue("connections still open: " + connectionCount, System.currentTimeMillis() < deadline);
                Os.sleep(1);
            }
        }

        // Each thread's first session sent a row to each view, and waits for the release. A row takes a WAL writer of
        // the view, which its connection holds without a commit until the release. So at the release every connection
        // holds a writer of each view: as many connections as threads write to each view at once.
        private void awaitHeldViewWriters() {
            final long deadline = System.currentTimeMillis() + WAIT_MILLIS;
            while ((heldViewWriters.get(0) < numOfThreads || heldViewWriters.get(1) < numOfThreads) && threadFailure.get() == null) {
                Assert.assertTrue("the connections did not take the views' writers in time [held=" + heldViewWriters + ']', System.currentTimeMillis() < deadline);
                Os.sleep(1);
            }
            for (int v = 0; v < VIEWS.length; v++) {
                Assert.assertEquals("held writers of " + VIEWS[v], numOfThreads, heldViewWriters.get(v));
            }
        }

        private void awaitRelease() throws InterruptedException {
            Assert.assertTrue("the threads were not released", release.await(2 * WAIT_MILLIS, TimeUnit.MILLISECONDS));
        }

        private void awaitThreads(CountDownLatch finished) throws InterruptedException {
            AssertionError barrierFailure = null;
            try {
                awaitHeldViewWriters();
            } catch (AssertionError e) {
                barrierFailure = e;
            } finally {
                release.countDown();
            }
            // the WAL apply and the refreshes of the views run while the connections commit
            while (!finished.await(1, TimeUnit.MILLISECONDS)) {
                drainWalAndMatViewQueues();
            }
            final Throwable failure = threadFailure.get();
            if (failure != null) {
                throw new AssertionError("a sender thread failed", failure);
            }
            if (barrierFailure != null) {
                throw barrierFailure;
            }
        }

        // The views and their base tables, with the premises of the model asserted.
        private void createViews() throws Exception {
            execute("CREATE TABLE " + BASES[0] + " (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE " + BASES[1] + " (sym SYMBOL, price DOUBLE, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            for (String base : BASES) {
                execute("INSERT INTO " + base + " VALUES ('a', 1.0, '2024-09-10T09:10'), ('a', 2.0, '2024-09-10T12:00')");
            }
            drainWalQueue();
            for (int v = 0; v < VIEWS.length; v++) {
                execute("CREATE MATERIALIZED VIEW " + VIEWS[v] + " AS (SELECT sym, last(price) price, ts FROM " + BASES[v] + " SAMPLE BY 1h)");
            }
            execute("CREATE MATERIALIZED VIEW " + NOLIMIT_VIEW + " AS (SELECT sym, last(price) price, ts FROM " + BASES[0] + " SAMPLE BY 1h)");
            drainWalAndMatViewQueues();
            for (String view : VIEWS) {
                execute("ALTER MATERIALIZED VIEW " + view + " SET REFRESH LIMIT 1 HOUR");
            }
            drainWalAndMatViewQueues();
            // the incremental refresh of this row publishes the 11:00 floor that every commit of the run reads
            for (String base : BASES) {
                execute("INSERT INTO " + base + " VALUES ('a', 3.0, '2024-09-10T11:30')");
            }
            drainWalAndMatViewQueues();
            for (int v = 0; v < VIEWS.length; v++) {
                final boolean isNanos = v == 1;
                final TableToken viewToken = engine.verifyTableName(VIEWS[v]);
                Assert.assertTrue(engine.isBackfillableMatView(viewToken));
                Assert.assertEquals(TS_1100 * (isNanos ? 1000 : 1), engine.getMatViewStateStore().getViewState(viewToken).getLastRefreshFrozenBoundaryFloor());
                // without an upsert key, rows that share a timestamp all land
                assertQuery("SELECT \"column\", upsertKey FROM table_columns('" + VIEWS[v] + "')")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                column\tupsertKey
                                sym\tfalse
                                price\tfalse
                                ts\tfalse
                                """);
                final ObjList<Row> rows = new ObjList<>();
                rows.add(new Row(1, "a", TS_0900 * (isNanos ? 1000 : 1), 0));
                rows.add(new Row(3, "a", TS_1100 * (isNanos ? 1000 : 1), 0));
                rows.add(new Row(2, "a", TS_1200 * (isNanos ? 1000 : 1), 0));
                assertQuery("SELECT * FROM " + VIEWS[v] + " ORDER BY ts, price")
                        .noLeakCheck()
                        .expectSize()
                        .timestamp("ts")
                        .returns(render(rows, isNanos));
            }
            Assert.assertFalse(engine.isBackfillableMatView(engine.verifyTableName(NOLIMIT_VIEW)));
        }

        private int getConnectionCount() {
            int connectionCount = 0;
            for (int g = 0, n = receiver.getGroupCount(); g < n; g++) {
                connectionCount += receiver.getGroupConnectionCount(g);
            }
            return connectionCount;
        }

        private void logShapes() {
            final StringSink sink = new StringSink();
            for (int v = 0; v < VIEWS.length; v++) {
                for (Shape shape : Shape.values()) {
                    sink.put(VIEWS[v]).put('.').put(shape.name()).put('=')
                            .put(landedShapes.get(v * SHAPE_COUNT + shape.ordinal())).put('/')
                            .put(refusedShapes.get(v * SHAPE_COUNT + shape.ordinal())).put(", ");
                }
            }
            for (Refusal refusal : Refusal.values()) {
                sink.put(refusal.name()).put('=').put(refusalsBeforeLandedGroup.get(refusal.ordinal())).put(", ");
            }
            getLog().info().$("backfill view shapes [acceptedThresholdGroups=").$(acceptedThresholdGroups.get())
                    .$(", acceptedCloseGroups=").$(acceptedCloseGroups.get())
                    .$(", thresholdRefusals=").$(thresholdRefusals.get())
                    .$(", thresholdRefusalsAfterOtherTableLines=").$(thresholdRefusalsAfterOtherTableLines.get())
                    .$(", closeRefusals=").$(closeRefusals.get())
                    .$(", baseLines=").$(baseLines.get())
                    .$(", refreshedBucketBaseLines=").$(refreshedBucketBaseLines.get())
                    .$(", partialLines=").$(partialLines.get())
                    .$(", doomedLines=").$(doomedLines.get())
                    .$(", landed/refused shapes and refusals before a landed group: ").$(sink)
                    .I$();
        }

        private void onPoolEvent(byte factoryType, long thread, TableToken token, short event, short segment, short position) {
            handleWriterPoolEvent(factoryType, thread, token, event, segment, position);
            // the refresh job writes to the views from the test thread, and takes no part in the count
            if (factoryType == PoolListener.SRC_WAL_WRITER && thread != testThreadId) {
                final int v = viewIndex(token.getTableName());
                if (v > -1) {
                    if (event == PoolListener.EV_CREATE || event == PoolListener.EV_GET) {
                        heldViewWriters.incrementAndGet(v);
                    } else if (event == PoolListener.EV_RETURN || event == PoolListener.EV_OUT_OF_POOL_CLOSE) {
                        heldViewWriters.decrementAndGet(v);
                    }
                }
            }
        }

        // Sessions that pin every shape of the model in every run, whatever the max uncommitted rows N and the mode:
        // thread 0 runs them for the TIMESTAMP view, thread 1 for the TIMESTAMP_NS view.
        private void runFixedSessions(int threadId, Rnd rnd) throws InterruptedException {
            final int v = threadId;
            final int n = backfillMaxUncommittedRows;
            // the barrier rows, then a threshold refusal after lines of other tables, which discards frozen rows;
            // without disconnect-on-error, N more rows take a new writer and land at the threshold
            Session s = new Session(threadId, rnd);
            s.frozen(v);
            s.frozen(1 - v);
            awaitRelease();
            s.weather();
            s.base(v, false);
            s.base(v, true);
            s.weather();
            while (s.getGroupSize(v) < n - 1) {
                s.frozen(v);
            }
            s.managedAt(v, TS_1100 * 1000, TIMESTAMP_LINE, Shape.BOUNDARY);
            if (!disconnectOnError) {
                for (int i = 0; i < n; i++) {
                    s.frozen(v);
                }
            }
            s.end();
            // a lone managed row, refused at the close
            s = new Session(threadId, rnd);
            s.weather();
            s.managedAt(v, TS_2099_01_01 * 1000, TIMESTAMP_LINE, null);
            s.end();
            // the last row of the frozen zone, then a row without a timestamp
            s = new Session(threadId, rnd);
            s.edge(v, TS_1100 * 1000 - 1);
            s.noTimestamp(v);
            if (!disconnectOnError) {
                s.edge(v, TS_1100 * 1000 - 1000);
            }
            s.end();
            // each other kind of refused line, after a row that lands
            s = new Session(threadId, rnd);
            s.frozen(v);
            s.unknownColumn(v);
            s.end();
            s = new Session(threadId, rnd);
            s.frozen(v);
            s.gate();
            s.end();
            // the row the server cancels takes its managed timestamp along
            s = new Session(threadId, rnd);
            s.frozen(v);
            s.typeMismatch(v, TS_1100 * 1000);
            s.end();
            s = new Session(threadId, rnd);
            s.frozenAt(v, 0, TIMESTAMP_LINE, s.randomSymbol(), false, Shape.EPOCH);
            s.invalidUtf8Symbol(v);
            s.end();
            s = new Session(threadId, rnd);
            s.frozen(v);
            s.timestampOverflow();
            s.end();
            // N rows with timestamp fields and NULLs land at the threshold, the row after them at the close
            s = new Session(threadId, rnd);
            for (int i = 0; i < n; i++) {
                final long nanos = (TS_1000 + tsSeq.incrementAndGet()) * 1000 + rnd.nextInt(1000);
                s.frozenAt(v, nanos, i % 2 == 0 ? TIMESTAMP_FIELD_MICROS : TIMESTAMP_FIELD_NANOS, i == 0 ? null : s.randomSymbol(), i == 1, null);
            }
            s.frozen(v);
            s.end();
            // a managed row at the largest timestamp of the view's column refuses its group
            s = new Session(threadId, rnd);
            s.frozen(v);
            s.managedAtMax(v);
            s.end();
            // a managed line without its newline, which the server never parses
            s = new Session(threadId, rnd);
            s.frozen(v);
            s.endWithPartialLine(v, false);
        }

        private void runRandomSession(int threadId, Rnd rnd, boolean isBarrierSession) throws InterruptedException {
            final Session s = new Session(threadId, rnd);
            if (isBarrierSession) {
                // the barrier rows, see awaitHeldViewWriters()
                for (int v = 0; v < VIEWS.length; v++) {
                    s.frozen(v);
                }
                awaitRelease();
            }
            for (int i = 0; i < numOfLines && !s.isDropped; i++) {
                final int v = rnd.nextInt(VIEWS.length);
                final int r = rnd.nextInt(100);
                if (r < 33) {
                    s.weather();
                } else if (r < 48) {
                    s.base(v, rnd.nextInt(3) == 0);
                } else if (r < 70) {
                    s.frozen(v);
                } else if (r < 80) {
                    s.managed(v);
                } else if (r < 83) {
                    s.noTimestamp(v);
                } else if (r < 86) {
                    s.unknownColumn(v);
                } else if (r < 89) {
                    s.typeMismatch(v, rnd.nextBoolean() ? TS_1100 * 1000 : (TS_1000 + tsSeq.incrementAndGet()) * 1000);
                } else if (r < 92) {
                    s.gate();
                } else if (r < 94) {
                    s.invalidUtf8Symbol(v);
                } else if (r < 96) {
                    s.timestampOverflow();
                } else {
                    s.edge(v, rnd.nextBoolean() ? TS_1100 * 1000 - 1 : TS_1100 * 1000 - 1000);
                }
            }
            if (rnd.nextInt(6) == 0) {
                s.endWithPartialLine(rnd.nextInt(VIEWS.length), true);
            } else {
                s.end();
            }
        }

        private CountDownLatch startThreads() {
            final CountDownLatch finished = new CountDownLatch(numOfThreads);
            for (int t = 0; t < numOfThreads; t++) {
                final int threadId = t;
                final Rnd rnd = new Rnd(random.nextLong(), random.nextLong());
                new Thread(() -> {
                    try {
                        if (threadId < VIEWS.length) {
                            runFixedSessions(threadId, rnd);
                        }
                        for (int i = 0; i < numOfIterations; i++) {
                            runRandomSession(threadId, rnd, i == 0 && threadId >= VIEWS.length);
                        }
                    } catch (Throwable th) {
                        getLog().error().$("backfill view sender failed [threadId=").$(threadId).$(", error=").$(th).I$();
                        threadFailure.compareAndSet(null, th);
                    } finally {
                        finished.countDown();
                    }
                }).start();
            }
            return finished;
        }

        // A refused line that leaves the connection's groups alone.
        private enum Refusal {
            // a row of a view without REFRESH LIMIT
            GATE,
            // a symbol that is not UTF-8
            INVALID_UTF8,
            // a row without a timestamp, which would take the server's time
            NO_TIMESTAMP,
            // a micros timestamp field whose nanos overflow a long, for the TIMESTAMP_NS view
            TIMESTAMP_OVERFLOW,
            // a string for the DOUBLE column, which the server finds after it started the row, and cancels the row
            TYPE_MISMATCH,
            // a column the view does not have, or a designated timestamp field without a unit
            UNKNOWN_COLUMN
        }

        // A shape of a view row that the run pins, see assertShapesPinned().
        private enum Shape {
            // sent after a refused line of its connection
            AFTER_REFUSAL,
            // at 11:00:00.000000000, the first timestamp of the managed zone
            BOUNDARY,
            // at 10:59:59.999999000 or 10:59:59.999999999, the last timestamps of the frozen zone
            EDGE,
            // at 1970-01-01T00:00:00, the smallest designated timestamp
            EPOCH,
            FIELD_MICROS,
            FIELD_NANOS,
            // at the largest designated timestamp of the view's column
            MAX_TIMESTAMP,
            NULL_PRICE,
            NULL_SYMBOL
        }

        // A row the model expects: the price, which identifies the row, or LONG_NULL for a NULL price; the symbol, or
        // null; the timestamp in the table's unit; and the bits of the row's shapes.
        private record Row(long price, String symbol, long timestamp, int shapes) {
        }

        // A connection, and the model of what the server makes of its lines.
        private final class Session {
            // per view, the bits of the refused line kinds that came while the view's group was pending
            private final int[] groupRefusals = new int[VIEWS.length];
            // per view, the rows the connection wrote to the view since its writer's last commit
            private final ObjList<ObjList<Row>> groups = new ObjList<>();
            private final boolean[] isGroupManaged = new boolean[VIEWS.length];
            private final Rnd rnd;
            private final Socket socket;
            // per view, the session's spelling of the name: the server keys a connection's writers by the name's bytes
            private final ObjList<String> spellings = new ObjList<>();
            private final int threadId;
            private boolean hasOtherTableLines;
            private boolean hasRefusedLine;
            private boolean isDropped;

            Session(int threadId, Rnd rnd) {
                this.threadId = threadId;
                this.rnd = rnd;
                for (int v = 0; v < VIEWS.length; v++) {
                    groups.add(new ObjList<>());
                    spellings.add(randomCase(rnd, VIEWS[v]));
                }
                socket = newSocket();
            }

            // A line of base table b, before 11:00, or in the 11:00 bucket, which the refreshes of the view replace.
            void base(int b, boolean isInRefreshedBucket) {
                final long price = idSeq.incrementAndGet();
                final String symbol = randomSymbol();
                final long micros = (isInRefreshedBucket ? TS_1100 : rnd.nextBoolean() ? TS_0500 : TS_2024_09_08) + tsSeq.incrementAndGet();
                final long nanos = micros * 1000 + rnd.nextInt(1000);
                send(randomCase(rnd, BASES[b]) + ',' + randomCase(rnd, "sym") + '=' + symbol + ' ' + randomCase(rnd, "price") + '=' + price + ".0 " + nanos + '\n');
                expectedBaseRows.getQuick(b).add(new Row(price, symbol, b == 1 ? nanos : nanos / 1000, 0));
                baseLines.incrementAndGet();
                if (isInRefreshedBucket) {
                    refreshedBucketBaseLines.incrementAndGet();
                }
                hasOtherTableLines = true;
            }

            // A frozen row at the timestamp, sent as the line's.
            void edge(int v, long nanos) {
                frozenAt(v, nanos, TIMESTAMP_LINE, randomSymbol(), false, Shape.EDGE);
            }

            // Ends the session: after a refused line dropped the connection, with lines the server never parses.
            void end() {
                if (isDropped) {
                    sendDoomedLines();
                }
                close();
            }

            // Ends the session with a managed line of view v that has no newline, so the server never parses it: the
            // whole line, or a prefix cut at a random byte, maybe inside a character.
            void endWithPartialLine(int v, boolean isCutAtRandomByte) {
                if (isDropped) {
                    sendDoomedLines();
                } else {
                    final byte[] bytes = viewLine(v, idSeq.incrementAndGet(), randomSymbol(), TS_1100 * 1000 + rnd.nextInt(1000), TIMESTAMP_LINE, NO_LINE_TIMESTAMP)
                            .getBytes(StandardCharsets.UTF_8);
                    send(bytes, isCutAtRandomByte ? 1 + rnd.nextInt(bytes.length - 1) : bytes.length - 1);
                    partialLines.incrementAndGet();
                }
                close();
            }

            // A row of view v in the frozen zone: in its last bucket, earlier that day, two days earlier, or at the
            // epoch.
            void frozen(int v) {
                final int r = rnd.nextInt(20);
                if (r == 0) {
                    // rows at the epoch share the timestamp, so they all have prices
                    frozenAt(v, 0, randomTimestampKind(), randomSymbolOrNull(), false, Shape.EPOCH);
                } else {
                    final long micros = (r < 8 ? TS_1000 : r < 14 ? TS_2024_09_08 : TS_0500) + tsSeq.incrementAndGet();
                    frozenAt(v, micros * 1000 + rnd.nextInt(1000), randomTimestampKind(), randomSymbolOrNull(), rnd.nextInt(8) == 0, null);
                }
            }

            void frozenAt(int v, long nanos, int timestampKind, String symbol, boolean isNullPrice, @Nullable Shape shape) {
                // a row without a price carries its timestamp as a field, its only field
                final long price = isNullPrice && timestampKind != TIMESTAMP_LINE ? Numbers.LONG_NULL : idSeq.incrementAndGet();
                final long timestamp = timestampKind == TIMESTAMP_FIELD_MICROS ? nanos / 1000 : nanos;
                // the field overrides a line timestamp, here one in the managed zone
                final long lineTimestamp = timestampKind != TIMESTAMP_LINE && rnd.nextBoolean() ? TS_1100 * 1000 + rnd.nextInt(1000) : NO_LINE_TIMESTAMP;
                send(viewLine(v, price, symbol, timestamp, timestampKind, lineTimestamp));
                addToGroup(v, new Row(price, symbol, getStoredTimestamp(v, timestamp, timestampKind), getShapes(shape, timestampKind, symbol, price)), false);
            }

            // A row of a view without REFRESH LIMIT, which the server refuses before it takes a writer.
            void gate() {
                send(randomCase(rnd, NOLIMIT_VIEW) + ",sym=s1 price=" + idSeq.incrementAndGet() + ".0 " + (TS_1000 + tsSeq.incrementAndGet()) * 1000 + '\n');
                refusedLine(Refusal.GATE);
            }

            int getGroupSize(int v) {
                return groups.getQuick(v).size();
            }

            void invalidUtf8Symbol(int v) {
                final byte[] head = (spellings.getQuick(v) + ',' + randomCase(rnd, "sym") + "=s").getBytes(StandardCharsets.UTF_8);
                final byte[] invalid = INVALID_UTF8[rnd.nextInt(INVALID_UTF8.length)];
                final byte[] tail = (" " + randomCase(rnd, "price") + '=' + idSeq.incrementAndGet() + ".0 " + (TS_1000 + tsSeq.incrementAndGet()) * 1000 + '\n')
                        .getBytes(StandardCharsets.UTF_8);
                final byte[] line = new byte[head.length + invalid.length + tail.length];
                System.arraycopy(head, 0, line, 0, head.length);
                System.arraycopy(invalid, 0, line, head.length, invalid.length);
                System.arraycopy(tail, 0, line, head.length + invalid.length, tail.length);
                send(line, line.length);
                refusedLine(Refusal.INVALID_UTF8);
            }

            // A row of view v in the managed zone: at its first timestamp, in its first bucket, past it, in 2099, or at
            // the column's largest timestamp.
            void managed(int v) {
                switch (rnd.nextInt(5)) {
                    case 0 -> managedAt(v, TS_1100 * 1000, randomTimestampKind(), Shape.BOUNDARY);
                    case 1 ->
                            managedAt(v, (TS_1100 + tsSeq.incrementAndGet()) * 1000 + rnd.nextInt(1000), randomTimestampKind(), null);
                    case 2 -> managedAt(v, (TS_1200 + tsSeq.incrementAndGet()) * 1000, randomTimestampKind(), null);
                    case 3 -> managedAt(v, TS_2099_01_01 * 1000, randomTimestampKind(), null);
                    default -> managedAtMax(v);
                }
            }

            void managedAt(int v, long nanos, int timestampKind, @Nullable Shape shape) {
                managedRow(v, timestampKind == TIMESTAMP_FIELD_MICROS ? nanos / 1000 : nanos, timestampKind, shape);
            }

            // A managed row at the largest timestamp of the view's column, as a field: in micros for the TIMESTAMP
            // view, whose largest timestamp overflows a long in nanos, and in nanos for the TIMESTAMP_NS view.
            void managedAtMax(int v) {
                if (v == 0) {
                    managedRow(v, TS_MAX_MICROS, TIMESTAMP_FIELD_MICROS, Shape.MAX_TIMESTAMP);
                } else {
                    managedRow(v, TS_MAX_NANOS, TIMESTAMP_FIELD_NANOS, Shape.MAX_TIMESTAMP);
                }
            }

            void noTimestamp(int v) {
                send(spellings.getQuick(v) + ',' + randomCase(rnd, "sym") + "=s1 " + randomCase(rnd, "price") + '=' + idSeq.incrementAndGet() + ".0\n");
                refusedLine(Refusal.NO_TIMESTAMP);
            }

            String randomSymbol() {
                return SYMBOLS[rnd.nextInt(SYMBOLS.length)];
            }

            // A timestamp field past the nanos range, for the TIMESTAMP_NS view.
            void timestampOverflow() {
                send(spellings.getQuick(1) + ',' + randomCase(rnd, "sym") + "=s1 " + randomCase(rnd, "price") + '=' + idSeq.incrementAndGet()
                        + ".0," + randomCase(rnd, "ts") + '=' + (TS_NANOS_OVERFLOW_MICROS + rnd.nextInt(1_000_000)) + "t\n");
                refusedLine(Refusal.TIMESTAMP_OVERFLOW);
            }

            void typeMismatch(int v, long nanos) {
                send(spellings.getQuick(v) + ',' + randomCase(rnd, "sym") + '=' + randomSymbol() + ' ' + randomCase(rnd, "price") + "=\"abc\" " + nanos + '\n');
                refusedLine(Refusal.TYPE_MISMATCH);
            }

            void unknownColumn(int v) {
                final String prefix = spellings.getQuick(v) + ',' + randomCase(rnd, "sym") + "=s1";
                final long price = idSeq.incrementAndGet();
                final long micros = TS_1000 + tsSeq.incrementAndGet();
                switch (rnd.nextInt(3)) {
                    case 0 -> send(prefix + " price=" + price + ".0,foo=1.0 " + micros * 1000 + '\n');
                    case 1 -> send(prefix + ",extra=x price=" + price + ".0 " + micros * 1000 + '\n');
                    // a designated timestamp field without a unit
                    default -> send(prefix + " price=" + price + ".0," + randomCase(rnd, "ts") + '=' + micros + "i\n");
                }
                refusedLine(Refusal.UNKNOWN_COLUMN);
            }

            void weather() {
                final LineData line = generateLine();
                final CharSequence tableName = pickTableName(threadId);
                tables.get(tableName).addLine(line);
                send(line.toLine(tableName));
                hasOtherTableLines = true;
            }

            private void acceptGroup(int v) {
                final ObjList<Row> group = groups.getQuick(v);
                for (int i = 0, n = group.size(); i < n; i++) {
                    final Row row = group.getQuick(i);
                    expectedViewRows.getQuick(v).add(row);
                    countShapes(landedShapes, v, row.shapes());
                }
                for (Refusal refusal : Refusal.values()) {
                    if ((groupRefusals[v] & 1 << refusal.ordinal()) != 0) {
                        refusalsBeforeLandedGroup.incrementAndGet(refusal.ordinal());
                    }
                }
                clearGroup(v);
            }

            private void addToGroup(int v, Row row, boolean isManaged) {
                final ObjList<Row> group = groups.getQuick(v);
                group.add(row);
                isGroupManaged[v] |= isManaged;
                if (group.size() == backfillMaxUncommittedRows) {
                    // the writer commits at this row
                    if (isGroupManaged[v]) {
                        thresholdRefusals.incrementAndGet();
                        if (hasOtherTableLines) {
                            thresholdRefusalsAfterOtherTableLines.incrementAndGet();
                        }
                        discardGroup(v);
                        refused();
                    } else {
                        acceptedThresholdGroups.incrementAndGet();
                        acceptGroup(v);
                    }
                }
            }

            private void clearGroup(int v) {
                groups.getQuick(v).clear();
                isGroupManaged[v] = false;
                groupRefusals[v] = 0;
            }

            // Ends the connection and waits until the server closed it. The server commits or refuses each pending
            // group as it releases the connection.
            private void close() {
                try {
                    socket.halfCloseAndAwaitServerClose(WAIT_MILLIS);
                } finally {
                    socket.close();
                }
                for (int v = 0; v < VIEWS.length; v++) {
                    if (groups.getQuick(v).size() > 0) {
                        if (isGroupManaged[v]) {
                            closeRefusals.incrementAndGet();
                            discardGroup(v);
                        } else {
                            acceptedCloseGroups.incrementAndGet();
                            acceptGroup(v);
                        }
                    }
                }
            }

            private void discardGroup(int v) {
                final ObjList<Row> group = groups.getQuick(v);
                for (int i = 0, n = group.size(); i < n; i++) {
                    countShapes(refusedShapes, v, group.getQuick(i).shapes());
                }
                clearGroup(v);
            }

            private int getShapes(@Nullable Shape shape, int timestampKind, String symbol, long price) {
                int shapes = shape != null ? bit(shape) : 0;
                if (timestampKind == TIMESTAMP_FIELD_MICROS) {
                    shapes |= bit(Shape.FIELD_MICROS);
                } else if (timestampKind == TIMESTAMP_FIELD_NANOS) {
                    shapes |= bit(Shape.FIELD_NANOS);
                }
                if (symbol == null) {
                    shapes |= bit(Shape.NULL_SYMBOL);
                }
                if (price == Numbers.LONG_NULL) {
                    shapes |= bit(Shape.NULL_PRICE);
                }
                if (hasRefusedLine) {
                    shapes |= bit(Shape.AFTER_REFUSAL);
                }
                return shapes;
            }

            // The view stores a timestamp in its own unit: micros = floor(nanos / 1000), nanos = micros * 1000.
            private long getStoredTimestamp(int v, long timestamp, int timestampKind) {
                if (v == 1) {
                    return timestampKind == TIMESTAMP_FIELD_MICROS ? timestamp * 1000 : timestamp;
                }
                return timestampKind == TIMESTAMP_FIELD_MICROS ? timestamp : timestamp / 1000;
            }

            private void managedRow(int v, long timestamp, int timestampKind, @Nullable Shape shape) {
                final long price = idSeq.incrementAndGet();
                final String symbol = randomSymbol();
                // the field overrides a line timestamp, here one in the frozen zone
                final long lineTimestamp = timestampKind != TIMESTAMP_LINE && rnd.nextBoolean() ? (TS_1000 + tsSeq.incrementAndGet()) * 1000 : NO_LINE_TIMESTAMP;
                send(viewLine(v, price, symbol, timestamp, timestampKind, lineTimestamp));
                addToGroup(v, new Row(price, symbol, getStoredTimestamp(v, timestamp, timestampKind), getShapes(shape, timestampKind, symbol, price)), true);
            }

            private String randomSymbolOrNull() {
                return rnd.nextInt(8) == 0 ? null : randomSymbol();
            }

            private int randomTimestampKind() {
                return rnd.nextInt(3);
            }

            private void refused() {
                hasRefusedLine = true;
                if (disconnectOnError) {
                    isDropped = true;
                }
            }

            private void refusedLine(Refusal refusal) {
                for (int v = 0; v < VIEWS.length; v++) {
                    if (groups.getQuick(v).size() > 0) {
                        groupRefusals[v] |= 1 << refusal.ordinal();
                    }
                }
                refused();
            }

            private void send(String line) {
                final byte[] bytes = line.getBytes(StandardCharsets.UTF_8);
                send(bytes, bytes.length);
            }

            private void send(byte[] bytes, int len) {
                Assert.assertFalse("the model sends a line after the server dropped the connection", isDropped);
                sendToSocket(socket, bytes, len);
            }

            // The server dropped the connection at a refused line, and parses nothing after it.
            private void sendDoomedLines() {
                for (int i = 0, n = 1 + rnd.nextInt(3); i < n; i++) {
                    final String line = switch (rnd.nextInt(3)) {
                        case 0 -> generateLine().toLine(pickTableName(threadId));
                        case 1 ->
                                randomCase(rnd, BASES[rnd.nextInt(BASES.length)]) + ",sym=s0 price=" + idSeq.incrementAndGet() + ".0 "
                                        + (TS_0500 + tsSeq.incrementAndGet()) * 1000 + '\n';
                        default ->
                                viewLine(rnd.nextInt(VIEWS.length), idSeq.incrementAndGet(), randomSymbol(), (TS_1000 + tsSeq.incrementAndGet()) * 1000, TIMESTAMP_LINE, NO_LINE_TIMESTAMP);
                    };
                    try {
                        sendToSocket(socket, line);
                    } catch (RuntimeException e) {
                        // the server closed the connection already
                        return;
                    }
                    doomedLines.incrementAndGet();
                }
            }

            private String viewLine(int v, long price, String symbol, long timestamp, int timestampKind, long lineTimestamp) {
                final StringBuilder sb = new StringBuilder(spellings.getQuick(v));
                if (symbol != null) {
                    sb.append(',').append(randomCase(rnd, "sym")).append('=').append(symbol);
                }
                sb.append(' ');
                if (price != Numbers.LONG_NULL) {
                    // the DOUBLE column takes an integer field too
                    sb.append(randomCase(rnd, "price")).append('=').append(price).append(rnd.nextBoolean() ? "i" : ".0");
                }
                if (timestampKind == TIMESTAMP_LINE) {
                    sb.append(' ').append(timestamp);
                } else {
                    if (price != Numbers.LONG_NULL) {
                        sb.append(',');
                    }
                    sb.append(randomCase(rnd, "ts")).append('=').append(timestamp).append(timestampKind == TIMESTAMP_FIELD_MICROS ? 't' : 'n');
                    if (lineTimestamp != NO_LINE_TIMESTAMP) {
                        sb.append(' ').append(lineTimestamp);
                    }
                }
                return sb.append('\n').toString();
            }
        }
    }
}
