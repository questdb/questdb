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

package io.questdb.test.griffin.fuzz;

import io.questdb.griffin.SqlException;
import io.questdb.std.LongHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import io.questdb.test.griffin.fuzz.types.WideVarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the scan shapes QueryFuzzTest has to keep generating for the batch engine's explicit reads
 * ({@code cairo.sql.batch.read.mode=io}), which read the column files of a scan with positional reads
 * rather than mapping them. Each shape takes a part of that path a full scan of every column leaves alone:
 * <ul>
 *     <li>a filtered scan of a few columns of a wide table: a window reads only the columns the scan
 *     outputs;</li>
 *     <li>an interval of the designated timestamp, a day, a range or a half-open bound, at row
 *     timestamps and between them: the scan searches the timestamp file of each partition for the
 *     bounds;</li>
 *     <li>a backward scan, {@code ORDER BY ts DESC}: the scan reads its partitions and windows from
 *     the last row to the first;</li>
 *     <li>a negative LIMIT: the scan claims its morsels from its end;</li>
 *     <li>a column the table got after its first rows: the partitions written before hold no file of
 *     it, and a window of the partition it arrived in stops at its top;</li>
 *     <li>a filter that selects rows by their position, spread apart or in a run, under a LIMIT or from the last
 *     row to the first, over a wide VARCHAR or a column with a top: the scan reads the column of the filter first
 *     and the others of the rows it keeps after it, in payload windows of a row where the values take more than the
 *     window budget, and a sparse window copies the filter values of its rows.</li>
 *     <li>a LATEST ON over a projection that passes a column of variable size on, under a filter or not, over SYMBOL
 *     keys read newest first or other keys: the latest rows keep that column by locator and read it back from the
 *     column files as LATEST ON emits its winners.</li>
 *     <li>an ORDER BY over a projection that passes a column of variable size on unchanged, under a filter or not:
 *     the sort keeps that column by locator and reads it back from the column files as it emits its rows.</li>
 *     <li>an ASOF, LT, SPLICE or HORIZON JOIN, or a hash join, that reads a column of variable size of a primary table
 *     it sweeps or builds: its latest rows or its build pin the windows of that column up to their share of the
 *     query's limit, keep the rows past it by locator, and read them back as they publish them.</li>
 * </ul>
 * It pins the settings a run that reads explicitly picks as well, see {@link ExplicitReadSettings}: every worker count of
 * the file read pool, direct IO on and off, window budgets far below the morsels of the fuzz tables, which split a
 * morsel into windows that carry their boundary blocks, read ahead and stop at the byte cap, filtered scans that
 * decide which windows to read late and those that read every window late, and reads that span the gaps between
 * rows and those that read each row apart.
 * The corpus is built the way QueryFuzzTest builds a run: tables dealt by {@link FuzzTableFactory}, over an
 * executor that only records the statements, and queries drawn by {@link QueryGenerator} over them. The seed is
 * fixed, so a failure is reproducible, and every floor below sits at about a third of what the seed yields.
 */
public class IoScanShapeCoverageTest {
    private static final Pattern ADD_COLUMN = Pattern.compile("^ALTER TABLE (fuzz_t\\d+) ADD COLUMN (.+)$");
    // A direct read of a primary table and the rest of the query, which every pattern below reads.
    private static final String FROM_PRIMARY = " FROM (fuzz_t\\d+)(?: t0)?";
    private static final Pattern INSERT_ROWS = Pattern.compile("^INSERT INTO (fuzz_t\\d+) SELECT .* FROM long_sequence\\((\\d+)\\)$");
    // the projection of a query over a primary table, the table and what follows it
    private static final Pattern PRIMARY_QUERY = Pattern.compile("^SELECT (?:DISTINCT )?(.*)" + FROM_PRIMARY + "(.*)$");
    // Queries QueryGenerator draws in each simulated run.
    private static final int QUERIES_PER_RUN = 200;
    // Simulated fuzz runs, each with its own config and tables, as QueryFuzzTest.runFuzz builds them.
    private static final int RUNS = 50;
    private static final long SEED0 = 0x10_5ca7;
    private static final long SEED1 = 0x5eed;
    // A table at least this wide holds two to three times the columns a SIMPLE query names.
    private static final int WIDE_TABLE_COLUMNS = 12;
    private static final Corpus CORPUS = new Corpus();

    @Test
    public void testBackwardScans() {
        assertQueries(35, "filtered backward scan", FROM_PRIMARY + " WHERE [^\\n]* ORDER BY (?:t0\\.)?ts DESC");
        assertQueries(8, "backward scan", FROM_PRIMARY + " ORDER BY (?:t0\\.)?ts DESC");
    }

    @Test
    public void testColumnTopsAreRead() {
        // a query that names a column with a top, or reads every column, over the table that holds the top
        int projected = 0;
        int filtered = 0;
        for (int i = 0, n = CORPUS.queries.size(); i < n; i++) {
            final Matcher query = PRIMARY_QUERY.matcher(CORPUS.queries.getQuick(i));
            if (!query.find()) {
                continue;
            }
            final FuzzTable table = CORPUS.queryTables.getQuick(i).getQuick(tableIndex(query.group(2)));
            final String projection = query.group(1);
            final String rest = query.group(3);
            boolean isProjected = false;
            boolean isFiltered = false;
            for (int c = 0, m = table.getColumnCount(); c < m; c++) {
                final FuzzColumn column = table.getColumn(c);
                if (column.hasColumnTop()) {
                    final Pattern name = Pattern.compile("\\b" + column.getName() + "\\b");
                    isProjected |= projection.equals("*") || projection.equals("t0.*") || name.matcher(projection).find();
                    isFiltered |= rest.startsWith(" WHERE ") && name.matcher(rest).find();
                }
            }
            projected += isProjected ? 1 : 0;
            filtered += isFiltered ? 1 : 0;
        }
        Assert.assertTrue("the generator read " + projected + " column tops in a projection, want at least 390", projected >= 390);
        Assert.assertTrue("the generator filtered on " + filtered + " column tops, want at least 175", filtered >= 175);
    }

    @Test
    public void testExplicitReadSettingsReachEveryValue() {
        final int runs = 1_000;
        int explicitRuns = 0;
        int directRuns = 0;
        final int[] workerRuns = new int[5];
        final LongHashSet windowLimits = new LongHashSet();
        int smallWindowRuns = 0;
        int alwaysLateRuns = 0;
        int noGapRuns = 0;
        int locatingRuns = 0;
        for (int i = 0; i < runs; i++) {
            // the generator of a run seeded from the clock moments after the one before, as TestUtils.generateRandom
            // seeds and warms it
            final Rnd rnd = new Rnd(SEED0 + 1_000_003L * i, SEED1 + i);
            rnd.nextBoolean();
            rnd.nextBoolean();
            final long seed0 = rnd.getSeed0();
            final long seed1 = rnd.getSeed1();
            final ExplicitReadSettings settings = ExplicitReadSettings.of(rnd, null);
            // a seed replays the same run whatever it picks
            Assert.assertEquals(seed0, rnd.getSeed0());
            Assert.assertEquals(seed1, rnd.getSeed1());
            Assert.assertTrue(ExplicitReadSettings.of(rnd, "io").isExplicitRead());
            Assert.assertFalse(ExplicitReadSettings.of(rnd, "mmap").isExplicitRead());
            if (!settings.isExplicitRead()) {
                continue;
            }
            explicitRuns++;
            directRuns += settings.isDirectIo() ? 1 : 0;
            workerRuns[settings.readWorkerCount()]++;
            windowLimits.add(settings.windowByteLimit());
            // a budget whose byte cap a column of variable size over a partition of the fuzz tables exceeds
            smallWindowRuns += settings.windowByteLimit() > 0 && settings.windowByteLimit() <= 512 ? 1 : 0;
            alwaysLateRuns += Double.isInfinite(settings.lateFractionLimit()) ? 1 : 0;
            noGapRuns += settings.lateGapBytes() == 0 ? 1 : 0;
            locatingRuns += settings.isPinning() ? 0 : 1;
        }
        Assert.assertTrue(explicitRuns + " of " + runs + " runs read explicitly, want a third", 3 * explicitRuns >= runs);
        Assert.assertTrue(directRuns + " of " + explicitRuns + " runs read past the page cache, want a quarter", 4 * directRuns >= explicitRuns);
        Assert.assertTrue((explicitRuns - directRuns) + " of " + explicitRuns + " runs read through the page cache, want a quarter",
                4 * (explicitRuns - directRuns) >= explicitRuns);
        for (int workers : new int[]{0, 1, 4}) {
            Assert.assertTrue(workerRuns[workers] + " of " + explicitRuns + " runs read on " + workers + " workers, want a sixth",
                    6 * workerRuns[workers] >= explicitRuns);
        }
        Assert.assertEquals(4, windowLimits.size());
        Assert.assertTrue(smallWindowRuns + " of " + explicitRuns + " runs cap the window budget at 512 bytes or less, want a quarter",
                4 * smallWindowRuns >= explicitRuns);
        // filtered scans that read every window late, and those that decide by the share of the payload their filter keeps
        Assert.assertTrue(alwaysLateRuns + " of " + explicitRuns + " runs read every window late, want a quarter", 4 * alwaysLateRuns >= explicitRuns);
        Assert.assertTrue((explicitRuns - alwaysLateRuns) + " of " + explicitRuns + " runs decide which windows read late, want a quarter",
                4 * (explicitRuns - alwaysLateRuns) >= explicitRuns);
        Assert.assertTrue(noGapRuns + " of " + explicitRuns + " runs read each row apart, want a quarter", 4 * noGapRuns >= explicitRuns);
        Assert.assertTrue((explicitRuns - noGapRuns) + " of " + explicitRuns + " runs span the gaps between rows, want a quarter",
                4 * (explicitRuns - noGapRuns) >= explicitRuns);
        // row stores that keep every row of a scan by locator, and those that pin its windows within their shares
        Assert.assertTrue(locatingRuns + " of " + explicitRuns + " runs keep the rows of joins by locator, want a quarter", 4 * locatingRuns >= explicitRuns);
        Assert.assertTrue((explicitRuns - locatingRuns) + " of " + explicitRuns + " runs pin the rows of joins, want a quarter",
                4 * (explicitRuns - locatingRuns) >= explicitRuns);
    }

    @Test
    public void testFactoryAddsColumnsAfterRows() {
        final int rowsPerDay = (int) (24L * 60 * 60 * 1_000_000 / CORPUS.stepMicros);
        int tables = 0;
        int tablesWithTops = 0;
        int topsInsidePartition = 0;
        int topsPastPartition = 0;
        int retypedTops = 0;
        for (int t = 0, n = CORPUS.tables.size(); t < n; t++) {
            final FuzzTable table = CORPUS.tables.getQuick(t);
            final ObjList<String> statements = CORPUS.statements.getQuick(t);
            tables++;
            final ObjList<FuzzColumn> topColumns = new ObjList<>();
            for (int c = 0, m = table.getColumnCount(); c < m; c++) {
                final FuzzColumn column = table.getColumn(c);
                if (column.hasColumnTop()) {
                    topColumns.add(column);
                    Assert.assertFalse(table.getName() + " indexes " + column.getName() + " before it exists", column.isIndexed());
                    Assert.assertFalse(table.getName() + " creates " + column.getName() + " before its first rows",
                            Pattern.compile("\\b" + column.getName() + " ").matcher(statements.getQuick(0)).find());
                }
            }
            if (topColumns.size() == 0) {
                continue;
            }
            tablesWithTops++;
            // CREATE TABLE of the primary, then of the shadow; the rows before the top, the columns one by one, the rest
            // of the rows
            final Matcher before = INSERT_ROWS.matcher(statements.getQuick(2));
            Assert.assertTrue(statements.toString(), before.find());
            Assert.assertEquals(table.getName(), before.group(1));
            for (int c = 0, m = topColumns.size(); c < m; c++) {
                final Matcher added = ADD_COLUMN.matcher(statements.getQuick(3 + c));
                Assert.assertTrue(statements.toString(), added.find());
                Assert.assertEquals(table.getName(), added.group(1));
                final String name = topColumns.getQuick(c).getName();
                final String type = topColumns.getQuick(c).getType().getDdl();
                if (!added.group(2).equals(name + ' ' + type)) {
                    // the factory changed the type of the column once every row was in
                    Assert.assertTrue(statements.toString(), added.group(2).startsWith(name + ' '));
                    final int retype = statements.indexOf("ALTER TABLE " + table.getName() + " ALTER COLUMN " + name + " TYPE " + type);
                    Assert.assertTrue(statements.toString(), retype > 3 + m);
                    retypedTops++;
                }
            }
            final Matcher after = INSERT_ROWS.matcher(statements.getQuick(3 + topColumns.size()));
            Assert.assertTrue(statements.toString(), after.find());
            Assert.assertEquals(table.getName(), after.group(1));
            final int split = Integer.parseInt(before.group(2));
            Assert.assertEquals(CORPUS.rowsPerTable.getQuick(t).intValue(), split + Integer.parseInt(after.group(2)));
            if (split % rowsPerDay != 0) {
                topsInsidePartition++;
            }
            if (split >= rowsPerDay) {
                topsPastPartition++;
            }
        }
        Assert.assertTrue(tablesWithTops + " of " + tables + " tables got columns after their first rows, want a third", 3 * tablesWithTops >= tables);
        Assert.assertTrue(topsInsidePartition + " tables hold a column top inside a partition, want at least 25", topsInsidePartition >= 25);
        Assert.assertTrue(topsPastPartition + " tables hold no file of a column in a partition, want at least 12", topsPastPartition >= 12);
        Assert.assertTrue(retypedTops + " columns with a top changed their type, want at least 2", retypedTops >= 2);
    }

    @Test
    public void testFilteredScansOverWideTables() {
        final Pattern pattern = Pattern.compile("^SELECT (?:DISTINCT )?(?!\\*|t0\\.\\*)[^\\n]*" + FROM_PRIMARY + " WHERE ");
        int count = 0;
        for (int i = 0, n = CORPUS.queries.size(); i < n; i++) {
            final Matcher matcher = pattern.matcher(CORPUS.queries.getQuick(i));
            if (matcher.find() && CORPUS.queryTables.getQuick(i).getQuick(tableIndex(matcher.group(1))).getColumnCount() >= WIDE_TABLE_COLUMNS) {
                count++;
            }
        }
        Assert.assertTrue("the generator filtered " + count + " scans of some columns of a wide table, want at least 800", count >= 800);
    }

    @Test
    public void testIntervalsOfTheDesignatedTimestamp() {
        final String ts = FROM_PRIMARY + " WHERE (?:[^\\n]* AND )?(?:t0\\.)?ts ";
        final String bound = "'2024-01-0\\dT\\d\\d:\\d\\d:00\\.000000Z'";
        assertQueries(15, "day interval", ts + "IN '2024-01-0\\d'");
        assertQueries(12, "range interval", ts + "BETWEEN " + bound + " AND " + bound);
        assertQueries(30, "lower bound", ts + ">=? " + bound);
        assertQueries(30, "upper bound", ts + "<=? " + bound);
        assertQueries(25, "interval with a filter", FROM_PRIMARY + " WHERE [^\\n]* AND (?:t0\\.)?ts (?:IN|BETWEEN|[<>]=?) '");
        assertQueries(20, "bound between rows", ts + "[^\\n]*'2024-01-0\\dT\\d\\d:(?:15|45):00");
        assertQueries(60, "bound at a row", ts + "[^\\n]*'2024-01-0\\dT\\d\\d:(?:00|30):00");
    }

    @Test
    public void testLateReadShapes() {
        // a filter over the designated timestamp that keeps rows spread apart or a run of them, which a scan that reads
        // explicitly reads first, alone, under a LIMIT or from the last row to the first
        final String selection = "(?:(?:t0\\.)?ts::LONG % \\d+ = 0|hour\\((?:t0\\.)?ts\\) BETWEEN \\d+ AND \\d+)";
        assertQueries(28, "spread selection", FROM_PRIMARY + " WHERE [^\\n]*(?:t0\\.)?ts::LONG % \\d+ = 0");
        assertQueries(33, "clustered selection", FROM_PRIMARY + " WHERE [^\\n]*hour\\((?:t0\\.)?ts\\) BETWEEN \\d+ AND \\d+");
        assertQueries(21, "selection under a LIMIT", FROM_PRIMARY + " WHERE [^\\n]*" + selection + "[^\\n]* LIMIT -?\\d+$");
        assertQueries(6, "backward selection", FROM_PRIMARY + " WHERE [^\\n]*" + selection + "[^\\n]* ORDER BY (?:t0\\.)?ts DESC");
        // the scans that read a wide VARCHAR, or a column with a top, of the rows such a filter or another keeps
        final Pattern selected = Pattern.compile(selection);
        int widePayloads = 0;
        int selectedWidePayloads = 0;
        int selectedTops = 0;
        // VARCHAR values that take no data, the inlined values of a narrow VARCHAR and the NULLs of either, beside the
        // values of a wide one that do, which a payload window keeps within the data it reads, see
        // BatchExplicitReadTest#testLateReadsOfEmptyValuesBesideWideOnesMatchLegacy
        int emptyBesideWide = 0;
        for (int i = 0, n = CORPUS.queries.size(); i < n; i++) {
            final Matcher query = PRIMARY_QUERY.matcher(CORPUS.queries.getQuick(i));
            if (!query.find() || !query.group(3).startsWith(" WHERE ")) {
                continue;
            }
            final FuzzTable table = CORPUS.queryTables.getQuick(i).getQuick(tableIndex(query.group(2)));
            final String projection = query.group(1);
            final boolean isSelected = selected.matcher(query.group(3)).find();
            boolean isWide = false;
            boolean isTop = false;
            boolean isNarrow = false;
            for (int c = 0, m = table.getColumnCount(); c < m; c++) {
                final FuzzColumn column = table.getColumn(c);
                final boolean isProjected = projection.equals("*") || projection.equals("t0.*")
                        || Pattern.compile("\\b" + column.getName() + "\\b").matcher(projection).find();
                isWide |= isProjected && column.getType() == WideVarcharType.INSTANCE;
                isNarrow |= isProjected && column.getType() == VarcharType.INSTANCE;
                isTop |= isProjected && column.hasColumnTop();
            }
            widePayloads += isWide ? 1 : 0;
            selectedWidePayloads += isWide && isSelected ? 1 : 0;
            selectedTops += isTop && isSelected ? 1 : 0;
            emptyBesideWide += isWide && isNarrow ? 1 : 0;
        }
        Assert.assertTrue("the generator filtered " + widePayloads + " scans that read a wide VARCHAR, want at least 79", widePayloads >= 79);
        Assert.assertTrue("the generator selected rows of " + selectedWidePayloads + " scans that read a wide VARCHAR, want at least 8",
                selectedWidePayloads >= 8);
        Assert.assertTrue("the generator selected rows of " + selectedTops + " scans that read a column with a top, want at least 12", selectedTops >= 12);
        Assert.assertTrue("the generator filtered " + emptyBesideWide + " scans that read a narrow VARCHAR beside a wide one, want at least 9",
                emptyBesideWide >= 9);
    }

    @Test
    public void testLatestOnOverLocatedPayloads() {
        // a LATEST ON over a direct read of a primary table, whose projection passes a column of variable size of the
        // table on, which the latest rows keep by locator over explicit reads and read back as LATEST ON emits its
        // winners, under a filter, whose rows carry the row ids of the scan through it, and over SYMBOL keys alone,
        // which read the table newest first
        final Pattern partitionBy = Pattern.compile(" PARTITION BY (.+?)(?: ORDER BY | LIMIT |$)");
        int latest = 0;
        int filteredLatest = 0;
        int symbolLatest = 0;
        for (int i = 0, n = CORPUS.queries.size(); i < n; i++) {
            final Matcher query = PRIMARY_QUERY.matcher(CORPUS.queries.getQuick(i));
            if (!query.find() || !query.group(3).contains(" LATEST ON ")) {
                continue;
            }
            final FuzzTable table = CORPUS.queryTables.getQuick(i).getQuick(tableIndex(query.group(2)));
            final String projection = query.group(1);
            boolean isLocated = false;
            for (int c = 0, m = table.getColumnCount(); c < m && !isLocated; c++) {
                final FuzzColumn column = table.getColumn(c);
                final String ddl = column.getType().getDdl();
                if (ddl.equals("VARCHAR") || ddl.equals("STRING") || ddl.equals("BINARY") || ddl.endsWith("[]")) {
                    isLocated = projection.equals("*") || Pattern.compile("\\b" + column.getName() + "\\b").matcher(projection).find();
                }
            }
            if (!isLocated) {
                continue;
            }
            latest++;
            filteredLatest += query.group(3).startsWith(" WHERE ") ? 1 : 0;
            final Matcher keys = partitionBy.matcher(query.group(3));
            boolean isSymbolKeyed = keys.find();
            if (isSymbolKeyed) {
                for (String key : keys.group(1).split(", ")) {
                    boolean isSymbol = false;
                    for (int c = 0, m = table.getColumnCount(); c < m; c++) {
                        isSymbol |= table.getColumn(c).getName().equals(key) && table.getColumn(c).getType() == SymbolType.INSTANCE;
                    }
                    isSymbolKeyed &= isSymbol;
                }
            }
            symbolLatest += isSymbolKeyed ? 1 : 0;
        }
        Assert.assertTrue("the generator kept the latest rows of " + latest + " projections that pass a column of variable size on, want at least 70",
                latest >= 70);
        Assert.assertTrue("the generator kept the latest rows of " + filteredLatest + " such projections of a filter, want at least 31", filteredLatest >= 31);
        Assert.assertTrue("the generator kept the latest rows of " + symbolLatest + " such projections by SYMBOL keys, want at least 2", symbolLatest >= 2);
    }

    @Test
    public void testNegativeLimits() {
        assertQueries(20, "negative LIMIT of a scan", FROM_PRIMARY + "(?:(?!ORDER BY)[^\\n])* LIMIT -\\d+$");
        assertQueries(8, "negative LIMIT of a filtered scan", FROM_PRIMARY + " WHERE (?:(?!ORDER BY)[^\\n])* LIMIT -\\d+$");
    }

    @Test
    public void testRepeatPublishersOverLocatedPayloads() {
        // a join whose slave or build input is a read of a primary table, a column of variable size of which the query
        // reads: the latest rows of an ASOF, LT or SPLICE sweep, those of a HORIZON JOIN and a hash build keep it by
        // locator over explicit reads, past their share of the limit, and read it back for each output that pairs it
        final Pattern temporal = Pattern.compile(" (?:ASOF|LT|SPLICE) JOIN \"?(fuzz_t\\d+)\"? b\\b", Pattern.CASE_INSENSITIVE);
        final Pattern horizon = Pattern.compile(" HORIZON JOIN \"?(fuzz_t\\d+)\"? p\\b", Pattern.CASE_INSENSITIVE);
        final Pattern hash = Pattern.compile(" (?:LEFT |RIGHT |FULL )?JOIN \"?(fuzz_t\\d+)\"? r ON ", Pattern.CASE_INSENSITIVE);
        int temporals = 0;
        int horizons = 0;
        int hashes = 0;
        for (int i = 0, n = CORPUS.queries.size(); i < n; i++) {
            final String sql = CORPUS.queries.getQuick(i);
            final Matcher temporalJoin = temporal.matcher(sql);
            final Matcher horizonJoin = horizon.matcher(sql);
            final Matcher hashJoin = hash.matcher(sql);
            if (temporalJoin.find()) {
                temporals += readsLocatedColumn(sql, i, temporalJoin.group(1), "b") ? 1 : 0;
            } else if (horizonJoin.find()) {
                horizons += readsLocatedColumn(sql, i, horizonJoin.group(1), "p") ? 1 : 0;
            } else if (hashJoin.find()) {
                hashes += readsLocatedColumn(sql, i, hashJoin.group(1), "r") ? 1 : 0;
            }
        }
        Assert.assertTrue("the generator swept " + temporals + " slaves of a temporal join for a column of variable size, want at least 49", temporals >= 49);
        Assert.assertTrue("the generator swept " + horizons + " slaves of a HORIZON JOIN for a column of variable size, want at least 39", horizons >= 39);
        Assert.assertTrue("the generator built " + hashes + " hash joins that read a column of variable size, want at least 38", hashes >= 38);
    }

    @Test
    public void testSortsOverLocatedPayloads() {
        // a sort over a direct read of a primary table, whose projection names a column of variable size of the table
        // bare, which the sort keeps by locator over explicit reads and reads back as it emits its rows, under a filter,
        // whose rows carry the row ids of the scan through it, and under a LIMIT, whose candidates the sort compacts
        final Pattern sorted = Pattern.compile(" ORDER BY (?:e\\d+|\\d+)");
        int sorts = 0;
        int filteredSorts = 0;
        int limitedSorts = 0;
        for (int i = 0, n = CORPUS.queries.size(); i < n; i++) {
            final String sql = CORPUS.queries.getQuick(i);
            final Matcher query = PRIMARY_QUERY.matcher(sql);
            if (sql.startsWith("SELECT DISTINCT ") || !query.find()) {
                continue;
            }
            final String rest = query.group(3);
            if (!sorted.matcher(rest).find() || rest.contains(" GROUP BY ") || rest.contains(" SAMPLE BY ") || rest.contains(" LATEST ON ")) {
                continue;
            }
            final FuzzTable table = CORPUS.queryTables.getQuick(i).getQuick(tableIndex(query.group(2)));
            final String projection = query.group(1);
            boolean isLocated = false;
            for (int c = 0, m = table.getColumnCount(); c < m && !isLocated; c++) {
                final FuzzColumn column = table.getColumn(c);
                final String ddl = column.getType().getDdl();
                if (ddl.equals("VARCHAR") || ddl.equals("STRING") || ddl.endsWith("[]")) {
                    isLocated = Pattern.compile("(?:^|, )(?:t0\\.)?" + column.getName() + "(?: AS e\\d+)?(?:,|$)").matcher(projection).find();
                }
            }
            if (isLocated) {
                sorts++;
                filteredSorts += rest.startsWith(" WHERE ") ? 1 : 0;
                limitedSorts += rest.contains(" LIMIT ") ? 1 : 0;
            }
        }
        Assert.assertTrue("the generator sorted " + sorts + " projections that pass a column of variable size on, want at least 23", sorts >= 23);
        Assert.assertTrue("the generator sorted " + filteredSorts + " such projections of a filter, want at least 16", filteredSorts >= 16);
        Assert.assertTrue("the generator sorted " + limitedSorts + " such projections under a LIMIT, want at least 6", limitedSorts >= 6);
    }

    @Test
    public void testWindowsOverLocatedPayloads() {
        // a window over a direct read of a primary table that keeps its rows, for an order the scan does not deliver or a
        // function or frame that reads rows after the current one, and whose projection passes a column of the table on
        // that no function reads: over explicit reads the window keeps that column by locator, and reads it back in the
        // order of the scan as it emits its rows, under a filter, whose rows carry the row ids of the scan through it, or
        // not, and of a column of variable size, which the window keeps in the windows it read otherwise
        final Pattern materialized = Pattern.compile("\\b(?:cume_dist|percent_rank|ntile|lead)\\(|OVER \\([^)]*ORDER BY (?:t0\\.)?ts DESC|FOLLOWING\\)");
        final Pattern lead = Pattern.compile("(?:^|, )(?:t0\\.)?(\\w+) AS e\\d+(?=,|$)");
        int windows = 0;
        int filteredWindows = 0;
        int wideWindows = 0;
        for (int i = 0, n = CORPUS.queries.size(); i < n; i++) {
            final String sql = CORPUS.queries.getQuick(i);
            final Matcher query = PRIMARY_QUERY.matcher(sql);
            // a projection that names a sub-query reads no primary table directly
            if (!sql.contains(" OVER (") || !query.find() || query.group(1).contains(" FROM ") || !materialized.matcher(query.group(1)).find()) {
                continue;
            }
            final FuzzTable table = CORPUS.queryTables.getQuick(i).getQuick(tableIndex(query.group(2)));
            final String projection = query.group(1);
            boolean isPassed = false;
            boolean isWide = false;
            for (final Matcher column = lead.matcher(projection); column.find(); ) {
                final String name = column.group(1);
                // a column that a function, a partition key or another projection reads is a column the window reads
                if (!Pattern.compile("\\b" + name + "\\b").matcher(projection.substring(column.end())).find()
                        && !Pattern.compile("\\b" + name + "\\b").matcher(projection.substring(0, column.start())).find()) {
                    isPassed = true;
                    for (int c = 0, m = table.getColumnCount(); c < m; c++) {
                        final FuzzColumn passed = table.getColumn(c);
                        final String ddl = passed.getType().getDdl();
                        isWide |= passed.getName().equals(name) && (ddl.equals("VARCHAR") || ddl.equals("STRING"));
                    }
                }
            }
            if (isPassed) {
                windows++;
                filteredWindows += query.group(3).startsWith(" WHERE ") ? 1 : 0;
                wideWindows += isWide ? 1 : 0;
            }
        }
        Assert.assertTrue("the generator passed a column through " + windows + " windows that keep their rows, want at least 115", windows >= 115);
        Assert.assertTrue("the generator passed a column through " + filteredWindows + " such windows over a filter, want at least 65", filteredWindows >= 65);
        Assert.assertTrue("the generator passed a column of variable size through " + wideWindows + " such windows, want at least 27", wideWindows >= 27);
    }

    private static void assertQueries(int floor, String what, String regex) {
        final Pattern pattern = Pattern.compile(regex);
        int count = 0;
        for (int i = 0, n = CORPUS.queries.size(); i < n; i++) {
            if (pattern.matcher(CORPUS.queries.getQuick(i)).find()) {
                count++;
            }
        }
        Assert.assertTrue("the generator produced " + count + ' ' + what + " queries in " + CORPUS.queries.size() + ", want at least " + floor
                + " [seeds=" + SEED0 + ", " + SEED1 + ']', count >= floor);
    }

    /**
     * Whether {@code sql}, query {@code query} of the corpus, reads a column of variable size of table {@code tableName}
     * through {@code alias}, which a join keeps by locator over explicit reads.
     */
    private static boolean readsLocatedColumn(String sql, int query, String tableName, String alias) {
        final FuzzTable table = CORPUS.queryTables.getQuick(query).getQuick(tableIndex(tableName.toLowerCase()));
        for (int c = 0, m = table.getColumnCount(); c < m; c++) {
            final FuzzColumn column = table.getColumn(c);
            final String ddl = column.getType().getDdl();
            if ((ddl.equals("VARCHAR") || ddl.equals("STRING") || ddl.equals("BINARY") || ddl.endsWith("[]"))
                    && Pattern.compile("\\b" + alias + "\\.\"?" + Pattern.quote(column.getName()) + "\"?\\b", Pattern.CASE_INSENSITIVE).matcher(sql).find()) {
                return true;
            }
        }
        return false;
    }

    private static int tableIndex(String name) {
        return Integer.parseInt(name.substring("fuzz_t".length()));
    }

    private static final class Corpus {
        final ObjList<String> queries = new ObjList<>();
        // the tables of the run that drew each query
        final ObjList<ObjList<FuzzTable>> queryTables = new ObjList<>();
        final ObjList<Integer> rowsPerTable = new ObjList<>();
        // the statements that built each table, as the factory issued them
        final ObjList<ObjList<String>> statements = new ObjList<>();
        final ObjList<FuzzTable> tables = new ObjList<>();
        long stepMicros;

        Corpus() {
            final Rnd rnd = new Rnd(SEED0, SEED1);
            try {
                for (int run = 0; run < RUNS; run++) {
                    final FuzzConfig config = new FuzzConfig(rnd);
                    stepMicros = config.getStepMicros();
                    final FuzzTableFactory factory = new FuzzTableFactory(config);
                    final ObjList<FuzzTable> runTables = new ObjList<>();
                    for (int t = 0; t < config.getNumTables(); t++) {
                        final ObjList<String> built = new ObjList<>();
                        final FuzzTable table = factory.create(rnd, "fuzz_t" + t, built::add, () -> {
                        });
                        runTables.add(table);
                        tables.add(table);
                        statements.add(built);
                        rowsPerTable.add(config.getRowsPerTable());
                    }
                    for (int q = 0; q < QUERIES_PER_RUN; q++) {
                        queries.add(QueryGenerator.generate(rnd, runTables, null, false, config.isWindowEnabled(), config.isLatestOnEnabled(),
                                config.isHorizonJoinEnabled(), config.isWindowJoinEnabled(), config.isHashJoinEnabled(), config.isSetOperationEnabled(),
                                config.isGroupingSetsEnabled(), config).sql());
                        queryTables.add(runTables);
                    }
                }
            } catch (SqlException e) {
                throw new AssertionError(e);
            }
        }
    }
}
