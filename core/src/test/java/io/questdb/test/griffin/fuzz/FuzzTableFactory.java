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
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.fuzz.types.ColumnKind;
import io.questdb.test.griffin.fuzz.types.FuzzColumnType;
import io.questdb.test.griffin.fuzz.types.FuzzColumnTypes;
import io.questdb.test.griffin.fuzz.types.IntKeyType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.LongKeyType;
import io.questdb.test.griffin.fuzz.types.LongType;
import io.questdb.test.griffin.fuzz.types.StringType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.VarcharKeyType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;

/**
 * Builds a random WAL table and a sibling shadow table holding the same
 * data but with independently random storage settings. Timestamps step
 * forward so a configurable chunk of rows spans multiple DAY partitions.
 * <p>
 * Every table carries four join-key columns over small domains, so a join
 * fuzzer has a predictable key of each shape the fused hash join GROUP BY
 * takes: the SYMBOL column {@code sym} and the INT column {@code k}, which
 * the narrow INT layout reads, plus the LONG column {@code lk} (see
 * {@link LongKeyType}) and the VARCHAR column {@code vk} (see
 * {@link VarcharKeyType}), which reach the map-backed build through the key
 * sinks. {@code vk} holds {@code sym}'s texts, so the two also join each
 * other. The designated timestamp column is always the last column and is
 * named {@code ts}.
 * <p>
 * Each of the two siblings independently picks one of three parquet
 * modes uniformly at random: {@link ParquetMode#NONE} keeps every
 * partition native; {@link ParquetMode#ALL} converts every non-active
 * partition; {@link ParquetMode#PARTIAL} flips an independent coin per
 * non-active partition so the resulting table holds a mix of native and
 * parquet partitions. With {@link #INDEXED_SYMBOL_CHANCE} probability
 * each SYMBOL column is created with {@code INDEX} so query paths that
 * take the indexed branch (key scan, filtered index reader) are
 * exercised. Independent draws on the shadow mean a query that reads
 * from the primary (random storage) and the same query rewritten to
 * read from the shadow (different random storage) must agree -- any
 * silent storage divergence surfaces as a row-set mismatch.
 * <p>
 * With {@link #COMPOSITE_PARTITION_CHANCE} probability the primary backdates
 * a handful of rows into one of its own non-active days, landing between
 * that day's existing timestamps. With merge-append enabled (see
 * {@code QueryFuzzTest#runFuzz}) this leaves the day a real composite
 * partition -- a relocated piece and dead space, not a simulated one. This
 * runs only on the primary, before the shadow copies its data across: both
 * siblings end up with identical rows, so the always-plain shadow gives the
 * diff-shadow oracle a genuine composite-vs-plain contrast for free, the
 * same way it already contrasts parquet-vs-native and indexed-vs-not.
 */
public final class FuzzTableFactory {
    private static final long DAY_MICROS = 24L * 60L * 60L * 1_000_000L;
    // Per-table chance that the primary gets a merge-append-driven composite
    // partition (see the class javadoc).
    private static final double COMPOSITE_PARTITION_CHANCE = 0.5;
    // SYMBOL columns are relatively rare and there are four index kinds
    // (bitmap plus three posting variants), so a higher rate keeps every kind,
    // and the primary-vs-shadow index contrast, well represented.
    private static final double INDEXED_SYMBOL_CHANCE = 0.5;
    // Drawn uniformly when a SYMBOL column gets indexed, so bitmap and the
    // three posting variants all get exercised over a run.
    private static final FuzzIndex.Kind[] INDEX_KINDS = FuzzIndex.Kind.values();
    private static final String INT_JOIN_KEY_COLUMN = "k";
    private static final String JOIN_KEY_COLUMN = "sym";
    private static final String LONG_JOIN_KEY_COLUMN = "lk";
    private static final double PARTIAL_PARQUET_PARTITION_CHANCE = 0.5;
    // Per-table chance that the first generated INT column turns to LONG and the first
    // generated VARCHAR column to STRING after the parquet conversion (see applyRetype).
    private static final double RETYPE_CHANCE = 0.5;
    // Per-posting-index chance of attaching a covering INCLUDE list.
    private static final double POSTING_COVERING_CHANCE = 0.5;
    private static final int POSTING_MAX_COVERING_COLUMNS = 3;
    private static final String TS_COLUMN = "ts";
    private static final String VARCHAR_JOIN_KEY_COLUMN = "vk";

    private final FuzzConfig config;
    // One shuffled deck for the whole run, dealt across every table the run
    // builds rather than reshuffled per table. A run with a single narrow
    // table still cannot hold every type, but two or three tables between them
    // now cover most of the registry instead of drawing the same handful of
    // popular types over and over.
    private final ObjList<FuzzColumnType> typeDeck = new ObjList<>();
    private int typeDeckCursor;

    public FuzzTableFactory(FuzzConfig config) {
        this.config = config;
    }

    /**
     * Reuses the schema generator with a caller-owned storage fixture.
     */
    public FuzzTable create(Rnd rnd, String primaryName, TableSetup setup) throws Exception {
        return setup.create(primaryName, buildColumnList(rnd));
    }

    public FuzzTable create(Rnd rnd, String primaryName, SqlExecutor executor, Runnable drainWal) throws SqlException {
        return create(rnd, primaryName, executor, drainWal, null);
    }

    public FuzzTable create(
            Rnd rnd,
            String primaryName,
            SqlExecutor executor,
            Runnable drainWal,
            DeltaShadowHooks shadowHooks
    ) throws SqlException {
        String shadowName = primaryName + "_shadow";
        ObjList<FuzzColumn> primaryColumns = buildColumnList(rnd);
        ObjList<FuzzColumn> shadowColumns = mirrorColumns(rnd, primaryColumns);

        // Own stream for the Delta shadow's draws, so the same seed builds the same tables and queries with the option off.
        Rnd shadowRnd = new Rnd(rnd.getSeed0() ^ 0x5DEECE66DL, rnd.getSeed1() + 0xBL);
        ShadowKind shadowKind = config.isShadowDeltaEnabled()
                ? ShadowKind.FRESH_DELTA
                : ShadowKind.WAL;

        executor.execute(buildCreateDdl(primaryName, primaryColumns, "WAL"));
        executor.execute(buildCreateDdl(shadowName, shadowColumns, shadowKind == ShadowKind.FRESH_DELTA ? "DELTA" : "WAL"));

        // Generate the random data on the primary, drain so it's committed,
        // then copy onto the shadow via SELECT * FROM primary so both tables
        // hold byte-identical content. Doing it the other way (running the
        // rnd_* insert on each independently) would draw two different
        // random sequences and break the row-set comparison.
        executor.execute(buildInsertDml(primaryName, primaryColumns));
        drainWal.run();

        // Composite-partition backdate, primary only and before the shadow copy
        // (see the class javadoc) -- both siblings still end up with identical rows.
        String compositeDay = applyCompositePartition(rnd, primaryName, primaryColumns, executor);
        if (compositeDay != null) {
            drainWal.run();
        }

        ParquetConversion primaryParquet = pickParquetConversion(rnd);
        ParquetConversion shadowParquet = pickParquetConversion(rnd);
        if (shadowKind == ShadowKind.WAL) {
            executor.execute("INSERT INTO " + shadowName + " SELECT * FROM " + primaryName);

            // Convert statements are queued behind the shadow insert in the WAL
            // queue and processed by the second drain.
            applyParquetConversion(primaryName, primaryParquet, executor);
            applyParquetConversion(shadowName, shadowParquet, executor);
            drainWal.run();
        } else {
            applyParquetConversion(primaryName, primaryParquet, executor);
            drainWal.run();
            copyIntoDeltaShadow(shadowRnd, primaryName, shadowName, shadowColumns, executor, drainWal, shadowHooks);
            shadowParquet = new ParquetConversion(ParquetMode.NONE, null);
        }

        // Retype after the conversion, so that a parquet partition keeps the column in its old type.
        if (applyRetype(rnd, primaryName, shadowName, primaryColumns, shadowColumns, executor, shadowKind == ShadowKind.WAL)) {
            drainWal.run();
        }

        FuzzTable shadow = new FuzzTable(shadowName, shadowColumns, TS_COLUMN,
                shadowParquet.mode, shadowParquet.partitions, null, null);
        return new FuzzTable(primaryName, primaryColumns, TS_COLUMN,
                primaryParquet.mode, primaryParquet.partitions, compositeDay, shadow);
    }

    private static boolean isCovered(ObjList<FuzzColumn> columns, String columnName) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final FuzzIndex index = columns.getQuick(i).getIndex();
            if (index != null && index.coveringColumns() != null) {
                for (int j = 0, m = index.coveringColumns().size(); j < m; j++) {
                    if (index.coveringColumns().getQuick(j).equals(columnName)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * With {@link #COMPOSITE_PARTITION_CHANCE} probability, backdates a few rows
     * into one non-active day the table already holds, landing between that day's
     * own existing timestamps ({@link #config}'s step evenly divides a day, so a
     * day boundary is always a row boundary too). With merge-append enabled
     * this relocates the overlapping stride to the tail as its own piece and
     * leaves the superseded copy dead, making the day a genuine composite
     * partition. Returns the backdated day (ISO date), or {@code null} if the
     * coin missed or the table has no non-active day to target.
     */
    private String applyCompositePartition(Rnd rnd, String tableName, ObjList<FuzzColumn> columns, SqlExecutor executor) throws SqlException {
        if (rnd.nextDouble() >= COMPOSITE_PARTITION_CHANCE) {
            return null;
        }
        long totalMicros = config.getStepMicros() * (long) config.getRowsPerTable();
        int numPartitions = (int) (totalMicros / DAY_MICROS) + 1;
        if (numPartitions <= 1) {
            // Only the active day exists - nothing non-active to backdate into.
            return null;
        }
        LocalDate start = LocalDate.parse(config.getTsStart(), DateTimeFormatter.ISO_LOCAL_DATE);
        String day = start.plusDays(rnd.nextInt(numPartitions - 1)).toString();
        int rowsPerDay = (int) (DAY_MICROS / config.getStepMicros());
        int overlapRows = 1 + rnd.nextInt(Math.min(3, rowsPerDay));
        executor.execute(buildOverlapInsertDml(tableName, columns, day, overlapRows));
        return day;
    }

    private void applyParquetConversion(String tableName, ParquetConversion conversion, SqlExecutor executor) throws SqlException {
        switch (conversion.mode) {
            case NONE -> {
            }
            case ALL -> executor.execute("ALTER TABLE " + tableName
                    + " CONVERT PARTITION TO PARQUET WHERE " + TS_COLUMN + " >= 0");
            case PARTIAL -> executor.execute("ALTER TABLE " + tableName
                    + " CONVERT PARTITION TO PARQUET LIST " + conversion.partitions);
        }
    }

    /**
     * With {@link #RETYPE_CHANCE} probability, turns the first generated INT column to LONG and the
     * first generated VARCHAR column to STRING on both siblings, after their parquet conversion. A
     * parquet partition keeps such a column in its old type and every read converts it lazily, in the
     * row accessors, while a native partition holds it rewritten, so the diff-shadow oracle compares
     * the lazy conversion with the rewrite, and a Parquet export of the column streams its rows. A
     * column that a posting index on either sibling covers keeps its type. A Delta shadow cannot
     * retype its columns, so neither sibling changes; the draw still happens, keeping the seed's
     * stream as it is with Delta shadows off. Returns whether it altered anything.
     */
    private boolean applyRetype(
            Rnd rnd,
            String primaryName,
            String shadowName,
            ObjList<FuzzColumn> primaryColumns,
            ObjList<FuzzColumn> shadowColumns,
            SqlExecutor executor,
            boolean isShadowRetypable
    ) throws SqlException {
        if (rnd.nextDouble() >= RETYPE_CHANCE || !isShadowRetypable) {
            return false;
        }
        boolean isRetyped = false;
        boolean isIntRetyped = false;
        boolean isVarcharRetyped = false;
        for (int i = 0, n = primaryColumns.size(); i < n; i++) {
            final FuzzColumn column = primaryColumns.getQuick(i);
            final FuzzColumnType targetType;
            if (!isIntRetyped && column.getType() == IntType.INSTANCE) {
                targetType = LongType.INSTANCE;
                isIntRetyped = true;
            } else if (!isVarcharRetyped && column.getType() == VarcharType.INSTANCE) {
                targetType = StringType.INSTANCE;
                isVarcharRetyped = true;
            } else {
                continue;
            }
            if (isCovered(primaryColumns, column.getName()) || isCovered(shadowColumns, column.getName())) {
                continue;
            }
            for (String tableName : new String[]{primaryName, shadowName}) {
                executor.execute("ALTER TABLE " + tableName + " ALTER COLUMN " + column.getName() + " TYPE " + targetType.getDdl());
            }
            primaryColumns.setQuick(i, new FuzzColumn(column.getName(), targetType, column.getIndex()));
            final FuzzColumn shadowColumn = shadowColumns.getQuick(i);
            shadowColumns.setQuick(i, new FuzzColumn(shadowColumn.getName(), targetType, shadowColumn.getIndex()));
            isRetyped = true;
        }
        return isRetyped;
    }

    /**
     * Assigns a randomly chosen index to a fraction of the SYMBOL columns,
     * replacing the affected entries in place. The index pass runs after the
     * full column list exists so a posting index's covering INCLUDE list can
     * reference any other column by name. Each SYMBOL column is decided
     * independently, so calling this on a mirrored list gives the shadow a
     * different indexed shape than the primary.
     */
    private void assignIndexes(Rnd rnd, ObjList<FuzzColumn> columns) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            FuzzColumn c = columns.getQuick(i);
            if (c.getType() == SymbolType.INSTANCE && isIndexedSymbol(rnd)) {
                FuzzIndex index = pickIndex(rnd, columns, c.getName());
                columns.setQuick(i, new FuzzColumn(c.getName(), c.getType(), index));
            }
        }
    }

    private ObjList<FuzzColumn> buildColumnList(Rnd rnd) {
        int numExtra = config.getMinColumnsPerTable()
                + rnd.nextInt(config.getMaxColumnsPerTable() - config.getMinColumnsPerTable() + 1);
        ObjList<FuzzColumn> columns = new ObjList<>();

        // Shared join key. Always SYMBOL so ASOF/LT/SPLICE on (sym) has a target.
        columns.add(new FuzzColumn(JOIN_KEY_COLUMN, SymbolType.INSTANCE));
        // Shared INT join key over a small domain, so an INT equi-join matches rows.
        columns.add(new FuzzColumn(INT_JOIN_KEY_COLUMN, IntKeyType.INSTANCE));
        // Shared LONG and VARCHAR join keys over the same domains, so an equi-join over
        // either matches rows and takes the fused plan's staged-key route.
        columns.add(new FuzzColumn(LONG_JOIN_KEY_COLUMN, LongKeyType.INSTANCE));
        columns.add(new FuzzColumn(VARCHAR_JOIN_KEY_COLUMN, VarcharKeyType.INSTANCE));

        for (int i = 0; i < numExtra; i++) {
            columns.add(new FuzzColumn("c" + i, dealType(rnd)));
        }

        // Designated timestamp last.
        columns.add(new FuzzColumn(TS_COLUMN, TimestampType.INSTANCE));

        // Decide indexes once the whole list (and thus the covering candidates)
        // is known.
        assignIndexes(rnd, columns);
        return columns;
    }

    /**
     * Next type off the run's deck, or a plain random draw once the deck runs
     * out. Dealing without replacement is what keeps a rare type - CHAR, IPv4,
     * UUID - from sitting out a whole run, taking every filter over it along
     * with it.
     */
    private FuzzColumnType dealType(Rnd rnd) {
        if (typeDeck.size() == 0) {
            typeDeck.addAll(FuzzColumnTypes.shuffledDeck(rnd));
        }
        if (typeDeckCursor < typeDeck.size()) {
            return typeDeck.getQuick(typeDeckCursor++);
        }
        return FuzzColumnTypes.pickRandom(rnd);
    }

    private String buildCreateDdl(String tableName, ObjList<FuzzColumn> columns, String storage) {
        StringSink ddl = new StringSink();
        ddl.put("CREATE TABLE ").put(tableName).put(" (");
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (i > 0) {
                ddl.put(", ");
            }
            FuzzColumn c = columns.getQuick(i);
            ddl.put(c.getName()).put(' ').put(c.getType().getDdl());
            if (c.isIndexed()) {
                c.getIndex().appendDdl(ddl);
            }
        }
        ddl.put(") TIMESTAMP(").put(TS_COLUMN).put(") PARTITION BY DAY ").put(storage);
        return ddl.toString();
    }

    private String buildInsertDml(String tableName, ObjList<FuzzColumn> columns) {
        StringSink dml = new StringSink();
        dml.put("INSERT INTO ").put(tableName).put(" SELECT ");
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (i > 0) {
                dml.put(", ");
            }
            FuzzColumn c = columns.getQuick(i);
            // The ts column uses a sequence instead of the type's rnd_call so
            // rows are monotonically ordered and spread across partitions.
            if (c.getName().equals(TS_COLUMN)) {
                dml.put("timestamp_sequence(to_timestamp('").put(config.getTsStart())
                        .put("', 'yyyy-MM-dd'), ").put(config.getStepMicros()).put("L)");
            } else {
                dml.put(c.getType().getRndCall());
            }
            dml.put(' ').put(c.getName());
        }
        dml.put(" FROM long_sequence(").put(config.getRowsPerTable()).put(')');
        return dml.toString();
    }

    /**
     * Same shape as {@link #buildInsertDml}, but landing INSIDE one day's own existing rows: half a
     * step above the day's start, so every backdated row falls between two rows the day already holds.
     * Half a step and not zero, because a row landing exactly on an existing timestamp would give the
     * table a tied pair, and the order a query returns a tie in is not decided by any storage layer -
     * a cursor reading through a symbol index emits rows grouped by symbol key rather than in physical
     * order, so a tie-sensitive projection such as {@code row_number() OVER (ORDER BY ts DESC)}
     * numbers the pair differently on the indexed primary than on its non-indexed shadow, and the
     * diff-shadow oracle reads that as storage divergence. Equal-timestamp merge order is covered
     * directly instead, by {@code CompositeEqualTimestampOrderTest}.
     */
    private String buildOverlapInsertDml(String tableName, ObjList<FuzzColumn> columns, String day, int rowCount) {
        StringSink dml = new StringSink();
        dml.put("INSERT INTO ").put(tableName).put(" SELECT ");
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (i > 0) {
                dml.put(", ");
            }
            FuzzColumn c = columns.getQuick(i);
            if (c.getName().equals(TS_COLUMN)) {
                dml.put("timestamp_sequence(to_timestamp('").put(day)
                        .put("', 'yyyy-MM-dd') + ").put(config.getStepMicros() / 2).put("L, ")
                        .put(config.getStepMicros()).put("L)");
            } else {
                dml.put(c.getType().getRndCall());
            }
            dml.put(' ').put(c.getName());
        }
        dml.put(" FROM long_sequence(").put(rowCount).put(')');
        return dml.toString();
    }

    private String buildExtraDeleteInsertDml(
            String tableName,
            ObjList<FuzzColumn> columns,
            long tsOffsetMicros,
            long tsStepMicros,
            int rowCount,
            String markerColumn,
            String markerLiteral
    ) {
        StringSink dml = new StringSink();
        dml.put("INSERT INTO ").put(tableName).put(" SELECT ");
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (i > 0) {
                dml.put(", ");
            }
            FuzzColumn c = columns.getQuick(i);
            if (c.getName().equals(TS_COLUMN)) {
                dml.put("timestamp_sequence(to_timestamp('").put(config.getTsStart())
                        .put("', 'yyyy-MM-dd') + ").put(tsOffsetMicros).put("L, ")
                        .put(tsStepMicros).put("L)");
            } else if (c.getName().equals(markerColumn)) {
                dml.put(markerLiteral);
            } else {
                dml.put(c.getType().getRndCall());
            }
            dml.put(' ').put(c.getName());
        }
        dml.put(" FROM long_sequence(").put(rowCount).put(')');
        return dml.toString();
    }

    /**
     * Copies the primary's rows into the Delta shadow as 3 to 8 transactions over shuffled timestamp
     * ranges, so a partition gets several Runs and late rows land in earlier days. When shadow
     * DELETE fuzzing is enabled, also inserts extra rows on quarter-step timestamps (disjoint from
     * the primary's whole-step and half-step timestamps) and deletes them between chunks and at
     * the tail so every query reads through pending DELETEs (over compacted Base rows as well as
     * residual Runs when {@code shadowHooks} compacts first).
     */
    private void copyIntoDeltaShadow(
            Rnd rnd,
            String primaryName,
            String shadowName,
            ObjList<FuzzColumn> shadowColumns,
            SqlExecutor executor,
            Runnable drainWal,
            DeltaShadowHooks shadowHooks
    ) throws SqlException {
        int numRows = config.getRowsPerTable();
        int numChunks = 3 + rnd.nextInt(6);
        // numChunks - 1 distinct cut rows in 1..numRows - 1, then the chunk order is shuffled.
        int[] cuts = new int[numChunks + 1];
        cuts[numChunks] = numRows;
        for (int i = 1; i < numChunks; i++) {
            int cut;
            boolean isUnique;
            do {
                cut = 1 + rnd.nextInt(numRows - 1);
                isUnique = true;
                for (int j = 1; j < i; j++) {
                    isUnique &= cuts[j] != cut;
                }
            } while (!isUnique);
            cuts[i] = cut;
        }
        Arrays.sort(cuts, 1, numChunks);
        int[] order = new int[numChunks];
        for (int i = 0; i < numChunks; i++) {
            order[i] = i;
        }
        for (int i = numChunks - 1; i > 0; i--) {
            int j = rnd.nextInt(i + 1);
            int tmp = order[i];
            order[i] = order[j];
            order[j] = tmp;
        }

        final boolean isDeleteEnabled = config.isShadowDeltaDeleteEnabled();
        final int deleteAfterChunk = isDeleteEnabled ? rnd.nextInt(numChunks - 1) : -1;
        final boolean isCompactBeforeDelete = isDeleteEnabled && shadowHooks != null && rnd.nextBoolean();

        for (int i = 0; i < numChunks; i++) {
            int chunk = order[i];
            // Boundaries sit on row steps; the first and last chunks are open-ended.
            StringSink where = new StringSink();
            where.put(" WHERE ");
            if (chunk > 0) {
                where.put(TS_COLUMN).put(" >= '").put(rowTimestamp(cuts[chunk])).put("' AND ");
            }
            if (chunk < numChunks - 1) {
                where.put(TS_COLUMN).put(" < '").put(rowTimestamp(cuts[chunk + 1])).put('\'');
            } else {
                where.put(TS_COLUMN).put(" >= 0");
            }
            executor.execute("INSERT INTO " + shadowName + " SELECT * FROM " + primaryName + where);
            drainWal.run();

            if (i == deleteAfterChunk) {
                insertAndDeleteShadowExtras(
                        rnd,
                        shadowName,
                        shadowColumns,
                        numRows,
                        config.getStepMicros() / 4,
                        INT_JOIN_KEY_COLUMN,
                        "-1",
                        isCompactBeforeDelete,
                        executor,
                        drainWal,
                        shadowHooks
                );
            }
        }

        if (isDeleteEnabled) {
            // Second pending DELETE after the remaining chunks so post-compaction Run rows are covered too.
            insertAndDeleteShadowExtras(
                    rnd,
                    shadowName,
                    shadowColumns,
                    numRows,
                    3L * (config.getStepMicros() / 4),
                    LONG_JOIN_KEY_COLUMN,
                    "-1L",
                    false,
                    executor,
                    drainWal,
                    shadowHooks
            );
        }
    }

    private void insertAndDeleteShadowExtras(
            Rnd rnd,
            String shadowName,
            ObjList<FuzzColumn> shadowColumns,
            int numRows,
            long quarterOffsetMicros,
            String markerColumn,
            String markerLiteral,
            boolean isCompactBeforeDelete,
            SqlExecutor executor,
            Runnable drainWal,
            DeltaShadowHooks shadowHooks
    ) throws SqlException {
        final int stride = Math.max(1, numRows / (4 + rnd.nextInt(8)));
        final int extraRows = (numRows + stride - 1) / stride;
        final long rowsBefore = shadowHooks != null ? shadowHooks.countRows(shadowName) : -1;
        executor.execute(buildExtraDeleteInsertDml(
                shadowName,
                shadowColumns,
                quarterOffsetMicros,
                (long) stride * config.getStepMicros(),
                extraRows,
                markerColumn,
                markerLiteral
        ));
        drainWal.run();
        if (shadowHooks != null) {
            Assert.assertEquals(
                    "extra shadow rows before DELETE [table=" + shadowName + ']',
                    rowsBefore + extraRows,
                    shadowHooks.countRows(shadowName)
            );
            if (isCompactBeforeDelete) {
                shadowHooks.compact(shadowName);
            }
        }
        executor.execute("DELETE FROM " + shadowName + " WHERE " + markerColumn + " = -1");
        drainWal.run();
        if (shadowHooks != null) {
            Assert.assertEquals(
                    "shadow rows hidden by DELETE [table=" + shadowName + ", expectedRemoved=" + extraRows + ']',
                    rowsBefore,
                    shadowHooks.countRows(shadowName)
            );
        }
    }

    private boolean isIndexedSymbol(Rnd rnd) {
        return rnd.nextDouble() < INDEXED_SYMBOL_CHANCE;
    }

    /**
     * Mirrors a column list -- same names and types -- with indexes drawn
     * independently so the shadow can have a different index shape (kind and
     * covering columns) than the primary.
     */
    private ObjList<FuzzColumn> mirrorColumns(Rnd rnd, ObjList<FuzzColumn> source) {
        ObjList<FuzzColumn> out = new ObjList<>();
        for (int i = 0, n = source.size(); i < n; i++) {
            FuzzColumn c = source.getQuick(i);
            out.add(new FuzzColumn(c.getName(), c.getType()));
        }
        assignIndexes(rnd, out);
        return out;
    }

    /**
     * Picks up to {@link #POSTING_MAX_COVERING_COLUMNS} distinct covering
     * columns for a posting index on {@code indexedColName}. Eligible
     * candidates exclude the indexed column itself, the designated timestamp
     * (the engine auto-appends it), and the two var-width/composite types whose
     * covering support the fuzzer does not verify here (ARRAY and DECIMAL), so
     * table creation never throws. Returns {@code null} when no candidate
     * qualifies.
     */
    private ObjList<String> pickCoveringColumns(Rnd rnd, ObjList<FuzzColumn> columns, String indexedColName) {
        ObjList<String> candidates = new ObjList<>();
        for (int i = 0, n = columns.size(); i < n; i++) {
            FuzzColumn c = columns.getQuick(i);
            if (c.getName().equals(indexedColName) || c.getName().equals(TS_COLUMN)) {
                continue;
            }
            ColumnKind kind = c.getType().getKind();
            if (kind == ColumnKind.ARRAY || kind == ColumnKind.DECIMAL) {
                continue;
            }
            candidates.add(c.getName());
        }
        int size = candidates.size();
        if (size == 0) {
            return null;
        }
        int count = 1 + rnd.nextInt(Math.min(POSTING_MAX_COVERING_COLUMNS, size));
        // Partial Fisher-Yates over candidate indices yields 'count' distinct
        // picks without an INCLUDE duplicate.
        int[] order = new int[size];
        for (int i = 0; i < size; i++) {
            order[i] = i;
        }
        ObjList<String> picked = new ObjList<>();
        for (int i = 0; i < count; i++) {
            int j = i + rnd.nextInt(size - i);
            int tmp = order[i];
            order[i] = order[j];
            order[j] = tmp;
            picked.add(candidates.getQuick(order[i]));
        }
        return picked;
    }

    private FuzzIndex pickIndex(Rnd rnd, ObjList<FuzzColumn> columns, String indexedColName) {
        FuzzIndex.Kind kind = INDEX_KINDS[rnd.nextInt(INDEX_KINDS.length)];
        ObjList<String> covering = null;
        // Covering columns ride only on posting indexes.
        if (kind != FuzzIndex.Kind.BITMAP && rnd.nextDouble() < POSTING_COVERING_CHANCE) {
            covering = pickCoveringColumns(rnd, columns, indexedColName);
        }
        return new FuzzIndex(kind, covering);
    }

    /**
     * Returns the partition list to convert for a {@link ParquetMode#PARTIAL}
     * table (or {@code null} when the coin landed on no partition). The list
     * holds non-active partitions only -- the active partition is skipped by
     * the convert path -- and is rendered as comma-separated quoted ISO dates
     * suitable for {@code CONVERT PARTITION TO PARQUET LIST ...}.
     */
    private String pickPartialPartitionList(Rnd rnd) {
        long totalMicros = config.getStepMicros() * (long) config.getRowsPerTable();
        int numPartitions = (int) (totalMicros / DAY_MICROS) + 1;
        if (numPartitions <= 1) {
            return null;
        }
        LocalDate start = LocalDate.parse(config.getTsStart(), DateTimeFormatter.ISO_LOCAL_DATE);
        StringSink sink = new StringSink();
        int picked = 0;
        for (int i = 0; i < numPartitions - 1; i++) {
            if (rnd.nextDouble() < PARTIAL_PARQUET_PARTITION_CHANCE) {
                if (picked > 0) {
                    sink.put(", ");
                }
                sink.put('\'').put(start.plusDays(i).toString()).put('\'');
                picked++;
            }
        }
        return picked == 0 ? null : sink.toString();
    }

    private ParquetConversion pickParquetConversion(Rnd rnd) {
        ParquetMode mode = pickParquetMode(rnd);
        String partitions = null;
        if (mode == ParquetMode.PARTIAL) {
            partitions = pickPartialPartitionList(rnd);
            if (partitions == null) {
                mode = ParquetMode.NONE;
            }
        }
        return new ParquetConversion(mode, partitions);
    }

    private ParquetMode pickParquetMode(Rnd rnd) {
        return ParquetMode.values()[rnd.nextInt(ParquetMode.values().length)];
    }

    private String rowTimestamp(int row) {
        return LocalDate.parse(config.getTsStart(), DateTimeFormatter.ISO_LOCAL_DATE)
                .atStartOfDay().toInstant(ZoneOffset.UTC)
                .plusMillis(config.getStepMicros() / 1000 * row).toString();
    }

    public interface DeltaShadowHooks {
        void compact(String tableName) throws SqlException;

        long countRows(String tableName) throws SqlException;
    }

    @FunctionalInterface
    public interface SqlExecutor {
        void execute(String sql) throws SqlException;
    }

    @FunctionalInterface
    public interface TableSetup {
        FuzzTable create(String name, ObjList<FuzzColumn> columns) throws Exception;
    }

    public enum ParquetMode {NONE, ALL, PARTIAL}

    private enum ShadowKind {WAL, FRESH_DELTA}

    /**
     * Result of {@link #applyParquetConversion}: the realised {@link ParquetMode}
     * (which can downgrade from {@code PARTIAL} to {@code NONE} when the random
     * draw picks no partitions) and, for {@code PARTIAL}, the comma-separated
     * quoted ISO dates that went into the {@code CONVERT PARTITION TO PARQUET
     * LIST} command. The partition list is included in the schema log so a
     * post-mortem reader can reproduce the exact storage shape from the log
     * alone.
     */
    private record ParquetConversion(ParquetMode mode, String partitions) {
    }
}
