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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.table.ParquetFilterState;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * End-to-end verification of universal single-column Parquet dictionary predicate pushdown (including chained
 * Stage-1 secondary dictionary filters, partial-proof unprojected column discard, zero-I/O PLAIN short-circuit,
 * non-deterministic predicate exclusion, and LAYOUT_DICT propagation) and full 4-layer Hash Join RuntimeFilter
 * pushdown (RG Min/Max + singleton ExactBitset/WordBloom, Parquet Bloom Filters including explicit-IO async reads,
 * Data Page ColumnIndex/OffsetIndex including designated timestamps and read_parquet(), and Dictionary Page RF
 * filtering across all join key types, widenings, and join semantics) across {@code mmap}, {@code io}, and
 * {@code direct_io}.
 */
@RunWith(Parameterized.class)
public class ParquetUniversalDictAndRfPushdownTest extends AbstractCairoTest {
    private static final Pattern PRUNED_PAGES_PATTERN = Pattern.compile("pruned pages (\\d+)/(\\d+)");
    private static final Pattern PRUNED_ROW_GROUPS_PATTERN = Pattern.compile("pruned row groups (\\d+)/(\\d+)");

    private final boolean isDirect;
    private final String readMode;

    public ParquetUniversalDictAndRfPushdownTest(String readMode, boolean isDirect) {
        this.readMode = readMode;
        this.isDirect = isDirect;
    }

    @Parameterized.Parameters(name = "mode={0},direct={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {"mmap", false},
                {"io", false},
                {"io", true},
        });
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : readMode);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2_048);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
    }

    @Test
    public void testObjective1SecondaryStage1DictPushdownAndPartialProofDiscard() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE udict_s1 (
                                id LONG,
                                k INT PARQUET(PLAIN),
                                a INT PARQUET(PLAIN),
                                b INT PARQUET(PLAIN),
                                sym SYMBOL,
                                url VARCHAR PARQUET(RLE_DICTIONARY),
                                plain_url VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY),
                                pad VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO udict_s1
                            SELECT
                                x,
                                (x % 50)::INT,
                                (x % 100)::INT,
                                ((x * 7) % 100)::INT,
                                CASE WHEN x % 11 = 0 THEN NULL ELSE ('s_' || (x % 8))::SYMBOL END,
                                CASE
                                    WHEN x % 19 = 0 THEN NULL
                                    WHEN x % 97 = 0 THEN 'https://host_7/needle/path'
                                    WHEN x % 101 = 0 THEN 'https://caf\u00e9_' || (x % 3) || '/needle'
                                    ELSE 'https://host_' || (x % 12) || '/other_' || (x % 4)
                                END::VARCHAR,
                                ('plain_row_' || x || CASE WHEN x % 23 = 0 THEN '_needle' ELSE '_other' END)::VARCHAR,
                                rpad('payload_' || x, 96, '.'),
                                timestamp_sequence('2024-03-01', 1_000_000L)
                            FROM long_sequence(16_000)""",
                    context
            );
            final String pqFile = "udict_s1_" + readMode + "_" + isDirect + ".parquet";
            exportTableToParquet(engine, "udict_s1", pqFile, 2_000, 2_048);

            engine.execute("INSERT INTO udict_s1 (id, k, a, b, sym, url, plain_url, pad, ts) VALUES (999_999, 99, 0, 0, NULL, NULL, NULL, 'tail', '2024-03-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE udict_s1 CONVERT PARTITION TO PARQUET LIST '2024-03-01'", context);
            engine.execute(
                    """
                            CREATE TABLE udict_dim AS (
                                SELECT (x - 1)::INT k, ('lbl_' || x)::VARCHAR lbl FROM long_sequence(10)
                            )""",
                    context
            );

            for (String src : new String[]{"udict_s1", "read_parquet('" + pqFile + "')"}) {
                // A. Chained Stage-1 dict pushdown after Stage-0 fixed filter (lateFilterSplit)
                final String chainedCount = "SELECT count() c FROM " + src + " WHERE k < 25 AND url LIKE '%needle%'";
                assertBatchMatchesLegacy(chainedCount, chainedCount, compiler, context);
                final PlanAnalysis chainedCountEv = runWithEvidence(chainedCount, compiler, context);
                Assert.assertTrue("expected dict dropped rows for " + chainedCount,
                        chainedCountEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);

                final String chainedSelect = "SELECT count() c, sum(id) s, sum(length(pad)) lp FROM " + src
                        + " WHERE k < 25 AND url LIKE '%needle%'";
                assertBatchMatchesLegacy(chainedSelect, chainedSelect, compiler, context);
                final PlanAnalysis chainedDictOn = runWithEvidence(chainedSelect, compiler, context);
                final PlanAnalysis chainedDictOff = runWithEvidenceDictDisabled(engine, chainedSelect, compiler, context);
                Assert.assertTrue("chained Stage-1 dict must drop rows on " + src,
                        chainedDictOn.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);
                Assert.assertTrue("chained Stage-1 dict must reduce decompressed pages on " + src
                                + " [on=" + chainedDictOn.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                + ", off=" + chainedDictOff.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) + ']',
                        chainedDictOn.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                < chainedDictOff.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));

                // B. Stage-0 Hash Join RuntimeFilter + Stage-1 static WHERE url LIKE '%needle%'
                final String rfAndWhere = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.pad, d.lbl"
                        + " FROM " + src + " f JOIN udict_dim d ON f.k = d.k"
                        + " WHERE f.url LIKE '%needle%'";
                assertBatchMatchesLegacyBothParallelism(rfAndWhere, stripRfHint(rfAndWhere), compiler, context);
                final PlanAnalysis rfWhereEv = runWithEvidence(rfAndWhere, compiler, context);
                Assert.assertTrue("Stage-1 static dict filter must drop rows after Stage-0 RF on " + src,
                        rfWhereEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);

                // C. Partial-proof unprojected column discard (url proven & discarded while a + b > 120 stays unproven)
                final String partialProof = "SELECT count() c, sum(id) s FROM " + src
                        + " WHERE url LIKE '%needle%' AND (a + b) > 120";
                assertBatchMatchesLegacy(partialProof, partialProof, compiler, context);
                final PlanAnalysis partialOn = runWithEvidence(partialProof, compiler, context);
                final PlanAnalysis partialOff = runWithEvidenceDictDisabled(engine, partialProof, compiler, context);
                Assert.assertTrue("partial proof must drop rows on " + src,
                        partialOn.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);
                Assert.assertTrue("partial proof must avoid decoding discarded url column on " + src
                                + " [on=" + partialOn.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                + ", off=" + partialOff.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) + ']',
                        partialOn.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES)
                                < partialOff.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));

                // D. SYMBOL IS NOT NULL / IS NULL must NOT block subsequent testable dict conjunct
                final String symNotNullAndUrl = "SELECT count() c, sum(id) s FROM " + src
                        + " WHERE sym IS NOT NULL AND url LIKE '%needle%'";
                assertBatchMatchesLegacy(symNotNullAndUrl, symNotNullAndUrl, compiler, context);
                final PlanAnalysis symEv = runWithEvidence(symNotNullAndUrl, compiler, context);
                Assert.assertTrue("SYMBOL IS NOT NULL must not block url dict pushdown on " + src,
                        symEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);

                final String symNullAndUrl = "SELECT count() c, sum(id) s FROM " + src
                        + " WHERE sym IS NULL AND url LIKE '%needle%'";
                assertBatchMatchesLegacy(symNullAndUrl, symNullAndUrl, compiler, context);

                // E. PLAIN-only column: LIKE '%needle%' uses page-level SIMD text prefiltering while non-pattern
                // predicates take the zero-I/O PLAIN short-circuit (has_dictionary == false).
                final String plainLike = "SELECT count() c, sum(id) s FROM " + src + " WHERE plain_url LIKE '%needle%'";
                assertBatchMatchesLegacy(plainLike, plainLike, compiler, context);
                final PlanAnalysis plainLikeEv = runWithEvidence(plainLike, compiler, context);
                Assert.assertTrue("PLAIN-only LIKE must drop rows via page-level text prefilter on " + src,
                        plainLikeEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);

                final String plainNeq = "SELECT count() c, sum(id) s FROM " + src + " WHERE plain_url <> 'plain_row_1_other'";
                assertBatchMatchesLegacy(plainNeq, plainNeq, compiler, context);
                final PlanAnalysis plainNeqEv = runWithEvidence(plainNeq, compiler, context);
                Assert.assertEquals("PLAIN-only non-pattern predicate must not read dictionary pages on " + src,
                        0L, plainNeqEv.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
                Assert.assertEquals("PLAIN-only non-pattern predicate must not drop rows in dictionary filter on " + src,
                        0L, plainNeqEv.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS));
                Assert.assertTrue("PLAIN-only non-pattern predicate must fall through to normal page decode on " + src,
                        plainNeqEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) > 0);

                // F. LAYOUT_DICT propagation on driver-filtered VARCHAR
                final String groupFiltered = "SELECT url, count() c FROM " + src + " WHERE url LIKE '%host_%' GROUP BY url";
                assertBatchMatchesLegacy(groupFiltered, groupFiltered, compiler, context);
                final PlanAnalysis dictLayoutEv = runWithEvidence(groupFiltered, compiler, context);
                Assert.assertTrue("LAYOUT_DICT must stay active on filtered VARCHAR GROUP BY on " + src,
                        dictLayoutEv.getMetric(PlanAnalysis.Metric.DICT_ENCODED_COLUMNS) > 0);
            }
        });
    }

    @Test
    public void testObjective1UniversalStringAndScalarDictPredicates() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE udict_all (
                                id LONG,
                                url VARCHAR PARQUET(RLE_DICTIONARY),
                                txt STRING PARQUET(RLE_DICTIONARY),
                                i INT PARQUET(RLE_DICTIONARY),
                                l LONG PARQUET(RLE_DICTIONARY),
                                s SHORT PARQUET(RLE_DICTIONARY),
                                b BYTE PARQUET(RLE_DICTIONARY),
                                d DOUBLE PARQUET(RLE_DICTIONARY),
                                f FLOAT PARQUET(RLE_DICTIONARY),
                                dt DATE PARQUET(RLE_DICTIONARY),
                                ts_col TIMESTAMP PARQUET(RLE_DICTIONARY),
                                tns TIMESTAMP_NS PARQUET(RLE_DICTIONARY),
                                u UUID PARQUET(RLE_DICTIONARY),
                                ip IPv4 PARQUET(RLE_DICTIONARY),
                                dec DECIMAL(18, 2) PARQUET(RLE_DICTIONARY),
                                geo GEOHASH(6c) PARQUET(RLE_DICTIONARY),
                                ch CHAR PARQUET(RLE_DICTIONARY),
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO udict_all
                            SELECT
                                x,
                                CASE x % 10
                                    WHEN 0 THEN NULL
                                    WHEN 1 THEN ''
                                    WHEN 2 THEN 'https://host_2/target'
                                    WHEN 3 THEN 'https://host_3/needle/tail'
                                    WHEN 4 THEN 'https://CAF\u00c9/needle'
                                    WHEN 5 THEN 'https://music_\uD834\uDD1E/target'
                                    ELSE 'https://host_' || (x % 10) || '/other'
                                END::VARCHAR,
                                CASE x % 10
                                    WHEN 0 THEN NULL
                                    WHEN 1 THEN ''
                                    WHEN 2 THEN 'alpha_needle_omega'
                                    ELSE 'plain_' || (x % 10)
                                END,
                                CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10) - 5)::INT END,
                                CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10) - 5)::LONG END,
                                ((x % 10) - 5)::SHORT,
                                ((x % 10) - 5)::BYTE,
                                CASE x % 10
                                    WHEN 0 THEN NULL
                                    WHEN 1 THEN -0.0
                                    WHEN 2 THEN 0.0
                                    WHEN 3 THEN cast('Infinity' AS DOUBLE)
                                    WHEN 4 THEN cast('-Infinity' AS DOUBLE)
                                    ELSE (x % 10) * 1.5
                                END,
                                CASE x % 10
                                    WHEN 0 THEN NULL
                                    WHEN 1 THEN (-0.0)::FLOAT
                                    ELSE ((x % 10) * 0.5)::FLOAT
                                END,
                                CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10 - 5) * 86_400_000L)::DATE END,
                                CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10 - 5) * 86_400_000_000L)::TIMESTAMP END,
                                CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10 - 5) * 86_400_000_000L)::TIMESTAMP::TIMESTAMP_NS END,
                                CASE WHEN x % 10 = 0 THEN NULL ELSE to_uuid(x % 10, 1) END,
                                CASE x % 10
                                    WHEN 0 THEN NULL
                                    WHEN 1 THEN '127.255.255.255'::IPv4
                                    WHEN 2 THEN '128.0.0.1'::IPv4
                                    ELSE ('192.168.0.' || (x % 10))::IPv4
                                END,
                                CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10) - 3)::DECIMAL(18, 2) END,
                                CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10)::GEOHASH(6c) END,
                                CASE x % 10 WHEN 0 THEN NULL WHEN 1 THEN 'A' WHEN 2 THEN 'B' WHEN 3 THEN 'C' WHEN 4 THEN 'D' WHEN 5 THEN 'E' WHEN 6 THEN 'F' WHEN 7 THEN 'G' WHEN 8 THEN 'H' ELSE 'I' END,
                                timestamp_sequence('2024-02-01', 1_000_000L)
                            FROM long_sequence(12_000)""",
                    context
            );
            final String pqFile = "udict_all_" + readMode + "_" + isDirect + ".parquet";
            exportTableToParquet(engine, "udict_all", pqFile, 2_000, 2_048);
            engine.execute("INSERT INTO udict_all (id, ts) VALUES (999_999, '2024-02-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE udict_all CONVERT PARTITION TO PARQUET LIST '2024-02-01'", context);

            final String[] predicates = {
                    // String / VARCHAR predicates
                    "url LIKE '%needle%'",
                    "url LIKE 'https://host_2%'",
                    "url LIKE '%/target'",
                    "url ILIKE '%caf\u00e9%'",
                    "url ~ '^https://host_[23]/.*'",
                    "starts_with(url, 'https://host_2')",
                    "right(url, 7) = '/target'",
                    "strpos(url, 'needle') > 0",
                    "length(url) > 21",
                    "lower(url) = 'https://host_2/target'",
                    "url != 'https://host_6/other'",
                    "url IN ('https://host_2/target', '')",
                    "url NOT IN ('https://host_6/other', 'https://host_7/other')",
                    "url IS NULL",
                    "url IS NOT NULL",
                    "(url LIKE '%target%' OR url = '') AND url NOT LIKE '%music%'",
                    "NOT (url LIKE '%other%')",
                    "txt LIKE '%needle%'",
                    // Numeric / temporal / UUID / IPv4 / DECIMAL / GEOHASH / CHAR predicates
                    "i < 0",
                    "i >= 2",
                    "i BETWEEN -2 AND 2",
                    "i != 1",
                    "i IN (-4, 0, 3)",
                    "i * 2 + 1 > 5",
                    "i::LONG = 3L",
                    "l BETWEEN -1 AND 2",
                    "s > 0",
                    "b < 0",
                    "d = 0.0",
                    "d IS NULL",
                    "d > 5.0",
                    "f = 0.0",
                    "dt >= '1970-01-02'",
                    "ts_col < '1970-01-01'",
                    "tns >= '1970-01-01'",
                    "u = to_uuid(3, 1)",
                    "ip >= '128.0.0.1'::IPv4",
                    "dec >= 2.00m",
                    "geo = 3::GEOHASH(6c)",
                    "ch = 'D'"
            };

            for (String src : new String[]{"udict_all", "read_parquet('" + pqFile + "')"}) {
                for (String pred : predicates) {
                    final String sql = "SELECT count() c, sum(id) s FROM " + src + " WHERE " + pred;
                    assertBatchMatchesLegacy(sql, sql, compiler, context);
                    final PlanAnalysis ev = runWithEvidence(sql, compiler, context);
                    Assert.assertTrue(
                            "expected dictionary pushdown dropped rows > 0 for [" + sql + "], got "
                                    + ev.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS),
                            ev.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0
                    );
                    Assert.assertTrue(
                            "expected decided morsels > 0 for [" + sql + "], got "
                                    + ev.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS),
                            ev.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0
                    );
                }
            }
        });
    }

    @Test
    public void testObjective1VolatileMixedRgsAndNullSemantics() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // Partition 1: RLE_DICTIONARY with NO nulls in d/f/ch (tests _pm has_no_nulls proof for FLOAT/DOUBLE/CHAR)
            // Partition 2: PLAIN encoding (mixed dict + PLAIN across partitions)
            // Partition 3: all-NULL values
            engine.execute(
                    """
                            CREATE TABLE udict_mixed (
                                id LONG,
                                url VARCHAR PARQUET(RLE_DICTIONARY),
                                d DOUBLE PARQUET(RLE_DICTIONARY),
                                f FLOAT PARQUET(RLE_DICTIONARY),
                                ch CHAR PARQUET(RLE_DICTIONARY),
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO udict_mixed
                            SELECT
                                x,
                                ('https://p1/' || (x % 5))::VARCHAR,
                                ((x % 5) * 1.25),
                                ((x % 5) * 0.5)::FLOAT,
                                CASE x % 5 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' WHEN 3 THEN 'D' ELSE 'E' END,
                                timestamp_sequence('2024-04-01', 1_000_000L)
                            FROM long_sequence(4_000)""",
                    context
            );
            engine.execute("ALTER TABLE udict_mixed ALTER COLUMN url SET PARQUET(DELTA_LENGTH_BYTE_ARRAY)", context);
            engine.execute("ALTER TABLE udict_mixed ALTER COLUMN d SET PARQUET(PLAIN)", context);
            engine.execute(
                    """
                            INSERT INTO udict_mixed
                            SELECT
                                4_000 + x,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE ('https://p2/' || (x % 5))::VARCHAR END,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE ((x % 5) * 1.25) END,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE ((x % 5) * 0.5)::FLOAT END,
                                CASE WHEN x % 7 = 0 THEN NULL ELSE CASE x % 5 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' WHEN 3 THEN 'D' ELSE 'E' END END,
                                timestamp_sequence('2024-04-02', 1_000_000L)
                            FROM long_sequence(4_000)""",
                    context
            );
            engine.execute("ALTER TABLE udict_mixed CONVERT PARTITION TO PARQUET LIST '2024-04-01'", context);

            engine.execute("ALTER TABLE udict_mixed ALTER COLUMN url SET PARQUET(RLE_DICTIONARY)", context);
            engine.execute("ALTER TABLE udict_mixed ALTER COLUMN d SET PARQUET(RLE_DICTIONARY)", context);
            engine.execute(
                    """
                            INSERT INTO udict_mixed
                            SELECT
                                8_000 + x,
                                NULL::VARCHAR,
                                NULL::DOUBLE,
                                NULL::FLOAT,
                                NULL::CHAR,
                                timestamp_sequence('2024-04-03', 1_000_000L)
                            FROM long_sequence(4_000)""",
                    context
            );
            engine.execute("INSERT INTO udict_mixed (id, ts) VALUES (999_999, '2024-04-04T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE udict_mixed CONVERT PARTITION TO PARQUET LIST '2024-04-02'", context);
            engine.execute("ALTER TABLE udict_mixed CONVERT PARTITION TO PARQUET LIST '2024-04-03'", context);

            // Exact SQL 3VL semantics across non-null dict + nullable PLAIN + all-NULL partitions
            for (String pred : new String[]{
                    "d IS NULL",
                    "d IS NOT NULL",
                    "f IS NULL",
                    "ch IS NULL",
                    "url IS NULL",
                    "url LIKE '%/2'",
                    "NOT (url LIKE '%/2')",
                    "d != 2.5"
            }) {
                final String sql = "SELECT count() c, sum(id) s FROM udict_mixed WHERE " + pred;
                assertBatchMatchesLegacy(sql, sql, compiler, context);
            }

            // Volatile / non-deterministic functions MUST NOT be placed in the dictionary filter!
            final String volatileSql = "SELECT count() c FROM udict_mixed WHERE rnd_int(0, 100, 0) < 50 AND url LIKE '%/2'";
            final String volatilePlan = explain("EXPLAIN " + volatileSql, QueryEngine.BATCH, compiler, context);
            Assert.assertFalse("volatile rnd_int must never appear in dictionary filter:\n" + volatilePlan,
                    volatilePlan.contains("dictionary filter:") && volatilePlan.substring(volatilePlan.indexOf("dictionary filter:")).split("\n")[0].contains("rnd_int"));

            final String volatileOrSql = "SELECT count() c FROM udict_mixed WHERE url = 'https://p1/0' OR systimestamp() > 0";
            final String volatileOrPlan = explain("EXPLAIN " + volatileOrSql, QueryEngine.BATCH, compiler, context);
            Assert.assertFalse("disjunct containing systimestamp() must not appear in dictionary filter:\n" + volatileOrPlan,
                    volatileOrPlan.contains("dictionary filter:"));
            // Verify systimestamp() > 0 returns all 12,001 rows (12,000 + 1 tail row)
            TestUtils.assertEquals("c\n12001\n", rows(volatileOrSql, QueryEngine.BATCH, compiler, context));
        });
    }

    @Test
    public void testObjective2RuntimeFilterBloomSingletonRgAndPageIndexOnTableAndReadParquet() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // 1. Singleton RG (rg_min == rg_max) ExactBitset/WordBloom pruning with > 64 build keys
            //    12 RGs of 2,000 rows each where RG g has constant k_const = g * 1_000L.
            //    Build side has 80 keys (> 64 exact_values cap): 0, 11_000, and 78 misses 501..578.
            //    Only RG 0 and RG 11 match -> RGs 1..10 MUST be pruned!
            engine.execute(
                    """
                            CREATE TABLE rf_sing_fact (
                                id LONG,
                                k_const LONG,
                                pad VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_sing_fact
                            SELECT
                                x,
                                ((x - 1) / 2_000) * 1_000L,
                                rpad('p_' || x, 64, '.'),
                                timestamp_sequence('2024-05-01', 1_000_000L)
                            FROM long_sequence(24_000)""",
                    context
            );
            final String singFile = "rf_sing_" + readMode + "_" + isDirect + ".parquet";
            exportTableToParquet(engine, "rf_sing_fact", singFile, 2_000, 4_096);
            engine.execute("INSERT INTO rf_sing_fact VALUES (999_999, 999_999L, 'tail', '2024-05-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_sing_fact CONVERT PARTITION TO PARQUET LIST '2024-05-01'", context);

            engine.execute(
                    """
                            CREATE TABLE rf_sing_dim AS (
                                SELECT
                                    x did,
                                    CASE
                                        WHEN x = 1 THEN 0L
                                        WHEN x = 2 THEN 11_000L
                                        ELSE 500L + x
                                    END k
                                FROM long_sequence(80)
                            )""",
                    context
            );

            for (String src : new String[]{"rf_sing_fact", "read_parquet('" + singFile + "')"}) {
                final String singSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM " + src + " f JOIN rf_sing_dim d ON f.k_const = d.k";
                assertBatchMatchesLegacyBothParallelism(singSql, stripRfHint(singSql), compiler, context);
                final String analyze = explain("EXPLAIN ANALYZE " + singSql, QueryEngine.BATCH, compiler, context);
                assertPrunedRatioAtLeast(PRUNED_ROW_GROUPS_PATTERN, analyze, 10, "singleton RG >64 keys on " + src);
            }

            // 2. Parquet Bloom Filter pruning on BOTH FORMAT PARQUET (_pm) AND read_parquet()
            //    (including large padding so Bloom filters sit outside cachedTail in io/direct_io -> async submitBloom!)
            engine.execute(
                    """
                            CREATE TABLE rf_bloom_fact (
                                id LONG,
                                k_bloom LONG PARQUET(BLOOM_FILTER),
                                v_bloom VARCHAR PARQUET(BLOOM_FILTER),
                                pad VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_bloom_fact
                            SELECT
                                x,
                                CASE
                                    WHEN (x - 1) % 2_000 = 0 THEN 0L
                                    WHEN (x - 1) % 2_000 = 1 THEN 1_000_000L
                                    ELSE ((x - 1) / 2_000) * 50_000L + 1_000L + ((x * 2654435761L) % 20_000L)
                                END,
                                CASE
                                    WHEN (x - 1) % 2_000 = 0 THEN 'aaa_min'
                                    WHEN (x - 1) % 2_000 = 1 THEN 'zzz_max'
                                    ELSE 'rg_' || ((x - 1) / 2_000) || '_key_' || (x % 500)
                                END::VARCHAR,
                                rpad('pad_bloom_' || x, 128, 'x'),
                                timestamp_sequence('2024-05-02', 1_000_000L)
                            FROM long_sequence(20_000)""",
                    context
            );
            final String bloomFile = "rf_bloom_" + readMode + "_" + isDirect + ".parquet";
            exportTableToParquet(engine, "rf_bloom_fact", bloomFile, 2_000, 4_096, 1, 2);
            engine.execute("INSERT INTO rf_bloom_fact VALUES (999_999, 999_999L, 'tail', 'tail', '2024-05-03T00:00:00.000000Z')", context);
            engine.execute(
                    "ALTER TABLE rf_bloom_fact CONVERT PARTITION TO PARQUET LIST '2024-05-02' WITH (bloom_filter_columns = 'k_bloom,v_bloom')",
                    context
            );

            engine.execute(
                    """
                            CREATE TABLE rf_bloom_dim_long AS (
                                SELECT 1L did, k_bloom k FROM rf_bloom_fact WHERE id IN (14_010, 14_020, 14_030)
                            )""",
                    context
            );
            engine.execute(
                    """
                            CREATE TABLE rf_bloom_dim_str AS (
                                SELECT 1L did, v_bloom v FROM rf_bloom_fact WHERE id IN (14_010, 14_020, 14_030)
                            )""",
                    context
            );

            for (String src : new String[]{"rf_bloom_fact", "read_parquet('" + bloomFile + "')"}) {
                final String longBloomSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM " + src + " f JOIN rf_bloom_dim_long d ON f.k_bloom = d.k";
                assertBatchMatchesLegacyBothParallelism(longBloomSql, stripRfHint(longBloomSql), compiler, context);
                final String longAnalyze = explain("EXPLAIN ANALYZE " + longBloomSql, QueryEngine.BATCH, compiler, context);
                assertPrunedRatioAtLeast(PRUNED_ROW_GROUPS_PATTERN, longAnalyze, 7, "LONG Bloom RG pruning on " + src);

                final String strBloomSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM " + src + " f JOIN rf_bloom_dim_str d ON f.v_bloom = d.v";
                assertBatchMatchesLegacyBothParallelism(strBloomSql, stripRfHint(strBloomSql), compiler, context);
                final String strAnalyze = explain("EXPLAIN ANALYZE " + strBloomSql, QueryEngine.BATCH, compiler, context);
                assertPrunedRatioAtLeast(PRUNED_ROW_GROUPS_PATTERN, strAnalyze, 7, "VARCHAR Bloom RG pruning on " + src);
            }

            // 3. Data Page (ColumnIndex/OffsetIndex) Min/Max + constant-page pruning on read_parquet()
            //    AND designated timestamp column PageIndex pruning on FORMAT PARQUET!
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 2_048);
            engine.execute(
                    """
                            CREATE TABLE rf_pi_src (
                                id LONG,
                                k_mono LONG,
                                k_step LONG PARQUET(PLAIN),
                                pad VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_pi_src
                            SELECT
                                x,
                                x,
                                ((x - 1) / 500) * 1_000L,
                                rpad('pi_' || x, 64, '.'),
                                ('2024-05-03'::TIMESTAMP + x * 1_000_000L + ((x * 7_919L) % 500_000L))::TIMESTAMP
                            FROM long_sequence(20_000)""",
                    context
            );
            final String piFile = "rf_pi_" + readMode + "_" + isDirect + ".parquet";
            exportTableToParquet(engine, "rf_pi_src", piFile, 100_000, 2_048);
            engine.execute("INSERT INTO rf_pi_src VALUES (999_999, 999_999L, 999_999L, 'tail', '2024-05-04T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_pi_src CONVERT PARTITION TO PARQUET LIST '2024-05-03'", context);

            engine.execute("CREATE TABLE rf_pi_d_mono AS (SELECT x did, (10_000L + x) k FROM long_sequence(40))", context);
            engine.execute(
                    """
                            CREATE TABLE rf_pi_d_const AS (
                                SELECT x did,
                                       CASE WHEN x = 1 THEN 0L WHEN x = 2 THEN 39_000L ELSE 500L + x END k
                                FROM long_sequence(80)
                            )""",
                    context
            );
            // Two disjoint timestamps at opposite ends of the day force timestamp binary search to span
            // the full 20,000-row RG so designated-timestamp ColumnIndex PageIndex pruning prunes interior pages!
            engine.execute(
                    """
                            CREATE TABLE rf_pi_d_ts AS (
                                SELECT id did, ts FROM rf_pi_src WHERE id IN (10, 19_990)
                            )""",
                    context
            );

            // read_parquet() range + constant-page PageIndex pruning
            final String rpMonoSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, d.did"
                    + " FROM read_parquet('" + piFile + "') p JOIN rf_pi_d_mono d ON p.k_mono = d.k";
            assertBatchMatchesLegacyBothParallelism(rpMonoSql, stripRfHint(rpMonoSql), compiler, context);
            assertPrunedRatioAtLeast(PRUNED_PAGES_PATTERN,
                    explain("EXPLAIN ANALYZE " + rpMonoSql, QueryEngine.BATCH, compiler, context),
                    1, "read_parquet PageIndex range pruning");

            final String rpConstSql = "SELECT /*+ leading(p d) runtime_filter */ p.id, p.pad, d.did"
                    + " FROM read_parquet('" + piFile + "') p JOIN rf_pi_d_const d ON p.k_step = d.k";
            assertBatchMatchesLegacyBothParallelism(rpConstSql, stripRfHint(rpConstSql), compiler, context);
            assertPrunedRatioAtLeast(PRUNED_PAGES_PATTERN,
                    explain("EXPLAIN ANALYZE " + rpConstSql, QueryEngine.BATCH, compiler, context),
                    1, "read_parquet PageIndex constant-page pruning");

            // Designated timestamp join key PageIndex pruning on FORMAT PARQUET table
            final String tsSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, f.pad, d.did"
                    + " FROM rf_pi_src f JOIN rf_pi_d_ts d ON f.ts = d.ts";
            assertBatchMatchesLegacyBothParallelism(tsSql, stripRfHint(tsSql), compiler, context);
            assertPrunedRatioAtLeast(PRUNED_PAGES_PATTERN,
                    explain("EXPLAIN ANALYZE " + tsSql, QueryEngine.BATCH, compiler, context),
                    1, "designated timestamp PageIndex pruning");
        });
    }

    @Test
    public void testObjective2RuntimeFilterAllTypesWideningJoinsAndEdgeCases() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    """
                            CREATE TABLE rf_types_fact (
                                id LONG,
                                by BYTE PARQUET(RLE_DICTIONARY),
                                sh SHORT PARQUET(RLE_DICTIONARY),
                                i INT PARQUET(RLE_DICTIONARY),
                                l LONG PARQUET(RLE_DICTIONARY),
                                fl FLOAT PARQUET(RLE_DICTIONARY),
                                db DOUBLE PARQUET(RLE_DICTIONARY),
                                bo BOOLEAN,
                                dt DATE PARQUET(RLE_DICTIONARY),
                                ts_col TIMESTAMP PARQUET(RLE_DICTIONARY),
                                tns TIMESTAMP_NS PARQUET(RLE_DICTIONARY),
                                v VARCHAR PARQUET(RLE_DICTIONARY),
                                s STRING PARQUET(RLE_DICTIONARY),
                                sym SYMBOL,
                                u UUID PARQUET(RLE_DICTIONARY),
                                ip IPv4 PARQUET(RLE_DICTIONARY),
                                dec DECIMAL(18, 2) PARQUET(RLE_DICTIONARY),
                                geo GEOHASH(6c) PARQUET(RLE_DICTIONARY),
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            // 6 RGs of 2,000 rows: RG 0 is all-NULL keys (except non-nullable BYTE/SHORT/BOOLEAN), RGs 1..5 have disjoint ranges
            engine.execute(
                    """
                            INSERT INTO rf_types_fact
                            SELECT
                                x,
                                (((x - 1) / 2_000) * 10 + (x % 5))::BYTE,
                                (((x - 1) / 2_000) * 100 + (x % 10))::SHORT,
                                CASE WHEN x <= 2_000 THEN NULL ELSE (((x - 1) / 2_000) * 1_000 + (x % 20))::INT END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE (((x - 1) / 2_000) * 1_000L + (x % 20)) END,
                                CASE
                                    WHEN x <= 2_000 THEN NULL
                                    WHEN x = 2_001 THEN (-0.0)::FLOAT
                                    ELSE ((((x - 1) / 2_000) * 100) + (x % 10))::FLOAT
                                END,
                                CASE
                                    WHEN x <= 2_000 THEN NULL
                                    WHEN x = 2_001 THEN -0.0
                                    ELSE ((((x - 1) / 2_000) * 100.0) + (x % 10))
                                END,
                                ((x - 1) / 2_000) >= 4,
                                CASE WHEN x <= 2_000 THEN NULL ELSE ((((x - 1) / 2_000) * 10 + (x % 5)) * 86_400_000L)::DATE END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE ((((x - 1) / 2_000) * 10 + (x % 5)) * 86_400_000_000L)::TIMESTAMP END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE ((((x - 1) / 2_000) * 10 + (x % 5)) * 86_400_000_000L)::TIMESTAMP::TIMESTAMP_NS END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE ('rg' || ((x - 1) / 2_000) || '_k' || (x % 10))::VARCHAR END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE ('rg' || ((x - 1) / 2_000) || '_k' || (x % 10)) END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE ('rg' || ((x - 1) / 2_000) || '_k' || (x % 10))::SYMBOL END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE to_uuid((x - 1) / 2_000, x % 10) END,
                                CASE
                                    WHEN x <= 2_000 THEN NULL
                                    WHEN (x - 1) / 2_000 = 1 THEN '127.255.255.255'::IPv4
                                    WHEN (x - 1) / 2_000 = 2 THEN '128.0.0.1'::IPv4
                                    ELSE ('192.168.' || ((x - 1) / 2_000) || '.' || (x % 10))::IPv4
                                END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE (((x - 1) / 2_000) * 100 + (x % 10))::DECIMAL(18, 2) END,
                                CASE WHEN x <= 2_000 THEN NULL ELSE (((x - 1) / 2_000) * 10 + (x % 5))::GEOHASH(6c) END,
                                timestamp_sequence('2024-06-01', 1_000_000L)
                            FROM long_sequence(12_000)""",
                    context
            );
            final String typesFile = "rf_types_" + readMode + "_" + isDirect + ".parquet";
            exportTableToParquet(engine, "rf_types_fact", typesFile, 2_000, 4_096);
            engine.execute("INSERT INTO rf_types_fact (id, ts) VALUES (999_999, '2024-06-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE rf_types_fact CONVERT PARTITION TO PARQUET LIST '2024-06-01'", context);

            // Dimension picking keys from RG 4 (and 0.0 for FLOAT/DOUBLE to verify -0.0 == 0.0!)
            engine.execute(
                    """
                            CREATE TABLE rf_types_dim (
                                did INT,
                                by BYTE,
                                sh SHORT,
                                i INT,
                                l LONG,
                                fl FLOAT,
                                db DOUBLE,
                                bo BOOLEAN,
                                dt DATE,
                                ts_col TIMESTAMP,
                                tns TIMESTAMP_NS,
                                v VARCHAR,
                                s STRING,
                                sym SYMBOL,
                                u UUID,
                                ip IPv4,
                                dec DECIMAL(18, 2),
                                geo GEOHASH(6c)
                            )""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO rf_types_dim
                            SELECT
                                1::INT,
                                42::BYTE,
                                402::SHORT,
                                4_002::INT,
                                4_002L,
                                0.0::FLOAT,
                                0.0,
                                true,
                                (42 * 86_400_000L)::DATE,
                                (42 * 86_400_000_000L)::TIMESTAMP,
                                (42 * 86_400_000_000L)::TIMESTAMP::TIMESTAMP_NS,
                                'rg4_k2'::VARCHAR,
                                'rg4_k2',
                                'rg4_k2'::SYMBOL,
                                to_uuid(4, 2),
                                '192.168.4.2'::IPv4,
                                402.00m::DECIMAL(18, 2),
                                42::GEOHASH(6c)
                            FROM long_sequence(1)""",
                    context
            );
            engine.execute("CREATE TABLE rf_types_empty (i INT, l LONG, v VARCHAR)", context);

            final String[] keyPairs = {
                    "f.by = d.by",
                    "f.sh = d.sh",
                    "f.i = d.i",
                    "f.l = d.l",
                    "f.fl = d.fl",
                    "f.db = d.db",
                    "f.bo = d.bo",
                    "f.dt = d.dt",
                    "f.ts_col = d.ts_col",
                    "f.tns = d.tns",
                    "f.v = d.v",
                    "f.s = d.s",
                    "f.sym = d.sym",
                    "f.u = d.u",
                    "f.ip = d.ip",
                    "f.dec = d.dec",
                    "f.geo = d.geo",
                    // Cross-type joins supported natively in QuestDB (TIMESTAMP <-> TIMESTAMP_NS, SYMBOL <-> VARCHAR/STRING)
                    "f.ts_col = d.tns",
                    "f.tns = d.ts_col",
                    "f.sym = d.v",
                    "f.sym = d.s",
                    "f.v = d.s"
            };

            for (String src : new String[]{"rf_types_fact", "read_parquet('" + typesFile + "')"}) {
                for (String cond : keyPairs) {
                    final String sql = "SELECT /*+ leading(f d) runtime_filter */ count() c, sum(f.id) s"
                            + " FROM " + src + " f JOIN rf_types_dim d ON " + cond;
                    assertBatchMatchesLegacy(sql, stripRfHint(sql), compiler, context);
                }

                // Empty build side -> 0 rows immediately, all RGs pruned!
                final String emptySql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.i"
                        + " FROM " + src + " f JOIN rf_types_empty d ON f.i = d.i";
                assertBatchMatchesLegacyBothParallelism(emptySql, stripRfHint(emptySql), compiler, context);
                TestUtils.assertEquals("id\ti\n", rows(emptySql, QueryEngine.BATCH, compiler, context));

                // LEFT / RIGHT / SEMI / ANTI joins & NULL-safe INTERSECT must preserve exact SQL semantics!
                final String leftSql = "SELECT /*+ leading(f d) runtime_filter */ count() c, count(d.did) matched"
                        + " FROM " + src + " f LEFT JOIN rf_types_dim d ON f.i = d.i";
                assertBatchMatchesLegacy(leftSql, stripRfHint(leftSql), compiler, context);

                final String rightSql = "SELECT /*+ leading(f d) runtime_filter */ count() c, sum(f.id) s"
                        + " FROM " + src + " f RIGHT JOIN rf_types_dim d ON f.i = d.i";
                assertBatchMatchesLegacy(rightSql, stripRfHint(rightSql), compiler, context);

                final String semiSql = "SELECT /*+ runtime_filter */ count() c, sum(f.id) s"
                        + " FROM " + src + " f WHERE EXISTS (SELECT 1 FROM rf_types_dim d WHERE d.i = f.i)";
                final String semiOracle = "SELECT count() c, sum(f.id) s"
                        + " FROM " + src + " f JOIN (SELECT DISTINCT i FROM rf_types_dim) d ON f.i = d.i";
                assertBatchMatchesLegacy(semiSql, semiOracle, compiler, context);

                final String antiSql = "SELECT /*+ runtime_filter */ count() c, sum(f.id) s"
                        + " FROM " + src + " f WHERE NOT EXISTS (SELECT 1 FROM rf_types_dim d WHERE d.i = f.i)";
                final String antiOracle = "SELECT count() c, sum(f.id) s"
                        + " FROM " + src + " f LEFT JOIN (SELECT DISTINCT i, 1 marker FROM rf_types_dim) d ON f.i = d.i"
                        + " WHERE d.marker IS NULL";
                assertBatchMatchesLegacy(antiSql, antiOracle, compiler, context);

                final String intersectNullSql = "SELECT /*+ runtime_filter */ i FROM " + src
                        + " INTERSECT (SELECT i FROM rf_types_dim UNION ALL SELECT NULL::INT)";
                assertBatchMatchesLegacy(intersectNullSql, stripRfHint(intersectNullSql), compiler, context);
            }

            // Parquet schema widening via ALTER COLUMN TYPE (physical Parquet INT/SHORT/TIMESTAMP -> logical LONG/TIMESTAMP_NS)
            engine.execute("ALTER TABLE rf_types_fact ALTER COLUMN i TYPE LONG", context);
            engine.execute("ALTER TABLE rf_types_fact ALTER COLUMN sh TYPE LONG", context);
            engine.execute("ALTER TABLE rf_types_fact ALTER COLUMN ts_col TYPE TIMESTAMP_NS", context);
            for (String cond : new String[]{"f.i = d.l", "f.sh = d.l", "f.ts_col = d.tns"}) {
                final String widenedSql = "SELECT /*+ leading(f d) runtime_filter */ count() c, sum(f.id) s"
                        + " FROM rf_types_fact f JOIN rf_types_dim d ON " + cond;
                assertBatchMatchesLegacy(widenedSql, stripRfHint(widenedSql), compiler, context);
            }
        });
    }

    @Test
    public void testL3RegressionsTemporalNarrowingWidenedNullsAndNegZeroBloom() throws Exception {
        // Direct contract checks for C1/R1 (no temporal ALTER COLUMN conversions, including wrapping widenings)
        // and C2 (matching nullability).
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.DATE, ColumnType.TIMESTAMP_MICRO));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.DATE, ColumnType.TIMESTAMP_NANO));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_NANO));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_MICRO));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.TIMESTAMP_NANO, ColumnType.DATE));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.TIMESTAMP_MICRO, ColumnType.DATE));
        Assert.assertTrue(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.BYTE, ColumnType.SHORT));
        Assert.assertTrue(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.INT, ColumnType.LONG));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.BYTE, ColumnType.INT));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.BYTE, ColumnType.LONG));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.SHORT, ColumnType.INT));
        Assert.assertFalse(ParquetFilterState.isRfStatsTypeCompatible(ColumnType.SHORT, ColumnType.LONG));

        assertOnWorkers((engine, compiler, context) -> {
            // C1: Narrowing ALTER COLUMN (TIMESTAMP_NS -> TIMESTAMP, TIMESTAMP -> DATE) with sub-unit values
            //     must NEVER falsely skip matching RGs/pages.
            engine.execute(
                    """
                            CREATE TABLE l3_narrow_fact (
                                id LONG,
                                t_ns TIMESTAMP_NS,
                                t_us TIMESTAMP,
                                pad VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO l3_narrow_fact
                            SELECT
                                x,
                                ('2024-07-01'::TIMESTAMP::TIMESTAMP_NS + ((x - 1) / 2_000) * 10_000_000L + 500L),
                                ('2024-07-01'::TIMESTAMP + ((x - 1) / 2_000) * 86_400_000_000L + 500L),
                                rpad('n_' || x, 64, '.'),
                                timestamp_sequence('2024-07-01', 1_000_000L)
                            FROM long_sequence(8_000)""",
                    context
            );
            engine.execute("INSERT INTO l3_narrow_fact (id, ts) VALUES (999_999, '2024-07-02T00:00:00.000000Z')", context);
            engine.execute("ALTER TABLE l3_narrow_fact CONVERT PARTITION TO PARQUET LIST '2024-07-01'", context);
            engine.execute("ALTER TABLE l3_narrow_fact ALTER COLUMN t_ns TYPE TIMESTAMP", context);
            engine.execute("ALTER TABLE l3_narrow_fact ALTER COLUMN t_us TYPE DATE", context);

            engine.execute(
                    """
                            CREATE TABLE l3_narrow_dim (
                                did INT,
                                t_us TIMESTAMP,
                                d_dt DATE
                            )""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO l3_narrow_dim VALUES
                                (1, ('2024-07-01'::TIMESTAMP + 20_000L), ('2024-07-03'::TIMESTAMP)::DATE)""",
                    context
            );
            final String narrowNsSql = "SELECT /*+ leading(f d) runtime_filter */ count() c, sum(f.id) s"
                    + " FROM l3_narrow_fact f JOIN l3_narrow_dim d ON f.t_ns = d.t_us";
            assertBatchMatchesLegacyBothParallelism(narrowNsSql, stripRfHint(narrowNsSql), compiler, context);
            Assert.assertFalse(rows(narrowNsSql, QueryEngine.BATCH, compiler, context).contains("\n0\t"));

            final String narrowUsSql = "SELECT /*+ leading(f d) runtime_filter */ count() c, sum(f.id) s"
                    + " FROM l3_narrow_fact f JOIN l3_narrow_dim d ON f.t_us = d.d_dt";
            assertBatchMatchesLegacyBothParallelism(narrowUsSql, stripRfHint(narrowUsSql), compiler, context);
            Assert.assertFalse(rows(narrowUsSql, QueryEngine.BATCH, compiler, context).contains("\n0\t"));

            // R1: Widening ALTER COLUMN (TIMESTAMP -> TIMESTAMP_NS) wraps values past 2262 via wrapping_mul
            //     on decode ('2500-01-01'::TIMESTAMP -> -1_721_518_473_709_551_616), so RF stats pruning must
            //     NEVER skip the RG/page using non-wrapping arithmetic.
            engine.execute(
                    """
                            CREATE TABLE l3_wrap_fact (
                                id LONG,
                                t_us TIMESTAMP,
                                pad VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO l3_wrap_fact
                            SELECT
                                x,
                                ('2500-01-01'::TIMESTAMP + ((x - 1) / 2_000) * 1_000_000L),
                                rpad('w_' || x, 64, '.'),
                                timestamp_sequence('2024-07-05', 1_000_000L)
                            FROM long_sequence(4_000)""",
                    context
            );
            engine.execute(
                    "INSERT INTO l3_wrap_fact (id, ts) VALUES (999_999, '2024-07-06T00:00:00.000000Z')",
                    context
            );
            engine.execute("ALTER TABLE l3_wrap_fact CONVERT PARTITION TO PARQUET LIST '2024-07-05'", context);
            engine.execute("ALTER TABLE l3_wrap_fact ALTER COLUMN t_us TYPE TIMESTAMP_NS", context);
            engine.execute("CREATE TABLE l3_wrap_dim AS (SELECT t_us tns FROM l3_wrap_fact WHERE id = 1)", context);

            final String wrapNsSql = "SELECT /*+ leading(f d) runtime_filter */ count() c, sum(f.id) s"
                    + " FROM l3_wrap_fact f JOIN l3_wrap_dim d ON f.t_us = d.tns";
            assertBatchMatchesLegacyBothParallelism(wrapNsSql, stripRfHint(wrapNsSql), compiler, context);
            Assert.assertFalse(rows(wrapNsSql, QueryEngine.BATCH, compiler, context).contains("\n0\t"));

            // C2/R3: Widening SHORT/BYTE -> LONG/INT on a Parquet partition where RG 0 has parquetColIdx >= 0,
            //        parquetColType = SHORT/BYTE, and 100% def_level == 0 column-top NULLs (is_all_null == true)
            //        must preserve NULL in NULL-equal (INTERSECT / IS NOT DISTINCT FROM) joins.
            engine.execute(
                    """
                            CREATE TABLE l3_wide_null (
                                id LONG,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO l3_wide_null
                            SELECT x, timestamp_sequence('2024-07-10', 1_000_000L)
                            FROM long_sequence(2_000)""",
                    context
            );
            engine.execute("ALTER TABLE l3_wide_null ADD COLUMN sh SHORT", context);
            engine.execute("ALTER TABLE l3_wide_null ADD COLUMN by BYTE", context);
            // Row 2,001 stays in native partition '2024-07-10', placing non-null sh/by in RG 1 while RG 0
            // (rows 0..1,999) writes 2,000 def_level == 0 column-top NULLs into Parquet with SHORT/BYTE types.
            engine.execute(
                    "INSERT INTO l3_wide_null VALUES (2_001, '2024-07-10T23:00:00.000000Z', 5::SHORT, 5::BYTE)",
                    context
            );
            engine.execute(
                    "INSERT INTO l3_wide_null VALUES (9_999, '2024-07-11T00:00:00.000000Z', 7::SHORT, 7::BYTE)",
                    context
            );
            engine.execute("ALTER TABLE l3_wide_null CONVERT PARTITION TO PARQUET LIST '2024-07-10'", context);
            engine.execute("ALTER TABLE l3_wide_null ALTER COLUMN sh TYPE LONG", context);
            engine.execute("ALTER TABLE l3_wide_null ALTER COLUMN by TYPE INT", context);

            engine.execute("CREATE TABLE l3_wide_null_dim (sh LONG, by INT)", context);
            engine.execute("INSERT INTO l3_wide_null_dim VALUES (NULL, NULL), (99L, 99)", context);

            final String wideShortIntersect = "SELECT /*+ runtime_filter */ sh FROM l3_wide_null"
                    + " INTERSECT SELECT sh FROM l3_wide_null_dim";
            assertBatchMatchesLegacy(wideShortIntersect, stripRfHint(wideShortIntersect), compiler, context);
            Assert.assertTrue(
                    "expected NULL row in widened SHORT -> LONG INTERSECT",
                    rows(wideShortIntersect, QueryEngine.BATCH, compiler, context).contains("null")
            );

            final String wideByteIntersect = "SELECT /*+ runtime_filter */ by FROM l3_wide_null"
                    + " INTERSECT SELECT by FROM l3_wide_null_dim";
            assertBatchMatchesLegacy(wideByteIntersect, stripRfHint(wideByteIntersect), compiler, context);
            Assert.assertTrue(
                    "expected NULL row in widened BYTE -> INT INTERSECT",
                    rows(wideByteIntersect, QueryEngine.BATCH, compiler, context).contains("null")
            );

            // C3: Float/Double Bloom filter containing ONLY -0.0 inside [-1.0, 1.0] RGs must NOT be skipped
            //     when build side contains +0.0!
            engine.execute(
                    """
                            CREATE TABLE l3_negzero_fact (
                                id LONG,
                                fl FLOAT PARQUET(BLOOM_FILTER),
                                db DOUBLE PARQUET(BLOOM_FILTER),
                                pad VARCHAR,
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""",
                    context
            );
            engine.execute(
                    """
                            INSERT INTO l3_negzero_fact
                            SELECT
                                x,
                                CASE
                                    WHEN (x - 1) % 2_000 = 0 THEN (-1.0)::FLOAT
                                    WHEN (x - 1) % 2_000 = 1 THEN (1.0)::FLOAT
                                    WHEN x = 4_010 THEN (-0.0)::FLOAT
                                    ELSE (0.25 + ((x % 10) * 0.05))::FLOAT
                                END,
                                CASE
                                    WHEN (x - 1) % 2_000 = 0 THEN -1.0
                                    WHEN (x - 1) % 2_000 = 1 THEN 1.0
                                    WHEN x = 4_010 THEN -0.0
                                    ELSE 0.25 + ((x % 10) * 0.05)
                                END,
                                rpad('nz_' || x, 96, '.'),
                                timestamp_sequence('2024-07-20', 1_000_000L)
                            FROM long_sequence(8_000)""",
                    context
            );
            final String nzFile = "l3_negzero_" + readMode + "_" + isDirect + ".parquet";
            exportTableToParquet(engine, "l3_negzero_fact", nzFile, 2_000, 4_096, 1, 2);
            engine.execute("INSERT INTO l3_negzero_fact VALUES (999_999, 2.0::FLOAT, 2.0, 'tail', '2024-07-21T00:00:00.000000Z')", context);
            engine.execute(
                    "ALTER TABLE l3_negzero_fact CONVERT PARTITION TO PARQUET LIST '2024-07-20' WITH (bloom_filter_columns = 'fl,db')",
                    context
            );

            engine.execute("CREATE TABLE l3_negzero_dim (did INT, fl FLOAT, db DOUBLE)", context);
            engine.execute("INSERT INTO l3_negzero_dim VALUES (1, (-0.0)::FLOAT, -0.0)", context);
            engine.execute("CREATE TABLE l3_poszero_dim (did INT, fl FLOAT, db DOUBLE)", context);
            engine.execute("INSERT INTO l3_poszero_dim VALUES (1, 0.0::FLOAT, 0.0)", context);

            for (String src : new String[]{"l3_negzero_fact", "read_parquet('" + nzFile + "')"}) {
                // -0.0 build key probing RG whose Bloom filter hashed -0.0 must NEVER be falsely skipped!
                final String f32NegSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM " + src + " f JOIN l3_negzero_dim d ON f.fl = d.fl";
                assertBatchMatchesLegacyBothParallelism(f32NegSql, stripRfHint(f32NegSql), compiler, context);
                TestUtils.assertEquals("id\tdid\n4010\t1\n", rows(f32NegSql, QueryEngine.BATCH, compiler, context));

                final String f64NegSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM " + src + " f JOIN l3_negzero_dim d ON f.db = d.db";
                assertBatchMatchesLegacyBothParallelism(f64NegSql, stripRfHint(f64NegSql), compiler, context);
                TestUtils.assertEquals("id\tdid\n4010\t1\n", rows(f64NegSql, QueryEngine.BATCH, compiler, context));

                // +0.0 build key against -0.0 RG must match LEGACY semantics cleanly.
                final String f32PosSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM " + src + " f JOIN l3_poszero_dim d ON f.fl = d.fl";
                assertBatchMatchesLegacyBothParallelism(f32PosSql, stripRfHint(f32PosSql), compiler, context);

                final String f64PosSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                        + " FROM " + src + " f JOIN l3_poszero_dim d ON f.db = d.db";
                assertBatchMatchesLegacyBothParallelism(f64PosSql, stripRfHint(f64PosSql), compiler, context);
            }
        });
    }

    @Test
    public void testL3RegressionsStaticRangeNoBloomPreadSecondaryMetricsAndBloomOom() throws Exception {
        final String isolatedRoot = temp.newFolder().getAbsolutePath();
        final String bloomFileName = "l3_bloom_io_" + readMode + "_" + isDirect + ".parquet";
        final LongList bloomRanges = new LongList();
        final AtomicBoolean isTrackingBloomReads = new AtomicBoolean(false);
        final AtomicLong bloomRangeReadHits = new AtomicLong(0);
        final AtomicLong trackedFd = new AtomicLong(-1);

        final FilesFacade spyFf = new TestFilesFacadeImpl() {
            private long trackOpen(LPSZ name, long fd) {
                if (fd >= 0 && Utf8s.endsWithAscii(name, bloomFileName)) {
                    trackedFd.set(fd);
                }
                return fd;
            }

            @Override
            public long openRO(LPSZ name) {
                return trackOpen(name, super.openRO(name));
            }

            @Override
            public long openRODirect(LPSZ name) {
                return trackOpen(name, super.openRODirect(name));
            }

            @Override
            public long openRONoCache(LPSZ path) {
                return trackOpen(path, super.openRONoCache(path));
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (isTrackingBloomReads.get() && fd == trackedFd.get() && len > 0) {
                    final long end = offset + len;
                    for (int i = 0, n = bloomRanges.size(); i < n; i += 2) {
                        final long bLo = bloomRanges.getQuick(i);
                        final long bHi = bloomRanges.getQuick(i + 1);
                        // parquet2 writes each column's Bloom filter immediately at end_of_pages (bLo).
                        // A preceding data-page read aligned up to 8 B / 4 KiB can touch [bLo, bLo + alignment),
                        // whereas loadRgBloomBuffers() reads the full Bloom range [bLo, bHi) (>= 4 KiB).
                        if (offset <= bLo && end >= bHi) {
                            bloomRangeReadHits.incrementAndGet();
                            break;
                        }
                    }
                }
                return super.read(fd, buf, len, offset);
            }
        };

        final CairoConfiguration isolatedConfig = new CairoConfigurationWrapper(configuration) {
            @Override
            public String getDbRoot() {
                return isolatedRoot;
            }

            @Override
            public FilesFacade getFilesFacade() {
                return spyFf;
            }

            @Override
            public CharSequence getSqlCopyInputRoot() {
                return isolatedRoot;
            }
        };

        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("dict-rf-l3", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(true);

                        // M2: Discarded secondary dictionary filter (Stage 0 non-dict + Stage 1 >50% kept dict)
                        //     must NOT inflate DICTIONARY_DROPPED_ROWS or DICTIONARY_DECIDED_MORSELS!
                        engine.execute(
                                """
                                        CREATE TABLE l3_m2 (
                                            id LONG,
                                            k INT PARQUET(PLAIN),
                                            url VARCHAR PARQUET(RLE_DICTIONARY),
                                            pad VARCHAR,
                                            ts TIMESTAMP
                                        ) TIMESTAMP(ts) PARTITION BY DAY""",
                                context
                        );
                        engine.execute(
                                """
                                        INSERT INTO l3_m2
                                        SELECT
                                            x,
                                            (x % 50)::INT,
                                            CASE WHEN x % 10 = 0 THEN 'https://drop/rare' ELSE 'https://keep/' || (x % 5) END::VARCHAR,
                                            rpad('m2_' || x, 64, '.'),
                                            timestamp_sequence('2024-08-01', 1_000_000L)
                                        FROM long_sequence(8_000)""",
                                context
                        );
                        engine.execute("INSERT INTO l3_m2 VALUES (999_999, 99, 'https://keep/0', 'tail', '2024-08-02T00:00:00.000000Z')", context);
                        engine.execute("ALTER TABLE l3_m2 CONVERT PARTITION TO PARQUET LIST '2024-08-01'", context);

                        // url NOT LIKE '%rare%' keeps 90% (> 50% MAX_SECONDARY_LISTED_PERCENT) in scattered runs
                        // while Stage 0 (k < 25) is non-dict -> secondary is forgotten and must not inflate metrics.
                        final String m2Sql = "SELECT count() c, sum(id) s FROM l3_m2 WHERE k < 25 AND url NOT LIKE '%rare%'";
                        assertBatchMatchesLegacy(m2Sql, m2Sql, compiler, context);
                        final PlanAnalysis m2Ev = runWithEvidence(m2Sql, compiler, context);
                        Assert.assertEquals(
                                "discarded secondary dict filter must not inflate DICTIONARY_DROPPED_ROWS",
                                0L,
                                m2Ev.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS)
                        );
                        Assert.assertEquals(
                                "discarded secondary dict filter must not inflate DICTIONARY_DECIDED_MORSELS",
                                0L,
                                m2Ev.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS)
                        );

                        // H2 & L3-OOM: Large multi-RG Bloom-equipped Parquet file whose Bloom filters lie
                        //              outside the 64 KiB cachedTail (forcing async submitBloom in io/direct_io).
                        engine.execute(
                                """
                                        CREATE TABLE l3_bloom_src (
                                            id LONG,
                                            k_bloom LONG PARQUET(BLOOM_FILTER),
                                            pad VARCHAR,
                                            ts TIMESTAMP
                                        ) TIMESTAMP(ts) PARTITION BY DAY""",
                                context
                        );
                        engine.execute(
                                """
                                        INSERT INTO l3_bloom_src
                                        SELECT
                                            x,
                                            CASE
                                                WHEN (x - 1) % 2_000 = 0 THEN 0L
                                                WHEN (x - 1) % 2_000 = 1 THEN 1_000_000L
                                                ELSE ((x - 1) / 2_000) * 50_000L + 1_000L + ((x * 2654435761L) % 20_000L)
                                            END,
                                            ('bloom_' || (x * 2654435761L) || '_' || (x * 40503L) || '_' || (x * 6364136223846793005L) || '_' || x)::VARCHAR,
                                            timestamp_sequence('2024-08-05', 1_000_000L)
                                        FROM long_sequence(20_000)""",
                                context
                        );
                        exportTableToParquet(engine, "l3_bloom_src", bloomFileName, 2_000, 4_096, 1);

                        // Discover exact Bloom byte ranges of RG 0..9 in the exported file via ParquetFileDecoder.
                        try (
                                Path pqPath = new Path().of(isolatedRoot).concat(bloomFileName);
                                ParquetFileDecoder dec = new ParquetFileDecoder();
                                DirectIntList bCols = new DirectIntList(1, MemoryTag.NATIVE_DEFAULT);
                                DirectLongList outRanges = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT)
                        ) {
                            final long fd = Files.openRO(pqPath.$());
                            Assert.assertTrue(fd >= 0);
                            final long fSize = Files.length(fd);
                            final long addr = Files.mmap(fd, fSize, 0, Files.MAP_RO, MemoryTag.MMAP_DEFAULT);
                            try {
                                dec.of(addr, fSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                                Assert.assertTrue("exported file must contain Bloom filters", dec.hasBloomFilters());
                                bCols.add(1);
                                final long tailStart = Math.max(0L, fSize - 65_536L) & -Files.DIRECT_IO_ALIGNMENT;
                                for (int rg = 0, rgCount = dec.metadata().getRowGroupCount(); rg < rgCount; rg++) {
                                    final int planned = dec.planRgBloomRanges(rg, bCols, fSize, 0, outRanges);
                                    for (int r = 0; r < planned; r++) {
                                        final long rLo = outRanges.get(2L * r);
                                        final long rHi = outRanges.get(2L * r + 1);
                                        if (rHi <= tailStart) {
                                            Assert.assertTrue(
                                                    "expected Bloom range >= DIRECT_IO_ALIGNMENT",
                                                    (rHi - rLo) >= Files.DIRECT_IO_ALIGNMENT
                                            );
                                            bloomRanges.add(rLo);
                                            bloomRanges.add(rHi);
                                        }
                                    }
                                }
                            } finally {
                                Files.munmap(addr, fSize, MemoryTag.MMAP_DEFAULT);
                                Files.close(fd);
                            }
                        }
                        Assert.assertTrue("expected non-empty Bloom byte ranges", bloomRanges.size() > 0);

                        // H2/R2: Static range filter (WHERE k_bloom > 10) must NOT submit any Bloom filter preads
                        //        in io/direct_io, while a positive control (WHERE k_bloom = 999_999L) MUST hit
                        //        tracked Bloom ranges, proving spyFf intercepts openRONoCache/openRODirect & reads.
                        if (!"mmap".equals(readMode)) {
                            final String rangeSql = "SELECT count() c, sum(id) s FROM read_parquet('" + bloomFileName + "') WHERE k_bloom > 10";
                            final String expectedRange = sortedRows(rangeSql, QueryEngine.LEGACY, compiler, context);
                            trackedFd.set(-1);
                            bloomRangeReadHits.set(0);
                            isTrackingBloomReads.set(true);
                            try {
                                final QueryEngine prev = context.getQueryEngine();
                                context.setQueryEngine(QueryEngine.BATCH);
                                try (
                                        RecordCursorFactory factory = compiler.compile(rangeSql, context).getRecordCursorFactory();
                                        RecordCursor cursor = factory.getCursor(context)
                                ) {
                                    TestUtils.assertEquals(rangeSql, expectedRange, sortedRows(cursor, factory));
                                } finally {
                                    context.setQueryEngine(prev);
                                }
                            } finally {
                                isTrackingBloomReads.set(false);
                            }
                            Assert.assertTrue(
                                    "spyFf must capture Parquet fd in " + readMode + " (direct=" + isDirect + ")",
                                    trackedFd.get() >= 0
                            );
                            Assert.assertEquals(
                                    "non-OP_EQ static range filter must not read Bloom filter ranges in " + readMode + " (direct=" + isDirect + ")",
                                    0L,
                                    bloomRangeReadHits.get()
                            );

                            // Positive control: OP_EQ static filter inside [0, 1_000_000] triggers async Bloom preads.
                            final String eqSql = "SELECT count() c, sum(id) s FROM read_parquet('" + bloomFileName + "') WHERE k_bloom = 999_999L";
                            final String expectedEq = sortedRows(eqSql, QueryEngine.LEGACY, compiler, context);
                            trackedFd.set(-1);
                            bloomRangeReadHits.set(0);
                            isTrackingBloomReads.set(true);
                            try {
                                final QueryEngine prev = context.getQueryEngine();
                                context.setQueryEngine(QueryEngine.BATCH);
                                try (
                                        RecordCursorFactory factory = compiler.compile(eqSql, context).getRecordCursorFactory();
                                        RecordCursor cursor = factory.getCursor(context)
                                ) {
                                    TestUtils.assertEquals(eqSql, expectedEq, sortedRows(cursor, factory));
                                } finally {
                                    context.setQueryEngine(prev);
                                }
                            } finally {
                                isTrackingBloomReads.set(false);
                            }
                            Assert.assertTrue(
                                    "spyFf must capture Parquet fd on positive control in " + readMode + " (direct=" + isDirect + ")",
                                    trackedFd.get() >= 0
                            );
                            Assert.assertTrue(
                                    "OP_EQ static filter must read Bloom filter ranges in " + readMode + " (direct=" + isDirect + ")",
                                    bloomRangeReadHits.get() > 0
                            );
                        }

                        // L3: Deterministic MemoryTracker OOM during async IoParquetScan.submitBloom under assertMemoryLeak().
                        engine.execute(
                                "CREATE TABLE l3_bloom_dim AS (SELECT 1L did, k_bloom k FROM l3_bloom_src WHERE id IN (14_010, 14_020))",
                                context
                        );
                        final String bloomJoinSql = "SELECT /*+ leading(f d) runtime_filter */ f.id, d.did"
                                + " FROM read_parquet('" + bloomFileName + "') f JOIN l3_bloom_dim d ON f.k_bloom = d.k";
                        final String expectedJoin = sortedRows(stripRfHint(bloomJoinSql), QueryEngine.LEGACY, compiler, context);
                        final QueryEngine prev = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try {
                            // Tight limits force OOM paths (including submitBloom / loadRgBloomBuffers) and must either
                            // degrade gracefully to exact rows or throw clean OOM with zero native leaks.
                            for (long limit : new long[]{64L << 10, 256L << 10, 1L << 20}) {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                                try (
                                        RecordCursorFactory factory = compiler.compile(bloomJoinSql, context).getRecordCursorFactory();
                                        RecordCursor cursor = factory.getCursor(context)
                                ) {
                                    TestUtils.assertEquals("limit=" + limit, expectedJoin, sortedRows(cursor, factory));
                                } catch (CairoException e) {
                                    Assert.assertTrue("expected clean OOM, got: " + e.getMessage(), e.isOutOfMemory());
                                }
                            }
                            // After OOM, unlimited execution on the same engine must succeed cleanly.
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            assertBatchMatchesLegacy(bloomJoinSql, stripRfHint(bloomJoinSql), compiler, context);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            context.setQueryEngine(prev);
                        }
                    },
                    isolatedConfig,
                    LOG
            );
        });
    }

    private static void assertBatchMatchesLegacy(
            String batchSql,
            String legacySql,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        final String expected = sortedRows(legacySql, QueryEngine.LEGACY, compiler, context);
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(batchSql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                TestUtils.assertEquals(batchSql + " (pass 1)", expected, sortedRows(cursor, factory));
                cursor.toTop();
                TestUtils.assertEquals(batchSql + " (toTop pass 2)", expected, sortedRows(cursor, factory));
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void assertBatchMatchesLegacyBothParallelism(
            String batchSql,
            String legacySql,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        assertBatchMatchesLegacy(batchSql, legacySql, compiler, context);
        final String serialSql = batchSql.replace("/*+", "/*+ parallel(1)");
        assertBatchMatchesLegacy(serialSql, legacySql, compiler, context);
    }

    private static void assertPrunedRatioAtLeast(Pattern pattern, String analyze, long minPruned, String label) {
        final Matcher m = pattern.matcher(analyze);
        long totalPruned = 0;
        long totalUnits = 0;
        while (m.find()) {
            totalPruned += Long.parseLong(m.group(1));
            totalUnits += Long.parseLong(m.group(2));
        }
        Assert.assertTrue(
                label + ": expected pruned >= " + minPruned + " and total > 0, got "
                        + totalPruned + "/" + totalUnits + "\n" + analyze,
                totalPruned >= minPruned && totalUnits > 0
        );
    }

    private static String explain(String sql, QueryEngine qe, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(qe);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                return sink.toString();
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static void exportTableToParquet(
            CairoEngine engine,
            String tableName,
            String fileName,
            long rowGroupSize,
            long dataPageSize,
            int... bloomColIndexes
    ) {
        final String inputDir = engine.getConfiguration().getSqlCopyInputRoot().toString();
        Assert.assertTrue(new File(inputDir).isDirectory() || new File(inputDir).mkdirs());
        try (
                Path outPath = new Path().of(inputDir).concat(fileName);
                TableReader reader = engine.getReader(tableName);
                PartitionDescriptor desc = new PartitionDescriptor();
                DirectIntList bloomCols = bloomColIndexes.length > 0
                        ? new DirectIntList(bloomColIndexes.length, MemoryTag.NATIVE_DEFAULT)
                        : null
        ) {
            PartitionEncoder.populateFromTableReader(reader, desc, 0);
            if (bloomCols != null) {
                for (int col : bloomColIndexes) {
                    bloomCols.add(col);
                }
                PartitionEncoder.encodeWithOptions(
                        desc,
                        outPath,
                        ParquetCompression.packCompressionCodecLevel(ParquetCompression.COMPRESSION_SNAPPY, 0),
                        true,
                        false,
                        rowGroupSize,
                        dataPageSize,
                        1,
                        bloomCols.getAddress(),
                        (int) bloomCols.size(),
                        PartitionEncoder.DEFAULT_BLOOM_FILTER_FPP,
                        0.0,
                        -1,
                        -1L,
                        -1L
                );
            } else {
                PartitionEncoder.encodeWithOptions(
                        desc,
                        outPath,
                        ParquetCompression.packCompressionCodecLevel(ParquetCompression.COMPRESSION_SNAPPY, 0),
                        true,
                        false,
                        rowGroupSize,
                        dataPageSize,
                        1,
                        0.0
                );
            }
            Assert.assertTrue(Files.exists(outPath.$()));
        }
    }

    private static String rows(String sql, QueryEngine qe, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(qe);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                return sink.toString();
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static PlanAnalysis runWithEvidence(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()
        ) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
            }
            return metrics.metrics();
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static PlanAnalysis runWithEvidenceDictDisabled(
            CairoEngine engine,
            String sql,
            SqlCompiler compiler,
            SqlExecutionContext context
    ) throws Exception {
        engine.getBatchTestHooks().setDictionaryFiltersDeclined(true);
        try {
            return runWithEvidence(sql, compiler, context);
        } finally {
            engine.getBatchTestHooks().setDictionaryFiltersDeclined(false);
        }
    }

    private static String sortedRows(String sql, QueryEngine qe, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine prev = context.getQueryEngine();
        context.setQueryEngine(qe);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                return sortedRows(cursor, factory);
            }
        } finally {
            context.setQueryEngine(prev);
        }
    }

    private static String sortedRows(RecordCursor cursor, RecordCursorFactory factory) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, factory.getMetadata(), sink);
        final String[] lines = sink.toString().split("\n");
        if (lines.length <= 2) {
            return sink.toString();
        }
        Arrays.sort(lines, 1, lines.length);
        final StringBuilder sb = new StringBuilder(sink.length());
        for (String line : lines) {
            sb.append(line).append('\n');
        }
        return sb.toString();
    }

    private static String stripRfHint(String sql) {
        return sql.replace(" runtime_filter", "").replace("/*+ runtime_filter */ ", "");
    }

    private void assertOnWorkers(WorkerTestBody body) throws Exception {
        final String isolatedRoot = temp.newFolder().getAbsolutePath();
        final CairoConfiguration isolatedConfig = new CairoConfigurationWrapper(configuration) {
            @Override
            public String getDbRoot() {
                return isolatedRoot;
            }

            @Override
            public CharSequence getSqlCopyInputRoot() {
                return isolatedRoot;
            }
        };
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("dict-rf", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            TestUtils.execute(
                    pool,
                    (engine, compiler, context) -> {
                        engine.getBatchTestHooks().setSmallDataShared(true);
                        body.run(engine, compiler, context);
                    },
                    isolatedConfig,
                    LOG
            );
        });
    }

    @FunctionalInterface
    private interface WorkerTestBody {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
