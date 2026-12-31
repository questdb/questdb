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
import io.questdb.test.griffin.fuzz.clauses.GroupByClause;
import io.questdb.test.griffin.fuzz.clauses.SampleByClause;
import io.questdb.test.griffin.fuzz.clauses.SetOperationClause;
import io.questdb.test.griffin.fuzz.clauses.TemporalJoinClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ColumnRefExpr;
import io.questdb.test.griffin.fuzz.expr.ExpressionGenerator;
import io.questdb.test.griffin.fuzz.expr.FuzzExpr;
import io.questdb.test.griffin.fuzz.types.BooleanType;
import io.questdb.test.griffin.fuzz.types.CharType;
import io.questdb.test.griffin.fuzz.types.ColumnKind;
import io.questdb.test.griffin.fuzz.types.DateType;
import io.questdb.test.griffin.fuzz.types.DecimalType;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.FuzzColumnType;
import io.questdb.test.griffin.fuzz.types.FuzzColumnTypes;
import io.questdb.test.griffin.fuzz.types.IPv4Type;
import io.questdb.test.griffin.fuzz.types.IntKeyType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.Long256Type;
import io.questdb.test.griffin.fuzz.types.LongKeyType;
import io.questdb.test.griffin.fuzz.types.ShortType;
import io.questdb.test.griffin.fuzz.types.StringType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.UuidType;
import io.questdb.test.griffin.fuzz.types.VarcharKeyType;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pins the WHERE-clause shapes {@link PredicateGenerator} has to keep
 * producing. Every one of them stands for a JIT filter defect the fuzzer used
 * to walk straight past because nothing in the corpus reached the code path:
 * <ul>
 *     <li>an ordering comparison over UUID, which crashed the JVM while
 *     compiling the filter (issue 7546);</li>
 *     <li>an ordering comparison over IPv4, which returned the wrong rows for
 *     every address at or above 128.0.0.0 (issue 7547). Both of those pins
 *     demand TWO DISTINCT columns, which is why the fixture carries a second
 *     IPv4 and a second UUID column -- see {@link #orderingOverColumns};</li>
 *     <li>a SYMBOL column against a number spelled without quotes, whose sign
 *     the constant serializer dropped (issue 7548);</li>
 *     <li>a CHAR literal in the half of the code space a signed 16-bit lane
 *     reads as negative (issue 7549);</li>
 *     <li>a comparison nested as the operand of another comparison, e.g.
 *     {@code (a < b) = true} or {@code (a < b) = (c < d)}. The inner ordering
 *     comparison rewound the JIT filter's IR stream over bytes its siblings had
 *     already emitted, and the native backend answered the short operand stack
 *     with an out-of-bounds pop -- a JVM abort rather than a JIT decline, for
 *     CHAR (issue 7549) and IPv4 (issue 7547) alike. The grammar composed only
 *     NOT / AND / OR above leaf comparisons, so it reached neither operand
 *     order and CI stayed green through the defect.</li>
 * </ul>
 * Four more pins stand beside those and cover what the fuzzer DRAWS rather
 * than what it spells: {@link #testDeckDealsEveryRegisteredType} on the type
 * deck, {@link #testFactoryDealsSameTypeColumnPairs} on the schemas the factory
 * deals off it, {@link #testIdentifierKeySlotDrawFollowsTheTable} on the kind
 * the GROUP BY / SAMPLE BY key-slot pickers draw when they want an identifier,
 * and {@link #testIdentifierKeySlotLandsOnARealColumn} on what the expression
 * generator then fills that slot with. A predicate shape the corpus can spell
 * is worth nothing if no generated table or key slot ever reaches it.
 * <p>
 * The {@code testIntervalIn*} pins cover the interval IN the binder parses once
 * for the Java filter, the JIT and the designated timestamp's interval scan: every
 * tick expression form, bare, in parentheses and bound, beside point lists and
 * NULL, over a column and its TIMESTAMP_NS and DATE casts.
 * <p>
 * The {@code testSetOperation*} pins cover {@link SetOperationClause}: set
 * operations whose branches give one column different types -- SYMBOL beside
 * TIMESTAMP among them, which the set unifies to STRING -- under a WHERE or
 * JOIN ON over that column, the fenced form QueryRunner compares each of
 * them with, and the bind form, whose time constants bind as timestamps and as
 * STRING or VARCHAR text.
 * <p>
 * {@link #testAllNullCaseReachesAnOperand} pins one shape that stands for no
 * JIT defect: an all-NULL CASE as an operand, which threw from every read
 * until the compiler folded it to the NULL literal.
 * <p>
 * {@link #testNarrowingDecimalCastFiltersALimitOverASpliceJoin} pins a WHERE
 * whose cast fails for some rows, under a LIMIT over rows without an order:
 * the input QueryRunner's order oracle reads fails past the rows the LIMIT
 * keeps.
 * <p>
 * The generator is random, so each assertion runs over a large corpus rather
 * than a single draw; the seed is fixed so a failure is reproducible.
 */
public class FilterShapeCoverageTest {
    private static final int CORPUS_SIZE = 20_000;
    // Simulated fuzz runs testFactoryDealsSameTypeColumnPairs drives through
    // FuzzTableFactory. One sweep counts every pinned type at once, so 2_000
    // runs -- about 5_000 tables -- take a single pass measured at ~50ms of the
    // class's ~0.6s, and yield roughly 100 tables of each pinned shape. That
    // yield is what buys the real lower bound below; 400 runs yielded about 20,
    // too few to bound with a margin that does not flake.
    private static final int FACTORY_SWEEP_RUNS = 2_000;
    // Identifier key slots testIdentifierKeySlotLandsOnARealColumn draws per
    // table. Four over the sweep's ~5_000 tables give ~20_000 draws, enough
    // that the fill rate moves by well under a point between seeds.
    private static final int IDENTIFIER_KEY_SLOT_DRAWS_PER_TABLE = 4;
    // Draws testIdentifierKeySlotDrawFollowsTheTable takes from each key-kind
    // picker. One option in seven is the GROUP BY list's identifier slot and
    // one in six is SAMPLE BY's, so 2_000 draws leave a few hundred identifier
    // draws per picker -- far more than the handful a blind draw needs to
    // answer with a kind the fixture carries no column of. The sweep is
    // integer arithmetic over a fixed column list: no engine, no SQL, no
    // native memory.
    private static final int IDENTIFIER_KEY_SLOT_PICKER_DRAWS = 2_000;
    // A bare quoted IPv4 address, in the spelling the filter compiler reads as
    // an i32 immediate. 'x.x.x.x'::IPv4 is a function node it declines, so the
    // negative lookahead keeps the cast form out.
    private static final String IPV4_LITERAL = "'\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}'(?!::)";
    // Floor testIdentifierKeySlotLandsOnARealColumn holds the share of
    // identifier key-slot draws that reach a real column to. That test states
    // the seed sweep the margin comes from.
    private static final int MIN_IDENTIFIER_KEY_SLOT_FILL_PCT = 40;
    // Floor testFactoryDealsSameTypeColumnPairs holds each same-type pair count
    // to. That test states the seed sweep the margin comes from.
    private static final int MIN_SAME_TYPE_PAIR_TABLES = 40;
    // One comparison in parentheses -- the operand shape PredicateGenerator's
    // nested production emits. Both operands must carry no parentheses of their
    // own, which leaves out an operand that is itself a cast or a function call;
    // that costs nothing for a find() over the whole corpus, where the plain
    // column-and-literal spelling dominates. The AND / OR lookahead keeps an
    // ordinary conjunction group -- appendPredicate parenthesises those too --
    // from passing as a nested comparison, and (?!::) keeps a cast's
    // parenthesised inner expression out.
    private static final String NESTED_COMPARISON =
            "\\((?![^()\\n]*(?: AND | OR ))[^()\\n]+ (?:<=|>=|!=|<|>|=) [^()\\n]+\\)(?!::)";
    // NESTED_COMPARISON narrowed to an ORDERING inner operator. The lhs pin
    // below asks for this rather than the general form because only the
    // ordering expansion rewinds the IR stream: a generator that kept nesting
    // on the left but made every left-hand inner comparison an equality would
    // never reach the rewind, yet satisfies every pin phrased over
    // NESTED_COMPARISON.
    private static final String NESTED_ORDERING_COMPARISON =
            "\\((?![^()\\n]*(?: AND | OR ))[^()\\n]+ (?:<=|>=|<|>) [^()\\n]+\\)(?!::)";
    // The rest of a set-operation branch after its term: the id column, the
    // table and an optional WHERE, which the lookahead keeps from running on
    // into the next branch.
    private static final String SET_BRANCH_REST = " v\\d?, k id\\d? FROM \\w+(?:(?! (?:UNION|EXCEPT|INTERSECT) ).)*";
    private static final long SET_OPERATION_SEED0 = 0x5eed;
    private static final long SET_OPERATION_SEED1 = 0x5e7;
    // The bind form of every query of SET_OPERATION_CORPUS, each line followed by
    // " --" and its " bN=value" bindings.
    private static final String SET_OPERATION_BIND_CORPUS = generateSetOperationBindCorpus();
    private static final String SET_OPERATION_CORPUS = generateSetOperationCorpus();
    private static final String SET_OPERATOR = " (?:UNION|EXCEPT|INTERSECT)(?: ALL)? ";
    // Queries testNarrowingDecimalCastFiltersALimitOverASpliceJoin draws from TemporalJoinClause. The seed yields
    // 11 of the shape in 20_000 queries, so 100_000 leave a margin; drawing them takes about a second.
    private static final int SPLICE_CORPUS_SIZE = 100_000;
    // The start of a bind-corpus line whose set selects nothing but times and
    // NULL in every branch.
    private static final String TEMPORAL_SET = "^(?!.*SELECT (?!(?:ts|ts::DATE|ts::TIMESTAMP_NS|c_date|null) v)\\S+ v\\d?, k id)";
    // A filter over the set's column against a STRING or VARCHAR parameter,
    // whose number it captures.
    private static final String TEXT_PARAMETER_FILTER =
            "\\bv (?:(?:=|!=|<|<=|>|>=) |BETWEEN |(?:NOT )?IN \\((?:[^()\\n]*, )?):b(\\d+)::(?:STRING|VARCHAR)\\b";
    // Spellings the fuzz table factory must be able to deal out. Kept in sync
    // with FuzzColumnTypes.SINGLETONS by the deck test below.
    // the DDL of each singleton family; the wide VARCHAR is a VARCHAR of a family of its own
    private static final String[] SINGLETON_DDLS = {
            "BOOLEAN", "BYTE", "SHORT", "CHAR", "INT", "LONG", "FLOAT", "DOUBLE",
            "DATE", "TIMESTAMP", "STRING", "VARCHAR", "VARCHAR", "SYMBOL", "LONG256", "UUID", "IPv4"
    };
    // 8-4-4-4-12, the spelling UuidType.randomLiteral emits.
    private static final String UUID_LITERAL =
            "'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'";

    @Test
    public void testAllNullCaseReachesAnOperand() {
        // Bare, the parent resolves a NULL-typed argument; cast, a typed one.
        assertCorpusMatches(
                "bare all-NULL CASE",
                Pattern.compile("\\(CASE WHEN [^()\\n]+ IS NULL THEN NULL END\\)(?!::)")
        );
        assertCorpusMatches(
                "all-NULL CASE cast to a type",
                Pattern.compile("\\(CASE WHEN [^()\\n]+ IS NULL THEN NULL END\\)::\\w+")
        );
    }

    @Test
    public void testCharComparesAgainstHighCodePointLiteral() {
        // A CHAR sits in a 16-bit lane the JIT backends sign-extend, so a
        // literal at or above 0x8000 is the one that tells a correct unsigned
        // comparison from a signed one.
        assertCorpusMatches("high code point CHAR literal", Pattern.compile("'[\\u8000-\\uffff]'"));
    }

    @Test
    public void testCharComparesAgainstUnquotedNumber() {
        assertCorpusMatches(
                "CHAR against an unquoted number",
                Pattern.compile("c_char (=|!=) -?\\d|-?\\d+ (=|!=) c_char")
        );
    }

    @Test
    public void testCharOrderingNestsInsideEquality() {
        // The crashing shape's CHAR half. A corpus that nested only an EQUALITY
        // comparison never reaches the ordering expansion, and the ordering
        // expansion is what rewinds the IR stream.
        assertCorpusMatches("nested CHAR ordering comparison", nestedOrderingOver("c_char"));
    }

    @Test
    public void testComparisonNestsOnBothSidesOfEquality() {
        assertCorpusMatches(
                "comparison nested on both sides of an equality",
                Pattern.compile(NESTED_COMPARISON + " (?:=|!=) " + NESTED_COMPARISON)
        );
    }

    @Test
    public void testComparisonNestsOnTheLeftOfEquality() {
        // PostOrderTreeTraversalAlgo descends the rhs first, so only a nested
        // comparison on the LEFT emitted sibling IR ahead of itself and had it
        // rewound away. A generator that nested only on the right would have
        // stayed green through the whole defect, so pin the two orders apart:
        // the lookahead rejects a right operand that opens a nested comparison
        // of its own, leaving this assertion to the (cmp) = <boolean> shape.
        // The inner operator has to be an ORDERING one, because the ordering
        // expansion is the only production that rewinds: left-nesting alone
        // does not reach the defect, and a generator that left-nests only
        // equalities passes every pin phrased over NESTED_COMPARISON.
        assertCorpusMatches(
                "ordering comparison nested on the left of an equality",
                Pattern.compile(NESTED_ORDERING_COMPARISON + " (?:=|!=) (?!\\()")
        );
    }

    @Test
    public void testComparisonNestsOnTheRightOfEquality() {
        // The order that accidentally worked. It still has to be generated: it
        // is the control that tells a truncated IR stream from a wrong one.
        assertCorpusMatches(
                "comparison nested on the right of an equality",
                Pattern.compile("(?:true|false|c_bool) (?:=|!=) " + NESTED_COMPARISON)
        );
    }

    @Test
    public void testDeckDealsEveryRegisteredType() {
        ObjList<FuzzColumnType> deck = FuzzColumnTypes.shuffledDeck(new Rnd(7, 11));
        Assert.assertEquals("deck holds one entry per registered family",
                SINGLETON_DDLS.length + 2, deck.size());

        final ObjList<String> dealt = new ObjList<>();
        int decimals = 0;
        int arrays = 0;
        for (int i = 0, n = deck.size(); i < n; i++) {
            String ddl = deck.getQuick(i).getDdl();
            if (ddl.startsWith("DECIMAL")) {
                decimals++;
            } else if (ddl.startsWith("DOUBLE[")) {
                arrays++;
            } else {
                dealt.add(ddl);
            }
        }
        Assert.assertEquals(1, decimals);
        Assert.assertEquals(1, arrays);
        // each singleton family once, none missing and none twice
        final String[] expected = SINGLETON_DDLS.clone();
        Arrays.sort(expected);
        final String[] actual = new String[dealt.size()];
        for (int i = 0, n = dealt.size(); i < n; i++) {
            actual[i] = dealt.getQuick(i);
        }
        Arrays.sort(actual);
        Assert.assertArrayEquals(expected, actual);
    }

    @Test
    public void testFactoryDealsSameTypeColumnPairs() throws SqlException {
        // The fixture in columns() is hand-built, so the two-column ordering
        // pins over it stand for PredicateGenerator's ability to spell the
        // shapes. This pin covers the other half of the claim -- that
        // QueryFuzzTest's corpus can actually hold such a schema -- by driving
        // FuzzTableFactory itself.
        //
        // The pair arrives late in a run. The factory deals off ONE shuffled
        // 19-card deck per run (17 singletons plus a DECIMAL and a DOUBLE[]
        // instance; the counts below were measured over the 18-card deck before
        // the wide VARCHAR joined it), without replacement, and refills it only when it is empty,
        // which never happens once it is filled; only after the deck runs out
        // does dealType fall back to a with-replacement draw. A run builds 2-3
        // tables of 5..12 dealt columns each -- 21.3 columns on average against
        // an 18-card deck, so 65% of runs spend it. A table dealt wholly off a
        // fresh deck repeats no DEALT type, which is why the FIRST table of a
        // run never carries an IPv4 or a UUID pair. That holds for the DEALT
        // columns only: buildColumnList adds `sym` and `ts` outside the deal
        // and both SymbolType and TimestampType also sit in the deck, so a
        // first table pairs those two types constantly -- of 200_000 first
        // tables, 94_291 carried two SYMBOL columns and 94_462 two TIMESTAMP
        // columns. Over the 500_020 tables those same runs built, 10_009
        // (2.00%) carried two IPv4 columns and 9_985 (2.00%) two UUID columns,
        // and not one of those was a first table.
        //
        // What this pin protects is the RUN-LONG deck. Reshuffling per table
        // instead -- clearing the deck at the top of buildColumnList -- caps a
        // table at 12 dealt cards off 18, so no dealt type can repeat and both
        // counts drop to exactly 0 (measured: 0 over 500 seeds x 2_000 runs).
        // Do NOT read the pin as guarding the pickRandom fallback: dealing
        // strictly without replacement, reshuffling a fresh deck whenever the
        // run-long one runs out, leaves the deck boundary inside a table and
        // still yields 64 IPv4-pair and 65 UUID-pair tables at the pinned seed,
        // which clears the bound below.
        //
        // The bound is a floor with room under it, not the observed yield: the
        // pinned seed gives 112 and 104. Two 10_000-seed families -- one of
        // Rnd(0x5eed + i, 0xdec4 + i) for i in [0, 10_000), one of 10_000 seed
        // pairs drawn from Rnd(1, 2) -- put the leanest sweep at 61 IPv4-pair
        // and 65 UUID-pair tables, and no sweep in either family landed at or
        // below 40. Twenty thousand samples evidence a floor rather than prove
        // one, so the bound sits at 40: it fails a change that cuts this
        // shape's frequency by more than about 2.5x, and leaves about 1.5x of
        // headroom under the leanest sweep observed.
        //
        // The sweep is deterministic -- one seeded Rnd, no-op SQL executor and
        // WAL drain, no engine and no native memory, column lists only.
        ObjList<FuzzColumnType> pinnedTypes = new ObjList<>();
        pinnedTypes.add(IPv4Type.INSTANCE);
        pinnedTypes.add(UuidType.INSTANCE);
        int[] pairs = countSameTypePairTables(new Rnd(0x5eed, 0xdec4), pinnedTypes);
        Assert.assertTrue(
                "the factory dealt " + pairs[0] + " tables carrying two IPv4 columns over "
                        + FACTORY_SWEEP_RUNS + " runs, want at least " + MIN_SAME_TYPE_PAIR_TABLES,
                pairs[0] >= MIN_SAME_TYPE_PAIR_TABLES
        );
        Assert.assertTrue(
                "the factory dealt " + pairs[1] + " tables carrying two UUID columns over "
                        + FACTORY_SWEEP_RUNS + " runs, want at least " + MIN_SAME_TYPE_PAIR_TABLES,
                pairs[1] >= MIN_SAME_TYPE_PAIR_TABLES
        );
    }

    @Test
    public void testFactoryEncodesColumnsOfParquetPartitionsWithDictionaries() throws SqlException {
        // A filter of the batch engine reads the dictionaries of Parquet columns, which most types have only when their
        // column asks for them. Every type that can have one must get it in some table, on one sibling and not on the
        // other, before the partitions go to Parquet.
        final Pattern statement = Pattern.compile("ALTER TABLE (\\S+) ALTER COLUMN (\\S+) SET PARQUET\\(RLE_DICTIONARY\\)");
        final Rnd rnd = new Rnd(0x5eed, 0xd1c7);
        final ObjList<String> statements = new ObjList<>();
        final Set<String> encodedTypes = new TreeSet<>();
        for (int run = 0; run < 200; run++) {
            final FuzzConfig config = new FuzzConfig(rnd);
            final FuzzTableFactory factory = new FuzzTableFactory(config);
            for (int t = 0; t < config.getNumTables(); t++) {
                statements.clear();
                final FuzzTable primary = factory.create(rnd, "fuzz_t" + t, statements::add, () -> {
                });
                final Set<String> converted = new HashSet<>();
                final Map<String, String> encodedTables = new HashMap<>();
                for (int i = 0, n = statements.size(); i < n; i++) {
                    final String sql = statements.getQuick(i);
                    final int convert = sql.indexOf(" CONVERT PARTITION TO PARQUET ");
                    if (convert > 0) {
                        converted.add(sql.substring("ALTER TABLE ".length(), convert));
                    }
                    final Matcher matcher = statement.matcher(sql);
                    if (matcher.matches()) {
                        Assert.assertFalse(sql, converted.contains(matcher.group(1)));
                        Assert.assertNull(sql, encodedTables.put(matcher.group(2), matcher.group(1)));
                    }
                }
                for (Map.Entry<String, String> encoded : encodedTables.entrySet()) {
                    Assert.assertTrue(encoded.toString(), converted.contains(encoded.getValue()));
                    for (int i = 0, n = primary.getColumnCount(); i < n; i++) {
                        final FuzzColumn column = primary.getColumn(i);
                        if (column.getName().equals(encoded.getKey())) {
                            encodedTypes.add(column.getType().getClass().getSimpleName());
                        }
                    }
                }
            }
        }
        final Set<String> expectedTypes = new TreeSet<>();
        final ObjList<FuzzColumnType> deck = FuzzColumnTypes.shuffledDeck(rnd);
        for (int i = 0, n = deck.size(); i < n; i++) {
            expectedTypes.add(deck.getQuick(i).getClass().getSimpleName());
        }
        expectedTypes.addAll(List.of("IntKeyType", "LongKeyType", "VarcharKeyType"));
        expectedTypes.removeAll(List.of("BooleanType", "DoubleArrayType", "SymbolType"));
        Assert.assertEquals(expectedTypes, encodedTypes);
    }

    @Test
    public void testGroupByDrawsTheSetAggregates() {
        // QueryFuzzTest proves the kernels of count_distinct(), approx_count_distinct(), mode(), string_distinct_agg()
        // and min()/max() over text only over the calls GroupByClause draws, so a generator that stops drawing one of
        // them leaves its kernel unproved while the run stays green. mode() of a value other than a BOOLEAN breaks a
        // tie by legacy's map slot order, which a parallel merge reorders, so its queries compare row counts only.
        ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_bool", BooleanType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_str", StringType.INSTANCE));
        columns.add(new FuzzColumn("c_vc", VarcharKeyType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        FuzzSource source = FuzzSource.direct(new FuzzTable("t", columns, "ts"));
        Rnd rnd = new Rnd(0x5eed, 0x5e75);
        Pattern modeOfBoolean = Pattern.compile("mode\\((?:t0\\.)?c_bool\\) AS a0");
        Pattern modeOfOther = Pattern.compile("mode\\((?:t0\\.)?(?:c_int|c_str|c_vc|sym)\\) AS a0");
        Pattern textExtreme = Pattern.compile("(?:min|max)\\((?:t0\\.)?(?:c_str|c_vc|sym)\\) AS a0");
        int[] counts = new int[6];
        for (int i = 0; i < CORPUS_SIZE; i++) {
            GeneratedQuery query = GroupByClause.generate(rnd, source, null, false);
            String sql = query.sql();
            if (modeOfBoolean.matcher(sql).find() && !sql.contains(" LIMIT ")) {
                Assert.assertTrue(sql, query.deterministic());
                counts[0]++;
            }
            if (modeOfOther.matcher(sql).find()) {
                Assert.assertFalse(sql, query.deterministic());
                counts[1]++;
            }
            counts[2] += sql.contains("string_distinct_agg(") ? 1 : 0;
            counts[3] += sql.contains(" count_distinct(") ? 1 : 0;
            counts[4] += sql.contains("approx_count_distinct(") ? 1 : 0;
            counts[5] += textExtreme.matcher(sql).find() ? 1 : 0;
        }
        String[] calls = {"mode() of a BOOLEAN", "mode() of another type", "string_distinct_agg()", "count_distinct()",
                "approx_count_distinct()", "min() or max() of a text"};
        for (int i = 0; i < calls.length; i++) {
            Assert.assertTrue("the generator drew no " + calls[i] + " in " + CORPUS_SIZE + " queries", counts[i] > 0);
        }
    }

    @Test
    public void testGroupByDrawsTheHistogramAggregates() {
        // QueryFuzzTest proves the histogram kernels of approx_median() and approx_percentile() only over the calls
        // GroupByClause draws: over LONG and DOUBLE values, at the default precision and at each one. The range of a
        // DOUBLE histogram follows the order of the values, so its queries compare rows only over a source whose order
        // is stable, which a direct table is.
        ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_str", StringType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        FuzzSource source = FuzzSource.direct(new FuzzTable("t", columns, "ts"));
        Rnd rnd = new Rnd(0x5eed, 0x4d2);
        Pattern histogram = Pattern.compile("(approx_median|approx_percentile)\\(\\(abs\\(.*\\) % 1_000_000\\)::(LONG|DOUBLE)(, 0\\.[59])?(, ([0-5]))?\\) AS a0");
        boolean[] drawn = new boolean[2 * 2 * 7];
        for (int i = 0; i < CORPUS_SIZE; i++) {
            GeneratedQuery query = GroupByClause.generate(rnd, source, null, false);
            Matcher matcher = histogram.matcher(query.sql());
            if (matcher.find()) {
                Assert.assertEquals(query.sql(), matcher.group(1).equals("approx_percentile"), matcher.group(3) != null);
                if (!query.sql().contains(" LIMIT ")) {
                    Assert.assertTrue(query.sql(), query.deterministic());
                }
                final int precision = matcher.group(5) == null ? 6 : Integer.parseInt(matcher.group(5));
                drawn[((matcher.group(1).equals("approx_median") ? 0 : 1) * 2 + (matcher.group(2).equals("LONG") ? 0 : 1)) * 7 + precision] = true;
            }
        }
        for (int i = 0; i < drawn.length; i++) {
            Assert.assertTrue("the generator drew no " + (i / 14 == 0 ? "approx_median()" : "approx_percentile()") + " of a "
                    + ((i / 7) % 2 == 0 ? "LONG" : "DOUBLE") + (i % 7 == 6 ? " at the default precision" : " at precision " + i % 7)
                    + " in " + CORPUS_SIZE + " queries", drawn[i]);
        }
    }

    @Test
    public void testGroupByLeavesTheInputOrderOfAnIndexedFilterOpen() {
        Pattern aggregate = Pattern.compile("(?:^SELECT (?:DISTINCT )?|, )(?:arg_max|arg_min|haversine_dist_deg|string_agg|string_distinct_agg)\\(");
        Pattern column = Pattern.compile("\\b(?:sym|c_dbl|c_int|c_str|ts)\\b");
        Pattern function = Pattern.compile("(?:abs|length|lower|upper)\\(");
        int[] counts = new int[7];
        for (boolean primaryIndexed : new boolean[]{false, true}) {
            for (boolean shadowIndexed : new boolean[]{false, true}) {
                FuzzSource source = indexOrderSource(primaryIndexed, shadowIndexed);
                Rnd rnd = new Rnd(0x5eed, 0x1d0);
                for (int i = 0; i < 6 * CORPUS_SIZE; i++) {
                    long s0 = rnd.getSeed0();
                    long s1 = rnd.getSeed1();
                    GeneratedQuery query = GroupByClause.generate(rnd, source, null, false);
                    String sql = query.sql();
                    Matcher match = aggregate.matcher(sql);
                    if (sql.contains(" LIMIT ") || !match.find()) {
                        continue;
                    }
                    String projection = sql.substring(0, match.start());
                    if (projection.contains("bork_")) {
                        continue;
                    }
                    int keyCount = 0;
                    int rowKeys = 0;
                    if (!projection.isEmpty()) {
                        String keyProjection = projection.startsWith("SELECT DISTINCT ")
                                ? projection.substring("SELECT DISTINCT ".length())
                                : projection.substring("SELECT ".length());
                        String[] keys = keyProjection.split(" AS e[01](?:, |$)");
                        keyCount = keys.length;
                        for (String key : keys) {
                            if (column.matcher(key).find()) {
                                rowKeys++;
                            }
                        }
                    }
                    boolean expected = rowKeys > 0 || !sql.contains(" WHERE ") || !(primaryIndexed || shadowIndexed);
                    Assert.assertEquals(sql, expected, query.deterministic());
                    // Rendering the same tree with binds preserves both the oracle choice and the generator draws.
                    Rnd bindRnd = new Rnd(s0, s1);
                    GeneratedQuery bound = GroupByClause.generate(bindRnd, source, new BindContext(new Rnd(s0, s1), 100), false);
                    Assert.assertEquals(bound.sql(), expected, bound.deterministic());
                    Assert.assertEquals(rnd.getSeed0(), bindRnd.getSeed0());
                    Assert.assertEquals(rnd.getSeed1(), bindRnd.getSeed1());
                    if (primaryIndexed && sql.contains(" WHERE ")) {
                        if (keyCount == 0) {
                            counts[0]++;
                        } else if (rowKeys == 0) {
                            counts[1]++;
                            if (projection.contains(")::")) {
                                counts[2]++;
                            }
                            if (function.matcher(projection).find()) {
                                counts[3]++;
                            }
                            if (projection.contains(" + ") || projection.contains(" - ") || projection.contains(" * ")) {
                                counts[4]++;
                            }
                        } else {
                            counts[rowKeys == keyCount ? 5 : 6]++;
                        }
                    }
                }
            }
        }
        String[] shapes = {"no keys", "constant keys", "constant casts", "constant functions", "constant arithmetic", "column-dependent keys", "mixed keys"};
        for (int i = 0; i < counts.length; i++) {
            Assert.assertTrue("no filtered order-following aggregate with " + shapes[i], counts[i] > 0);
        }
    }

    @Test
    public void testGroupByTracksIndexOrderThroughSubqueriesAndCtes() {
        for (boolean primaryIndexed : new boolean[]{false, true}) {
            FuzzSource base = indexOrderSource(primaryIndexed, !primaryIndexed);
            assertWrappedIndexOrder(base, "SELECT * FROM t)", true, false);
            assertWrappedIndexOrder(base, "SELECT sym AS r0", true, false);
            assertWrappedIndexOrder(base, "SELECT c_dbl AS r0", false, false);
            assertWrappedIndexOrder(base, "WHERE sym IS NOT NULL)", true, true);
            assertWrappedIndexOrder(base, "WHERE sym IS NULL)", true, false);
            assertWrappedIndexOrder(base, "WHERE c_dbl IS NOT NULL)", true, false);
            assertWrappedIndexOrder(base, "WHERE sym IS NOT NULL LIMIT", false, false);
        }
    }

    @Test
    public void testIdentifierKeySlotDrawFollowsTheTable() {
        // GroupByClause and SampleByClause each hold one identifier slot in
        // their key-kind option list, and both fill it from
        // ExpressionGenerator.pickIdentifierKind rather than drawing one of
        // UUID, IPv4 and LONG256 blind. This pin drives THOSE TWO PICKERS,
        // which is the wiring testIdentifierKeySlotLandsOnARealColumn cannot
        // see: that pin calls pickIdentifierKind itself, so dropping
        // ColumnKind.randomIdentifier back into either option list orphans the
        // table-aware picker -- restoring the whole defect -- and leaves it
        // green. Both pickers are public so this one can reach them.
        //
        // The fixture carries exactly ONE identifier type: an IPv4 column, no
        // UUID and no LONG256. That makes the assertion exact and spares it a
        // rate and a threshold -- a picker that follows the table can only ever
        // answer IPV4, while a blind draw answers UUID or LONG256 two times in
        // three and so fails within the first handful of identifier draws.
        // The shared columns() fixture cannot serve here: it carries all three
        // identifier types, so every kind a blind draw can produce is one it
        // really has a column of.
        ObjList<FuzzColumn> columns = oneIdentifierTypeColumns();
        Rnd rnd = new Rnd(0x5eed, 0xdec4);
        ExpressionGenerator gen = new ExpressionGenerator(rnd, columns, null, 2);
        int groupByDraws = 0;
        int groupByOffTable = 0;
        int sampleByDraws = 0;
        int sampleByOffTable = 0;
        for (int i = 0; i < IDENTIFIER_KEY_SLOT_PICKER_DRAWS; i++) {
            ColumnKind groupByKind = GroupByClause.pickGroupableKind(rnd, gen);
            if (groupByKind.isIdentifier()) {
                groupByDraws++;
                if (groupByKind != ColumnKind.IPV4) {
                    groupByOffTable++;
                }
            }
            ColumnKind sampleByKind = SampleByClause.pickGroupableKind(rnd, gen);
            if (sampleByKind.isIdentifier()) {
                sampleByDraws++;
                if (sampleByKind != ColumnKind.IPV4) {
                    sampleByOffTable++;
                }
            }
        }
        // An option list that stopped offering an identifier kind at all would
        // satisfy the two assertions below for free, so demand the sample
        // actually held identifier draws first.
        Assert.assertTrue(
                "the GROUP BY key-kind picker drew no identifier kind at all over "
                        + IDENTIFIER_KEY_SLOT_PICKER_DRAWS + " draws",
                groupByDraws > 0
        );
        Assert.assertTrue(
                "the SAMPLE BY key-kind picker drew no identifier kind at all over "
                        + IDENTIFIER_KEY_SLOT_PICKER_DRAWS + " draws",
                sampleByDraws > 0
        );
        Assert.assertEquals(
                "the GROUP BY key-kind picker drew an identifier kind the table carries no column of "
                        + groupByOffTable + " times out of " + groupByDraws + " identifier draws",
                0, groupByOffTable
        );
        Assert.assertEquals(
                "the SAMPLE BY key-kind picker drew an identifier kind the table carries no column of "
                        + sampleByOffTable + " times out of " + sampleByDraws + " identifier draws",
                0, sampleByOffTable
        );
    }

    @Test
    public void testIdentifierKeySlotLandsOnARealColumn() throws SqlException {
        // A GROUP BY or SAMPLE BY key slot that asks for "an identifier" has to
        // reach a real UUID, IPv4 or LONG256 COLUMN. A literal in that slot
        // buckets the whole table into one row and exercises nothing.
        //
        // This pin calls pickIdentifierKind itself and measures the FILL RATE
        // the whole generateOfKind path reaches over the tables the factory
        // really deals; testIdentifierKeySlotDrawFollowsTheTable covers the
        // other half, that the two clause pickers still route their identifier
        // slot through it. Neither implies the other: a leaf that stopped
        // preferring a real column would sink the rate below with the wiring
        // pin green, and an option list that went back to a blind draw would
        // fail the wiring pin while this sweep, driving the picker directly,
        // never notices.
        //
        // Giving UUID, IPv4 and LONG256 a kind each is what made the ordering
        // defects above findable and it stands, but a concrete kind matches
        // only its own columns: of the tables FuzzTableFactory deals, 41% carry
        // exactly one of the three types and 18% carry none, so a picker
        // drawing one of the three blind sent the slot to a kind the table had
        // no column of most of the time, and generateLeafOfKind answered with a
        // constant. ExpressionGenerator.pickIdentifierKind draws among the
        // kinds the table carries instead.
        //
        // Both rates over this sweep: the blind uniform draw fills 26.60% of
        // the slots at the pinned seed (25.30%..27.11% over 400 sweeps of two
        // seed families -- Rnd(0x5eed + i, 0xdec4 + i) and seed pairs drawn
        // from Rnd(1, 2)), the table-aware draw 49.22% (47.62%..50.33% over
        // 1_000 sweeps of the same families). The floor sits at 40: it leaves
        // 1.19x of headroom under the leanest table-aware sweep and still fails
        // a return to the blind draw by 1.47x.
        //
        // The kind assertion guards the other half of the fix. Restoring the
        // fill rate DOWNSTREAM instead -- letting generateLeafOfKind hand back a
        // column of whichever identifier kind the table happens to carry --
        // reaches the same 49%, but then 22.6% of the draws come back as a
        // column of a kind other than the one asked for. That breaks the promise
        // generateOfKind makes to its caller, and
        // PredicateGenerator.appendComparison rests on it: it draws both
        // operands of a comparison from one kind, and the three identifier types
        // are mutually incomparable. Today every comparison kind is anchored on
        // a real column, so that variant emits no cross-type comparison as the
        // generators stand; hand it a kind drawn blind, as this slot's picker
        // does, and 23_770 of 107_628 comparisons come out cross-type --
        // c_uuid < '128.0.0.0', the exact noise the split removed.
        int[] counts = countIdentifierKeySlotFills(new Rnd(0x5eed, 0xdec4));
        Assert.assertEquals(
                "the key slot produced " + counts[2] + " expressions of an identifier kind other than the one drawn",
                0, counts[2]
        );
        Assert.assertTrue(
                "identifier key slots landed on a real column " + counts[1] + " times out of " + counts[0]
                        + ", want at least " + MIN_IDENTIFIER_KEY_SLOT_FILL_PCT + "%",
                100L * counts[1] >= (long) MIN_IDENTIFIER_KEY_SLOT_FILL_PCT * counts[0]
        );
    }

    @Test
    public void testIntervalInBindsTheText() {
        final Rnd rnd = new Rnd(0x5eed, 0xf117e5);
        final StringSink corpus = new StringSink();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.put(new PredicateGenerator(rnd, 2).generate(columns(), null, new BindContext(rnd, 50))).put('\n');
        }
        Assert.assertTrue(
                "the generator bound no interval text in " + CORPUS_SIZE + " predicates",
                Pattern.compile("ts(?:::(?:TIMESTAMP_NS|DATE))? (?:NOT )?IN :b\\d+").matcher(corpus).find()
        );
    }

    @Test
    public void testIntervalInRunsOverTheColumnAndItsCasts() {
        assertCorpusMatches("interval IN over the column", Pattern.compile("ts (?:NOT )?IN '2024"));
        assertCorpusMatches("interval IN over a TIMESTAMP_NS cast", Pattern.compile("ts::TIMESTAMP_NS (?:NOT )?IN '2024"));
        assertCorpusMatches("interval IN over a DATE cast", Pattern.compile("ts::DATE (?:NOT )?IN '2024"));
        assertCorpusMatches("NOT IN over interval text", Pattern.compile("NOT IN '2024"));
    }

    @Test
    public void testIntervalInSpellsEveryTickExpressionForm() {
        final String[][] forms = {
                {"a year", "IN '2024'"},
                {"a month", "IN '2024-0\\d'"},
                {"a day", "IN '2024-0\\d-\\d\\d'"},
                {"an hour", "IN '2024-0\\d-\\d\\dT\\d\\d'"},
                {"a microsecond", "IN '2024-0\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d\\.000000Z'"},
                {"a duration", "IN '2024-0\\d-\\d\\dT\\d\\d:\\d\\d;\\d+[smhd]'"},
                {"a repeating interval within the JIT IN list threshold", ";\\d+m;1d;[1-9]'"},
                {"a repeating interval past the JIT IN list threshold", ";\\d+m;1d;1[1-4]'"},
                {"a workday filter", "IN '2024-0\\d(?:-\\d\\d)?#workday'"},
                {"a day-of-week filter", "IN '2024-0\\d(?:-\\d\\d)?#(?:Mon|Sat)'"},
                {"a bracket range", "IN '2024-0\\d-\\[\\d\\d\\.\\.\\d\\d]'"},
                {"a bracket list", "IN '2024-0\\d-\\[\\d\\d,\\d\\d]'"}
        };
        for (String[] form : forms) {
            assertCorpusMatches("interval IN over " + form[0], Pattern.compile(form[1]));
        }
    }

    @Test
    public void testIntervalInSpellsTheListForms() {
        assertCorpusMatches("parenthesised interval text", Pattern.compile("IN \\('2024[^',]*'\\)"));
        assertCorpusMatches("list of quoted points", Pattern.compile("IN \\('2024[^']*', '2024[^']*'"));
        assertCorpusMatches("interval IN over NULL", Pattern.compile("IN NULL"));
        assertCorpusMatches("interval IN over a parenthesised NULL", Pattern.compile("IN \\(NULL\\)"));
    }

    @Test
    public void testIPv4ComparesWithOrderingOperator() {
        // ipv4Col < ipv4Col2 is the shape issue 7547 reported, and the two
        // operands have to be DISTINCT columns for the corpus to hold it --
        // see orderingOverColumns for why a self-comparison is worth nothing.
        assertCorpusMatches("IPv4 ordering over two columns", orderingOverColumns("c_ip", "c_ip2"));
        // The other operand shape: a literal reaches the serializer as an i32
        // immediate rather than a column load, and both halves of the ordering
        // expansion re-traverse whatever they are given.
        assertCorpusMatches("IPv4 ordering against a literal", orderingAgainstLiteral("c_ip", IPV4_LITERAL));
    }

    @Test
    public void testIPv4LiteralKeepsTheJitEligibleSpelling() {
        // 'x.x.x.x' reaches the filter compiler as an i32 immediate;
        // 'x.x.x.x'::IPv4 is a function node it declines, so a corpus of only
        // the cast form would never compile an IPv4 predicate at all.
        assertCorpusMatches("bare quoted IPv4 literal", Pattern.compile(IPV4_LITERAL));
    }

    @Test
    public void testIPv4OrderingNestsInsideEquality() {
        // The crashing shape's IPv4 half. IPv4 and CHAR reach two separate
        // ordering expansions in the serializer, so one of them alone leaves
        // the other's rewind unexercised.
        assertCorpusMatches("nested IPv4 ordering comparison", nestedOrderingOver("c_ip"));
    }

    @Test
    public void testNarrowingDecimalCastFiltersALimitOverASpliceJoin() {
        // The shape of the order oracle's reference that fails past the rows the statement reads (seeds
        // 513372943510416, 1795693371286): a LIMIT over a SPLICE JOIN on keys, whose rows have no order, filtered by a
        // cast of a SHORT column to a DECIMAL too narrow for some of its values. The oracle reads the LIMIT's whole
        // input, the cast of a row past the ones the LIMIT keeps fails, and QueryRunner compares the engines' rows with
        // each other instead, see QueryFuzzTest#testOrderReferenceFailingPastTheLimitComparesTheEngines.
        final ObjList<FuzzColumn> leftColumns = new ObjList<>();
        leftColumns.add(new FuzzColumn("k", IntType.INSTANCE));
        leftColumns.add(new FuzzColumn("c_short", ShortType.INSTANCE));
        // a comparison of DECIMALs, which the cast fills, draws its kind from a column of the table
        leftColumns.add(new FuzzColumn("c_dec", new DecimalType(18, 3)));
        leftColumns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        final ObjList<FuzzColumn> rightColumns = new ObjList<>();
        rightColumns.add(new FuzzColumn("k", IntType.INSTANCE));
        rightColumns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        final FuzzTable left = new FuzzTable("l", leftColumns, "ts");
        final FuzzTable right = new FuzzTable("r", rightColumns, "ts");
        final Pattern limitedSplice = Pattern.compile(" SPLICE JOIN \\S+ b ON .* LIMIT \\d+$");
        // a cast whose operand nests parentheses one deep
        final Pattern cast = Pattern.compile("\\((?:[^()]|\\([^()]*\\))*\\)::DECIMAL\\((\\d+), (\\d+)\\)");
        final Rnd rnd = new Rnd(0x5eed, 0x5b11ce);
        int narrowing = 0;
        for (int i = 0; i < SPLICE_CORPUS_SIZE; i++) {
            final String sql = TemporalJoinClause.generate(rnd, left, right, null, false).sql();
            final int where = sql.indexOf(" WHERE ");
            if (where >= 0 && limitedSplice.matcher(sql).find()) {
                final Matcher matcher = cast.matcher(sql).region(where, sql.length());
                while (matcher.find()) {
                    // of the SHORT column, to a DECIMAL with fewer integer digits than the five of a SHORT
                    if (matcher.group().contains("a.c_short") && Integer.parseInt(matcher.group(1)) - Integer.parseInt(matcher.group(2)) < 5) {
                        narrowing++;
                        break;
                    }
                }
            }
        }
        Assert.assertTrue("no narrowing DECIMAL cast filters a LIMIT over a SPLICE JOIN in " + SPLICE_CORPUS_SIZE + " queries", narrowing > 0);
    }

    @Test
    public void testNestedComparisonMeetsABooleanColumn() {
        // A nested comparison against a plain BOOLEAN operand, rather than
        // against another comparison or a boolean constant. The constant is the
        // shape that declines JIT; a column keeps the whole predicate on the
        // compiled filter, so both belong in the corpus.
        assertCorpusMatches(
                "nested comparison against a BOOLEAN column",
                Pattern.compile("c_bool (?:=|!=) " + NESTED_COMPARISON
                        + "|" + NESTED_COMPARISON + " (?:=|!=) c_bool")
        );
    }

    @Test
    public void testNestedComparisonRidesUnderNot() {
        // appendPredicate composes NOT / AND / OR above whatever the leaf
        // produces, so the nested comparison reaches those positions for free.
        // Pin it anyway: "for free" is exactly the kind of claim a later change
        // to the leaf dispatch can quietly break.
        assertCorpusMatches(
                "nested comparison under NOT",
                Pattern.compile("NOT \\(" + NESTED_COMPARISON + " (?:=|!=) ")
        );
    }

    @Test
    public void testNotInPredicate() {
        assertCorpusMatches("NOT IN predicate", Pattern.compile("NOT IN \\("));
    }

    @Test
    public void testSetOperationBindFormDrawsTheSameRandomSequence() {
        // QueryFuzzDriver regenerates a query with a BindContext from the same
        // rnd state and needs the same query back, so building the bind form
        // must not draw anything extra, whichever spelling a time constant takes.
        Rnd literalRnd = new Rnd(SET_OPERATION_SEED0, SET_OPERATION_SEED1);
        Rnd bindRnd = new Rnd(SET_OPERATION_SEED0, SET_OPERATION_SEED1);
        ObjList<FuzzTable> tables = setOperationTables();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            GeneratedQuery literal = SetOperationClause.generate(literalRnd, tables, null, false);
            SetOperationClause.generate(bindRnd, tables, new BindContext(new Rnd(i, i), 50), false);
            String message = "query " + i + " [seeds=" + SET_OPERATION_SEED0 + ", " + SET_OPERATION_SEED1 + "]: " + literal.sql();
            Assert.assertEquals(message, literalRnd.getSeed0(), bindRnd.getSeed0());
            Assert.assertEquals(message, literalRnd.getSeed1(), bindRnd.getSeed1());
        }
    }

    @Test
    public void testSetOperationBindsTimeAsText() {
        // A comparison reads text at the precision it spells in a DATE branch as
        // over the set's column, so the optimiser pushes a filter over a STRING or
        // VARCHAR parameter into every branch; the bind form must reach that with
        // each operator, over sets that mix DATE with both timestamp precisions,
        // and with text at and finer than a DATE's precision.
        for (String type : new String[]{"STRING", "VARCHAR"}) {
            assertSetOperationBindCorpusMatches("ordering against a " + type + " parameter",
                    "\\bv (?:=|!=|<|<=|>|>=) :b\\d+::" + type + "\\b");
            assertSetOperationBindCorpusMatches("BETWEEN a " + type + " parameter", "\\bv BETWEEN :b\\d+::" + type + " AND ");
            assertSetOperationBindCorpusMatches("IN list of a " + type + " parameter",
                    "\\bv (?:NOT )?IN \\((?:[^()\\n]*, )?:b\\d+::" + type + "\\b");
        }
        final String date = "(?=.*SELECT (?:ts::DATE|c_date) v\\d?, k id)";
        final String micros = "(?=.*SELECT ts v\\d?, k id)";
        final String nanos = "(?=.*SELECT ts::TIMESTAMP_NS v\\d?, k id)";
        assertSetOperationBindCorpusMatches("text parameter over DATE beside TIMESTAMP", TEMPORAL_SET + date + micros + ".*" + TEXT_PARAMETER_FILTER);
        assertSetOperationBindCorpusMatches("text parameter over DATE beside TIMESTAMP_NS", TEMPORAL_SET + date + nanos + ".*" + TEXT_PARAMETER_FILTER);
        assertSetOperationBindCorpusMatches("text parameter over DATE, TIMESTAMP and TIMESTAMP_NS",
                TEMPORAL_SET + date + micros + nanos + ".*" + TEXT_PARAMETER_FILTER);
        // text spelled in milliseconds, microseconds and nanoseconds, bound against a set with a DATE branch
        for (int digits : new int[]{3, 6, 9}) {
            assertSetOperationBindCorpusMatches("text parameter of " + digits + " fraction digits over a DATE branch",
                    TEMPORAL_SET + date + ".*" + TEXT_PARAMETER_FILTER + ".* --.* b\\1=2024-01-0\\dT\\d\\d:\\d\\d:\\d\\d\\.\\d{" + digits + "}Z(?: |$)");
        }
    }

    @Test
    public void testSetOperationBranchesSelectEveryType() {
        String[] terms = {
                "sym", "sym::STRING", "vk", "c_str", "c_char", "c_uuid", "c_ip",
                "ts", "ts::TIMESTAMP_NS", "ts::DATE", "c_date",
                "k::BYTE", "k::SHORT", "k", "lk", "k::FLOAT", "lk::DOUBLE", "null"
        };
        for (String term : terms) {
            assertSetOperationCorpusMatches("branch selecting " + term, Pattern.compile("SELECT " + Pattern.quote(term) + " v\\d?, "));
        }
    }

    @Test
    public void testSetOperationCarriesItsFencedForm() {
        // QueryRunner compares each set operation with its fenced form, so the
        // fenced form must differ only by the LIMIT before the set's closing
        // parenthesis, which the set's alias or the CTE's query follows.
        Rnd rnd = new Rnd(SET_OPERATION_SEED0, SET_OPERATION_SEED1);
        ObjList<FuzzTable> tables = setOperationTables();
        Pattern fence = Pattern.compile(" LIMIT 1_000_000\\) (?:u |SELECT )");
        for (int i = 0; i < CORPUS_SIZE; i++) {
            GeneratedQuery query = SetOperationClause.generate(rnd, tables, null, false);
            String message = "query " + i + " [seeds=" + SET_OPERATION_SEED0 + ", " + SET_OPERATION_SEED1 + "]: " + query.sql();
            Assert.assertNotNull(message, query.fencedSql());
            Matcher matcher = fence.matcher(query.fencedSql());
            Assert.assertTrue(message, matcher.find());
            Assert.assertFalse(message, matcher.find());
            Assert.assertEquals(message, query.sql(), query.fencedSql().replace(" LIMIT 1_000_000)", ")"));
        }
    }

    @Test
    public void testSetOperationChainsTwoSymbolBranchesAheadOfAnother() {
        // The UNION of the first two branches carries SYMBOL as STRING, and the
        // set has to unify the third branch with SYMBOL rather than STRING.
        // SetOperationClause draws this chain on purpose: 2_389 of the pinned
        // corpus's 20_000 queries. Random terms alone spell it 7 times, so the
        // floor of 5% fails a generator that stops drawing it on purpose.
        assertSetOperationCorpusShare(
                "UNION chains of two SYMBOL branches ahead of another type",
                Pattern.compile("SELECT sym" + SET_BRANCH_REST + " UNION(?: ALL)? SELECT sym" + SET_BRANCH_REST
                        + " UNION(?: ALL)? SELECT (?!sym )")
        );
    }

    @Test
    public void testSetOperationEmitsEveryOperator() {
        for (String operator : new String[]{"UNION", "UNION ALL", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"}) {
            assertSetOperationCorpusMatches(operator, Pattern.compile(" " + operator + " SELECT "));
        }
    }

    @Test
    public void testSetOperationFiltersThePromotedColumn() {
        assertSetOperationCorpusMatches("text comparison against a timestamp prefix",
                Pattern.compile("\\bv (?:=|!=|<|<=|>|>=) '2024-01-0\\d(?:T\\d\\d)?'"));
        assertSetOperationCorpusMatches("ordering against a full timestamp",
                Pattern.compile("\\bv (?:<|<=|>|>=) '2024-01-0\\dT\\d\\d:\\d\\d:00\\.000000Z'"));
        // a branch of a coarser precision rounds a time a nanosecond, microsecond or millisecond off the tables' grid,
        // and reads a time on the grid spelled at a DATE's or a TIMESTAMP_NS's precision
        for (String time : new String[]{
                ":00:00.000000001Z", ":29:59.999999999Z", ":30:00.000001Z", ":59:59.999999Z", ":30:00.001Z", ":29:59.999Z",
                ":15:00.000Z", ":00:00.000000000Z"
        }) {
            assertSetOperationCorpusMatches("comparison against " + time,
                    Pattern.compile("\\bv (?:=|!=|<|<=|>|>=) '2024-01-0\\dT\\d\\d" + Pattern.quote(time) + '\''));
            assertSetOperationCorpusMatches("BETWEEN bound " + time, Pattern.compile("\\bv BETWEEN '2024-01-0\\dT\\d\\d" + Pattern.quote(time) + '\''));
        }
        assertSetOperationCorpusMatches("ordering against a VARCHAR time",
                Pattern.compile("\\bv (?:=|!=|<|<=|>|>=) '2024-01-0\\dT[^']+'::VARCHAR"));
        assertSetOperationCorpusMatches("BETWEEN a VARCHAR time", Pattern.compile("\\bv BETWEEN '2024-01-0\\dT[^']+'::VARCHAR AND "));
        assertSetOperationCorpusMatches("IN list of a VARCHAR time",
                Pattern.compile("\\bv (?:NOT )?IN \\((?:[^()\\n]*, )?'2024-01-0\\dT[^']+'::VARCHAR"));
        assertSetOperationCorpusMatches("IN list", Pattern.compile("\\bv (?:NOT )?IN \\("));
        assertSetOperationCorpusMatches("LIKE", Pattern.compile("\\bv (?:NOT )?LIKE '"));
        assertSetOperationCorpusMatches("IS NULL", Pattern.compile("\\bv IS (?:NOT )?NULL"));
        assertSetOperationCorpusMatches("BETWEEN", Pattern.compile("\\bv BETWEEN "));
        assertSetOperationCorpusMatches("timestamp_floor", Pattern.compile("timestamp_floor\\('[^']+', (?:u\\.)?v\\) = "));
        assertSetOperationCorpusMatches("hour", Pattern.compile("hour\\((?:u\\.)?v\\) "));
        assertSetOperationCorpusMatches("time read as a LONG", Pattern.compile("\\bv::LONG (?:=|!=|<|<=|>|>=) \\d"));
        assertSetOperationCorpusMatches("time read as text", Pattern.compile("\\bv::STRING (?:NOT )?LIKE '"));
        assertSetOperationCorpusMatches("filter over the promoted column in a CTE",
                Pattern.compile("^WITH u AS \\(.* FROM u WHERE [^\\n]*\\bv ", Pattern.MULTILINE));
    }

    @Test
    public void testSetOperationJoinsOnThePromotedColumn() {
        assertSetOperationCorpusMatches("set before an INNER JOIN", Pattern.compile("\\) u JOIN \\w+ x ON "));
        assertSetOperationCorpusMatches("set before a LEFT JOIN", Pattern.compile("\\) u LEFT JOIN \\w+ x ON "));
        assertSetOperationCorpusMatches("set after an INNER JOIN", Pattern.compile(" x JOIN \\(SELECT "));
        assertSetOperationCorpusMatches("set after a LEFT JOIN", Pattern.compile(" x LEFT JOIN \\(SELECT "));
        assertSetOperationCorpusMatches("join keyed on the promoted column", Pattern.compile(" ON u\\.v = x\\.(?:sym|vk)\\b"));
        assertSetOperationCorpusMatches("ON filter over the promoted column", Pattern.compile(" ON u\\.id = x\\.k AND [^\\n]*\\bu\\.v "));
    }

    @Test
    public void testSetOperationLeadsWithTheDesignatedTimestampBesideAnotherPrecision() {
        // The optimiser rewrites a filter over a set column that mixes the
        // designated timestamp with another precision into each branch at the
        // branch's precision, and pushes one into a NULL branch as false; a
        // UNION returns every row either branch keeps, so it shows any branch
        // filter that means something else. SetOperationClause draws this lead
        // on purpose: 2_775
        // of the pinned corpus's 20_000 queries. Random terms alone spell it 405
        // times, under the floor of 5%.
        assertSetOperationCorpusShare(
                "UNION chains led by the designated timestamp beside its TIMESTAMP_NS or DATE cast or NULL",
                Pattern.compile("SELECT (?:ts" + SET_BRANCH_REST + " UNION(?: ALL)? SELECT (?:ts::TIMESTAMP_NS|ts::DATE|null)"
                        + "|ts::(?:TIMESTAMP_NS|DATE)" + SET_BRANCH_REST + " UNION(?: ALL)? SELECT ts) v1, ")
        );
    }

    @Test
    public void testSetOperationUnifiesSymbolWithTimestamp() {
        assertSetOperationCorpusMatches("SYMBOL branch ahead of a TIMESTAMP branch",
                Pattern.compile("SELECT sym" + SET_BRANCH_REST + SET_OPERATOR + "SELECT ts v\\d, "));
        assertSetOperationCorpusMatches("TIMESTAMP branch ahead of a SYMBOL branch",
                Pattern.compile("SELECT ts" + SET_BRANCH_REST + SET_OPERATOR + "SELECT sym v\\d, "));
        assertSetOperationCorpusMatches("TIMESTAMP branch beside a TIMESTAMP_NS branch",
                Pattern.compile("SELECT ts" + SET_BRANCH_REST + SET_OPERATOR + "SELECT ts::TIMESTAMP_NS v\\d, "));
        assertSetOperationCorpusMatches("SHORT branch beside a DOUBLE branch",
                Pattern.compile("SELECT k::SHORT" + SET_BRANCH_REST + SET_OPERATOR + "SELECT lk::DOUBLE v\\d, "));
    }

    @Test
    public void testSymbolComparesAgainstNegativeUnquotedNumber() {
        assertCorpusMatches(
                "SYMBOL against a negative unquoted number",
                Pattern.compile("sym (=|!=) -\\d|-\\d+ (=|!=) sym")
        );
    }

    @Test
    public void testUuidComparesWithOrderingOperator() {
        // uuidCol > uuidCol2 is the shape issue 7546 crashed the JVM on.
        assertCorpusMatches("UUID ordering over two columns", orderingOverColumns("c_uuid", "c_uuid2"));
        assertCorpusMatches("UUID ordering against a literal", orderingAgainstLiteral("c_uuid", UUID_LITERAL));
    }

    private static void assertWrappedIndexOrder(
            FuzzSource base,
            String innerSql,
            boolean exposesIndex,
            boolean hasIndexFilter
    ) {
        Rnd wrappers = new Rnd(0x5eed, 0x1d0);
        FuzzSource[] sources = null;
        for (int i = 0; i < 512; i++) {
            long s0 = wrappers.getSeed0();
            long s1 = wrappers.getSeed1();
            FuzzSource subquery = FuzzSource.subquery(wrappers, base);
            if (subquery.getFromSql().contains(innerSql)) {
                sources = new FuzzSource[]{subquery, FuzzSource.cte(new Rnd(s0, s1), base, 0)};
                break;
            }
        }
        Assert.assertNotNull(innerSql, sources);
        Pattern keyless = Pattern.compile("^SELECT (?:arg_max|arg_min|haversine_dist_deg|string_agg|string_distinct_agg)\\(");
        for (FuzzSource source : sources) {
            String from = " AS a0 FROM " + source.getFromSql();
            boolean[] seen = new boolean[2];
            Rnd rnd = new Rnd(0x5eed, 0x1d0);
            for (int i = 0; i < 512 && !(seen[0] && seen[1]); i++) {
                GeneratedQuery query = GroupByClause.generate(rnd, source, null, false);
                String outer = query.sql().substring(source.getPrefixSql().length());
                int pos = outer.indexOf(from);
                if (pos < 0 || !keyless.matcher(outer).find()) {
                    continue;
                }
                String tail = outer.substring(pos + from.length());
                if (tail.contains(" LIMIT ")) {
                    continue;
                }
                boolean hasWhere = tail.contains(" WHERE ");
                Assert.assertEquals(query.sql(), !(hasIndexFilter || (hasWhere && exposesIndex)), query.deterministic());
                seen[hasWhere ? 1 : 0] = true;
            }
            Assert.assertTrue(innerSql, seen[0] && seen[1]);
        }
    }

    private static void assertCorpusMatches(String what, Pattern pattern) {
        String corpus = generateCorpus();
        Assert.assertTrue(
                "the generator produced no " + what + " in " + CORPUS_SIZE + " predicates",
                pattern.matcher(corpus).find()
        );
    }

    private static void assertSetOperationBindCorpusMatches(String what, String regex) {
        Assert.assertTrue(
                "the set-operation generator's bind form produced no " + what + " in " + CORPUS_SIZE
                        + " queries [seeds=" + SET_OPERATION_SEED0 + ", " + SET_OPERATION_SEED1 + ']',
                Pattern.compile(regex, Pattern.MULTILINE).matcher(SET_OPERATION_BIND_CORPUS).find()
        );
    }

    private static void assertSetOperationCorpusMatches(String what, Pattern pattern) {
        Assert.assertTrue(
                "the set-operation generator produced no " + what + " in " + CORPUS_SIZE
                        + " queries [seeds=" + SET_OPERATION_SEED0 + ", " + SET_OPERATION_SEED1 + ']',
                pattern.matcher(SET_OPERATION_CORPUS).find()
        );
    }

    private static void assertSetOperationCorpusShare(String what, Pattern pattern) {
        Matcher matcher = pattern.matcher(SET_OPERATION_CORPUS);
        int count = 0;
        while (matcher.find()) {
            count++;
        }
        Assert.assertTrue(
                "the set-operation generator produced " + count + ' ' + what + " in " + CORPUS_SIZE
                        + " queries, want at least 5% [seeds=" + SET_OPERATION_SEED0 + ", " + SET_OPERATION_SEED1 + ']',
                20L * count >= CORPUS_SIZE
        );
    }

    private static ObjList<FuzzColumn> columns() {
        ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_char", CharType.INSTANCE));
        columns.add(new FuzzColumn("c_bool", BooleanType.INSTANCE));
        // Two IPv4 and two UUID columns, because the ordering defects these
        // pins stand for are both two-column shapes and one column per type
        // cannot spell them. Adding a column reweights every draw the generator
        // makes, so the whole corpus shifts, but every other pin in this class
        // keeps a wide margin at the new distribution; the thinnest is "nested
        // comparison under NOT" at 176 matches over the 20_000-predicate
        // corpus.
        //
        // Hand-building the fixture pins what PredicateGenerator can spell, not
        // what QueryFuzzTest's corpus contains.
        // testFactoryDealsSameTypeColumnPairs pins the second half: that
        // FuzzTableFactory really deals a table carrying a same-type pair.
        columns.add(new FuzzColumn("c_ip", IPv4Type.INSTANCE));
        columns.add(new FuzzColumn("c_ip2", IPv4Type.INSTANCE));
        columns.add(new FuzzColumn("c_uuid", UuidType.INSTANCE));
        columns.add(new FuzzColumn("c_uuid2", UuidType.INSTANCE));
        columns.add(new FuzzColumn("c_l256", Long256Type.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return columns;
    }

    /**
     * Drives {@link #IDENTIFIER_KEY_SLOT_DRAWS_PER_TABLE} identifier key-slot
     * draws over every table of a {@link #FACTORY_SWEEP_RUNS} sweep, the way
     * {@code GroupByClause} and {@code SampleByClause} fill their key slots:
     * {@link ExpressionGenerator#pickIdentifierKind} settles the kind, then
     * {@link ExpressionGenerator#generateOfKind} builds the expression.
     * <p>
     * Returns {@code {draws, draws that produced a column ref, draws whose
     * expression kind differs from the kind drawn}}. The third counter is the
     * type-coherence check: {@code generateOfKind(kind)} owes its caller an
     * expression OF that kind, whether the table carries a column of it or not.
     */
    private static int[] countIdentifierKeySlotFills(Rnd rnd) throws SqlException {
        int[] counts = new int[3];
        for (int run = 0; run < FACTORY_SWEEP_RUNS; run++) {
            FuzzConfig config = new FuzzConfig(rnd);
            FuzzTableFactory factory = new FuzzTableFactory(config);
            for (int t = 0; t < config.getNumTables(); t++) {
                ObjList<FuzzColumn> dealt = factory.create(rnd, "fuzz_t" + t, sql -> {
                }, () -> {
                }).getColumns();
                ExpressionGenerator gen = new ExpressionGenerator(rnd, dealt, null, 2);
                for (int i = 0; i < IDENTIFIER_KEY_SLOT_DRAWS_PER_TABLE; i++) {
                    ColumnKind kind = gen.pickIdentifierKind();
                    FuzzExpr key = gen.generateOfKind(kind);
                    counts[0]++;
                    if (key instanceof ColumnRefExpr) {
                        counts[1]++;
                    }
                    if (key.getKind() != kind) {
                        counts[2]++;
                    }
                }
            }
        }
        return counts;
    }

    /**
     * Runs {@link #FACTORY_SWEEP_RUNS} simulated fuzz runs through
     * {@link FuzzTableFactory} and returns, per entry of {@code types}, how
     * many of the tables they built carry two or more columns of that type.
     * <p>
     * One sweep answers for every type at once. The counts come off the same
     * corpus, so a second type costs the caller no extra runs -- asking twice
     * with the same seed would rebuild the identical corpus for nothing.
     * <p>
     * Each iteration mirrors {@code QueryFuzzTest.runFuzz}: one
     * {@link FuzzConfig} and one factory per run -- the factory holds the run's
     * type deck, so sharing it across the run's tables is what lets a later
     * table see a spent deck -- and {@code config.getNumTables()} tables dealt
     * off it. The SQL executor and the WAL drain are no-ops, so the sweep
     * builds column lists and DDL strings and touches no storage.
     */
    private static int[] countSameTypePairTables(Rnd rnd, ObjList<FuzzColumnType> types) throws SqlException {
        int[] pairs = new int[types.size()];
        for (int run = 0; run < FACTORY_SWEEP_RUNS; run++) {
            FuzzConfig config = new FuzzConfig(rnd);
            FuzzTableFactory factory = new FuzzTableFactory(config);
            for (int t = 0; t < config.getNumTables(); t++) {
                ObjList<FuzzColumn> dealt = factory.create(rnd, "fuzz_t" + t, sql -> {
                }, () -> {
                }).getColumns();
                for (int k = 0, m = types.size(); k < m; k++) {
                    FuzzColumnType type = types.getQuick(k);
                    int matches = 0;
                    for (int i = 0, n = dealt.size(); i < n; i++) {
                        if (dealt.getQuick(i).getType() == type) {
                            matches++;
                        }
                    }
                    if (matches > 1) {
                        pairs[k]++;
                    }
                }
            }
        }
        return pairs;
    }

    private static String generateCorpus() {
        ObjList<FuzzColumn> columns = columns();
        Rnd rnd = new Rnd(0x5eed, 0xf117e5);
        StringSink corpus = new StringSink();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.put(new PredicateGenerator(rnd, 2).generate(columns, null, null)).put('\n');
        }
        return corpus.toString();
    }

    private static String generateSetOperationBindCorpus() {
        ObjList<FuzzTable> tables = setOperationTables();
        Rnd rnd = new Rnd(SET_OPERATION_SEED0, SET_OPERATION_SEED1);
        StringSink corpus = new StringSink();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            BindContext ctx = new BindContext(new Rnd(i, i), 50);
            corpus.put(SetOperationClause.generate(rnd, tables, ctx, false).sql()).put(" --");
            for (int j = 0, n = ctx.getBindNames().size(); j < n; j++) {
                corpus.put(' ').put(ctx.getBindNames().getQuick(j)).put('=').put(ctx.getBindValues().getQuick(j));
            }
            corpus.put('\n');
        }
        return corpus.toString();
    }

    private static String generateSetOperationCorpus() {
        ObjList<FuzzTable> tables = setOperationTables();
        Rnd rnd = new Rnd(SET_OPERATION_SEED0, SET_OPERATION_SEED1);
        StringSink corpus = new StringSink();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            corpus.put(SetOperationClause.generate(rnd, tables, null, false).sql()).put('\n');
        }
        return corpus.toString();
    }

    /**
     * Matches an ordering comparison over {@code column} that stands as the
     * operand of an outer equality, on either side of it and with the column on
     * either side of the inner operator.
     */
    private static Pattern nestedOrderingOver(String column) {
        String inner = "\\((?![^()\\n]*(?: AND | OR ))(?:"
                + column + " (?:<=|>=|<|>) [^()\\n]+"
                + "|[^()\\n]+ (?:<=|>=|<|>) " + column
                + ")\\)(?!::)";
        return Pattern.compile(inner + " (?:=|!=) |(?:=|!=) " + inner);
    }

    private static ObjList<FuzzColumn> indexOrderColumns(boolean indexed) {
        ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE, indexed ? new FuzzIndex(FuzzIndex.Kind.BITMAP, null) : null));
        columns.add(new FuzzColumn("c_dbl", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_str", StringType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return columns;
    }

    private static FuzzSource indexOrderSource(boolean primaryIndexed, boolean shadowIndexed) {
        FuzzTable shadow = new FuzzTable("shadow", indexOrderColumns(shadowIndexed), "ts");
        return FuzzSource.direct(new FuzzTable("t", indexOrderColumns(primaryIndexed), "ts", FuzzTableFactory.ParquetMode.NONE, null, null, shadow));
    }

    /**
     * A column list carrying exactly ONE identifier type -- an IPv4 column, and
     * no UUID or LONG256 column. {@link #testIdentifierKeySlotDrawFollowsTheTable}
     * needs exactly one so that "the identifier kind this table carries" is a
     * single value and the pin can assert an equality rather than a rate.
     * <p>
     * The rest of the list only has to give the non-identifier options of the
     * two key-kind pickers something to land on; nothing about it is load
     * bearing beyond carrying no second identifier type.
     */
    private static ObjList<FuzzColumn> oneIdentifierTypeColumns() {
        ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_char", CharType.INSTANCE));
        columns.add(new FuzzColumn("c_bool", BooleanType.INSTANCE));
        columns.add(new FuzzColumn("c_ip", IPv4Type.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return columns;
    }

    /**
     * Matches an ordering comparison between {@code column} and {@code literal},
     * in either operand order. A constant operand reaches the filter compiler as
     * an immediate rather than a column load, which is the other half of the
     * serializer's ordering expansion and needs its own pin now that
     * {@link #orderingOverColumns} demands two columns.
     */
    private static Pattern orderingAgainstLiteral(String column, String literal) {
        return Pattern.compile(
                "(?:" + column + " (?:<=|>=|<|>) " + literal
                        + "|" + literal + " (?:<=|>=|<|>) " + column + "\\b)"
        );
    }

    /**
     * Matches an ordering comparison between the two DISTINCT columns named, in
     * either operand order.
     * <p>
     * Distinct operands are the whole point. The predecessor of this helper
     * matched {@code c_ip (<=|>=|<|>) } on its own, which a SELF-comparison
     * satisfies -- and a self-comparison stands for nothing here. Measured on a
     * two-row IPv4 table:
     * <ul>
     *     <li>{@code WHERE c_ip < c_ip} plans as "Empty table".
     *     {@code ScanFactoryGenerator.foldSelfComparisons} folds a STRICT
     *     self-comparison to FALSE, and no filter is compiled at all -- with or
     *     without a sibling conjunct beside it;</li>
     *     <li>{@code WHERE c_ip <= c_ip} does reach the compiled filter: the
     *     fold leaves a non-strict self-comparison in the residual. So does a self-comparison under an OR, or one nested inside
     *     another comparison.</li>
     * </ul>
     * What every surviving case has in common is that it is constant-valued for
     * every row: {@code c < c} is false and {@code c <= c} is true whatever the
     * address holds, so it separates a correct unsigned comparison from a signed
     * one exactly nowhere. And
     * {@code CompiledFilterIRSerializer.serializeIPv4Ordering} re-traverses each
     * operand up to six times, which one column on both sides cannot tell apart
     * from a left/right mix-up. Both defects this pin stands for -- issues 7546
     * and 7547 -- were reported as {@code col <op> col2}.
     * <p>
     * The trailing {@code \b} carries weight: without it {@code c_ip2 < c_ip2}
     * would pass, because "{@code < c_ip}" matches a prefix of
     * "{@code < c_ip2}".
     */
    private static Pattern orderingOverColumns(String a, String b) {
        return Pattern.compile(
                "(?:" + a + " (?:<=|>=|<|>) " + b
                        + "|" + b + " (?:<=|>=|<|>) " + a
                        + ")\\b"
        );
    }

    // One column of every type SetOperationClause draws a branch term from,
    // over the four key columns and the designated timestamp every fuzz table
    // carries.
    private static ObjList<FuzzTable> setOperationTables() {
        ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("k", IntKeyType.INSTANCE));
        columns.add(new FuzzColumn("lk", LongKeyType.INSTANCE));
        columns.add(new FuzzColumn("vk", VarcharKeyType.INSTANCE));
        columns.add(new FuzzColumn("c_char", CharType.INSTANCE));
        columns.add(new FuzzColumn("c_date", DateType.INSTANCE));
        columns.add(new FuzzColumn("c_ip", IPv4Type.INSTANCE));
        columns.add(new FuzzColumn("c_str", StringType.INSTANCE));
        columns.add(new FuzzColumn("c_uuid", UuidType.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        ObjList<FuzzTable> tables = new ObjList<>();
        tables.add(new FuzzTable("fuzz_t0", columns, "ts"));
        tables.add(new FuzzTable("fuzz_t1", columns, "ts"));
        return tables;
    }
}
