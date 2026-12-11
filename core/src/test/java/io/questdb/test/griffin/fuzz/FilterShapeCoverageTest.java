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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.clauses.GroupByClause;
import io.questdb.test.griffin.fuzz.clauses.SampleByClause;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ColumnRefExpr;
import io.questdb.test.griffin.fuzz.expr.ExpressionGenerator;
import io.questdb.test.griffin.fuzz.expr.FuzzExpr;
import io.questdb.test.griffin.fuzz.types.BooleanType;
import io.questdb.test.griffin.fuzz.types.ByteType;
import io.questdb.test.griffin.fuzz.types.CharType;
import io.questdb.test.griffin.fuzz.types.ColumnKind;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.FloatType;
import io.questdb.test.griffin.fuzz.types.FuzzColumnType;
import io.questdb.test.griffin.fuzz.types.FuzzColumnTypes;
import io.questdb.test.griffin.fuzz.types.IPv4Type;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.Long256Type;
import io.questdb.test.griffin.fuzz.types.LongType;
import io.questdb.test.griffin.fuzz.types.ShortType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.UuidType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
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
 * {@link #testAllNullCaseReachesAnOperand} pins one shape that stands for no
 * JIT defect: an all-NULL CASE as an operand, which threw from every read
 * until the compiler folded it to the NULL literal.
 * <p>
 * {@link #testSubQueryLeafShapes} pins the sub-query leaves of a WHERE clause
 * and compiles them, which takes the engine {@link AbstractCairoTest} starts.
 * They stand for the parallel filters of sub-query predicates, which ran
 * serially while the filter gates required stability within an execution.
 * {@link #testSpatialLeafShapes} does the same for the spatial leaves, whose
 * bind variant stands for the parallel filters of spatial predicates over bind
 * variables, which ran serially while the spatial functions did not combine
 * the stability of their arguments.
 * <p>
 * A SYMBOL sub-query leaf keys its scan, and the WHERE clause parser mishandles
 * a second key on a SYMBOL column of the same scan, so the generator keeps the
 * leaf the only one: {@link #testSymbolSubQueryLeafIsTheOnlySymbolKeyOfItsScan}
 * runs the WHEREs that hold one on an indexed and an unindexed table,
 * {@link #testSymbolSubQueryLeafHasNoOtherSymbolKey} and
 * {@link #testNoSymbolSubQueryLeafOverSourcesThatKeyASymbol} pin the WHEREs
 * and the sources it stays out of, and
 * {@link #testLeavesBesideSymbolSubQueryLeafKeepTheirForms} pins the leaves
 * that still stand beside it. A scalar sub-query leaf and a key with constants
 * keep no key off: {@link #testSymbolKeysStandAfterScalarSubQueryLeaf} and
 * {@link #testTwoSymbolKeysStandWithoutSymbolSubQueryLeaf} pin the SYMBOL keys
 * that still follow them, and
 * {@link #testFilteredInnerQueryMarksItsSymbolKeyAndKeepsTheBaseSchema} pins
 * the table of an inner query that keys a SYMBOL column.
 * <p>
 * The generator is random, so each assertion runs over a large corpus rather
 * than a single draw; the seed is fixed so a failure is reproducible.
 */
public class FilterShapeCoverageTest extends AbstractCairoTest {
    private static final int CORPUS_SIZE = 20_000;
    // How outcomeOf() starts the outcome of a query that fails.
    private static final String ERROR_OUTCOME = "error: ";
    // Simulated fuzz runs testFactoryDealsSameTypeColumnPairs drives through
    // FuzzTableFactory. One sweep counts every pinned type at once, so 2_000
    // runs -- about 5_000 tables -- take a single pass measured at ~50ms of the
    // class's ~0.6s, and yield roughly 100 tables of each pinned shape. That
    // yield is what buys the real lower bound below; 400 runs yielded about 20,
    // too few to bound with a margin that does not flake.
    private static final int FACTORY_SWEEP_RUNS = 2_000;
    // The inner query of FuzzSource's filtered shape over table t, which a
    // sub-query or a CTE wraps; group 1 is the column it tests for NULL.
    private static final Pattern FILTERED_INNER_QUERY = Pattern.compile("SELECT \\* FROM t WHERE (\\w+) IS (?:NOT )?NULL");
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
    // Sources testNoSymbolSubQueryLeafOverSourcesThatKeyASymbol draws of each
    // family: join sides, and inner queries of a sub-query or CTE.
    private static final int KEYED_SOURCE_DRAWS = 2_000;
    // A constant the WHERE clause parser takes for the value of a key: a quoted
    // string, cast to a STRING_LIKE type or not, a number spelled without
    // quotes, or NULL.
    private static final String KEY_CONSTANT = "(?:'(?:[^']|'')*'(?:::(?:SYMBOL|STRING|VARCHAR))?|-?\\d+|null)";
    // Floor of the WHEREs testSymbolKeysStandAfterScalarSubQueryLeaf counts with
    // a key on sym or s2 with constants after a scalar sub-query leaf: the
    // pinned seeds give 614.
    private static final int MIN_CONSTANT_SYMBOL_KEYS_AFTER_SCALAR_SUB_QUERY_LEAF = 300;
    // Floor of the leaves that key sym or s2 with constants in the WHEREs
    // testNoSymbolSubQueryLeafOverSourcesThatKeyASymbol draws over inner
    // queries that test a SYMBOL column for NULL: the pinned seed gives 240.
    private static final int MIN_CONSTANT_SYMBOL_KEYS_OVER_SYMBOL_FILTERED_INNER_QUERIES = 120;
    // Floor testIdentifierKeySlotLandsOnARealColumn holds the share of
    // identifier key-slot draws that reach a real column to. That test states
    // the seed sweep the margin comes from.
    private static final int MIN_IDENTIFIER_KEY_SLOT_FILL_PCT = 40;
    // Floor of each leaf form testLeavesBesideSymbolSubQueryLeafKeepTheirForms
    // counts: the pinned seeds give 23 to 115 leaves a form.
    private static final int MIN_LEAVES_BESIDE_SYMBOL_SUB_QUERY_LEAF = 10;
    // Floor testFactoryDealsSameTypeColumnPairs holds each same-type pair count
    // to. That test states the seed sweep the margin comes from.
    private static final int MIN_SAME_TYPE_PAIR_TABLES = 40;
    // Floor of each count testNoSymbolSubQueryLeafOverSourcesThatKeyASymbol
    // takes: the pinned seed gives 64 to 658 leaves a source.
    private static final int MIN_SUB_QUERY_LEAVES_PER_KEYED_SOURCE = 30;
    // Floor of the sub-queries and of the CTEs whose inner query tests sym, and
    // of those whose inner query tests s2, for NULL, that
    // testFilteredInnerQueryMarksItsSymbolKeyAndKeepsTheBaseSchema checks: the
    // pinned seed gives 19 to 32 sources each.
    private static final int MIN_SYMBOL_FILTERED_INNER_QUERIES = 10;
    // Floor of the queries testSymbolSubQueryLeafIsTheOnlySymbolKeyOfItsScan
    // runs over a leaf before the SYMBOL sub-query leaf, and over a STRING_LIKE
    // ordering comparison after it: the pinned seeds give 872 and 948.
    private static final int MIN_SYMBOL_SUB_QUERY_LEAF_NEIGHBOURS = 430;
    // Floor of the queries testSymbolSubQueryLeafIsTheOnlySymbolKeyOfItsScan
    // compares: the pinned seeds give 3_552.
    private static final int MIN_SYMBOL_SUB_QUERY_LEAF_QUERIES = 1_800;
    // Floor of the WHEREs with a SYMBOL sub-query leaf that
    // testSymbolSubQueryLeafHasNoOtherSymbolKey reads: the pinned seeds give
    // 7_642.
    private static final int MIN_SYMBOL_SUB_QUERY_LEAF_WHERES = 3_800;
    // Floor of the WHEREs testSymbolKeysStandAfterScalarSubQueryLeaf counts with
    // a SYMBOL sub-query leaf after a scalar sub-query leaf: the pinned seeds
    // give 141.
    private static final int MIN_SYMBOL_SUB_QUERY_LEAVES_AFTER_SCALAR_SUB_QUERY_LEAF = 70;
    // Floor of the WHEREs without a SYMBOL sub-query leaf that key sym or s2
    // with constants twice, which testTwoSymbolKeysStandWithoutSymbolSubQueryLeaf
    // counts: the pinned seeds give 1_866.
    private static final int MIN_WHERES_WITH_TWO_CONSTANT_SYMBOL_KEYS = 900;
    // Leaves testSpatialLeafShapes draws and compiles; enough for each function
    // and the sub-query argument to come up many times.
    private static final int SPATIAL_LEAF_DRAWS = 200;
    // Leaves testSubQueryLeafShapes draws and compiles per column type; enough
    // for each type to deal every shape it has.
    private static final int SUB_QUERY_LEAF_DRAWS = 20;
    // WHERE draws per form, the scan and the join, of the corpus that
    // testSymbolSubQueryLeafHasNoOtherSymbolKey and
    // testLeavesBesideSymbolSubQueryLeafKeepTheirForms read: a leaf of a given
    // form after a SYMBOL sub-query leaf is rare.
    private static final int SYMBOL_KEY_CORPUS_DRAWS = 200_000;
    // A whole leaf that keys sym or s2 of symbolKeyColumns(), see
    // symbolKeyLeaf().
    private static final Pattern SYMBOL_KEY_LEAF = symbolKeyLeaf("sym|s2");
    // WHERE draws per form of the corpus that
    // testSymbolSubQueryLeafIsTheOnlySymbolKeyOfItsScan runs, the start of the
    // one above. The join form needs them all to reorder a key after the leaf
    // into a key the parser reads first.
    private static final int SYMBOL_KEY_QUERY_DRAWS = 100_000;
    // A whole leaf that compares a STRING_LIKE operand of symbolKeyColumns() --
    // a column or a constant cast to a STRING_LIKE type -- by order.
    private static final Pattern SYMBOL_KEY_STRING_ORDERING = Pattern.compile(
            "(?:(?:\\w+\\.)?(?:sym|s2|vk)|'(?:[^']|'')*'::(?:SYMBOL|STRING|VARCHAR)) (?:<|<=|>|>=) .*"
                    + "|.* (?:<|<=|>|>=) (?:(?:\\w+\\.)?(?:sym|s2|vk)|'(?:[^']|'')*'::(?:SYMBOL|STRING|VARCHAR))"
    );
    // A whole leaf that compares a SYMBOL column of symbolKeyColumns(),
    // qualified or not, with a sub-query: appendSubQueryPredicate()'s IN and
    // NOT IN.
    private static final Pattern SYMBOL_SUB_QUERY_LEAF = Pattern.compile("(?:\\w+\\.)?(?:sym|s2) (?:NOT )?IN \\(SELECT CASE .*");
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
    // Spellings the fuzz table factory must be able to deal out. Kept in sync
    // with FuzzColumnTypes.SINGLETONS by the deck test below.
    private static final String[] SINGLETON_DDLS = {
            "BOOLEAN", "BYTE", "SHORT", "CHAR", "INT", "LONG", "FLOAT", "DOUBLE",
            "DATE", "TIMESTAMP", "STRING", "VARCHAR", "SYMBOL", "LONG256", "UUID", "IPv4"
    };
    // 8-4-4-4-12, the spelling UuidType.randomLiteral emits.
    private static final String UUID_LITERAL =
            "'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'";
    // WHEREs testNoSymbolSubQueryLeafOverSourcesThatKeyASymbol draws over each
    // source.
    private static final int WHERES_PER_KEYED_SOURCE = 20;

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

        CharSequenceHashSet dealt = new CharSequenceHashSet();
        int decimals = 0;
        int arrays = 0;
        for (int i = 0, n = deck.size(); i < n; i++) {
            String ddl = deck.getQuick(i).getDdl();
            if (ddl.startsWith("DECIMAL")) {
                decimals++;
            } else if (ddl.startsWith("DOUBLE[")) {
                arrays++;
            } else {
                Assert.assertTrue("type dealt twice: " + ddl, dealt.add(ddl));
            }
        }
        Assert.assertEquals(1, decimals);
        Assert.assertEquals(1, arrays);
        for (String ddl : SINGLETON_DDLS) {
            Assert.assertTrue("type missing from the deck: " + ddl, dealt.contains(ddl));
        }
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
        // 18-card deck per run (16 singletons plus a DECIMAL and a DOUBLE[]
        // instance), without replacement, and refills it only when it is empty,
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
    public void testFilteredInnerQueryMarksItsSymbolKeyAndKeepsTheBaseSchema() {
        // An inner query of a sub-query or a CTE that tests sym or s2 for NULL
        // keys that column, so the table the source hands the outer query marks
        // it, and no other column, as keyed by the source, and marks no column as
        // the key of a covering-index scan. Otherwise the table is t's: the same
        // column names, types and indexes in the same order, and the designated
        // timestamp, without which the outer query takes no SAMPLE BY, LATEST ON
        // or window function.
        final FuzzTable table = symbolKeyTable();
        final String[] wrappers = {"sub-queries", "CTEs"};
        final String[] keys = {"sym", "s2"};
        final int[][] checked = new int[wrappers.length][keys.length];
        final Rnd rnd = new Rnd(0x5eed, 0xf17e);
        for (int i = 0; i < KEYED_SOURCE_DRAWS; i++) {
            final int wrapper = rnd.nextInt(wrappers.length);
            final FuzzSource source = wrapper == 0
                    ? FuzzSource.subquery(rnd, FuzzSource.direct(table))
                    : FuzzSource.cte(rnd, FuzzSource.direct(table), 0);
            final String sql = source.getPrefixSql() + source.getFromSql();
            final Matcher matcher = FILTERED_INNER_QUERY.matcher(sql);
            if (!matcher.find()) {
                continue;
            }
            final int key = matcher.group(1).equals(keys[0]) ? 0 : matcher.group(1).equals(keys[1]) ? 1 : -1;
            if (key < 0) {
                continue;
            }
            final FuzzTable keyed = source.getTable();
            Assert.assertEquals(sql, wrapper == 0 ? "t" : "cte0", keyed.getName());
            Assert.assertEquals(sql, "ts", keyed.getTsColumnName());
            Assert.assertEquals(sql, table.getColumnCount(), keyed.getColumnCount());
            for (int c = 0, n = table.getColumnCount(); c < n; c++) {
                final FuzzColumn base = table.getColumn(c);
                final FuzzColumn column = keyed.getColumn(c);
                Assert.assertEquals(sql, base.getName(), column.getName());
                Assert.assertSame(sql, base.getType(), column.getType());
                Assert.assertSame(sql, base.getIndex(), column.getIndex());
                Assert.assertEquals(sql + ": " + base.getName() + " keyed by the source", base.getName().equals(keys[key]), column.isKeyedBySource());
                Assert.assertFalse(sql + ": " + base.getName() + " the key of a covering-index scan", column.isCoveringScanKey());
            }
            checked[wrapper][key]++;
        }
        for (int wrapper = 0; wrapper < wrappers.length; wrapper++) {
            for (int key = 0; key < keys.length; key++) {
                Assert.assertTrue(
                        "the generator produced " + checked[wrapper][key] + " " + wrappers[wrapper] + " whose inner query tests " + keys[key]
                                + " for NULL, want at least " + MIN_SYMBOL_FILTERED_INNER_QUERIES,
                        checked[wrapper][key] >= MIN_SYMBOL_FILTERED_INNER_QUERIES
                );
            }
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
    public void testLeavesBesideSymbolSubQueryLeafKeepTheirForms() {
        // A WHERE that holds a SYMBOL sub-query leaf turns its later STRING_LIKE
        // leaves into ordering comparisons, and no other leaf: after such a leaf
        // in the WHEREs of generateSymbolKeyCorpus(), the INT, the IPv4 and the
        // TIMESTAMP column each take IS [NOT] NULL, an IN list and an equality,
        // and the INT and the TIMESTAMP a comparison with a sub-query, which an
        // IPv4 column does not take.
        final String[] columns = {"c_int", "c_ip", "ts"};
        final String[] forms = {"IS [NOT] NULL", "an IN list", "an equality", "a comparison with a sub-query"};
        final int[][] counts = new int[columns.length][forms.length];
        final Pattern[][] patterns = new Pattern[columns.length][forms.length];
        for (int c = 0; c < columns.length; c++) {
            final String column = "(?:\\w+\\.)?" + columns[c];
            patterns[c][0] = Pattern.compile(column + " IS (?:NOT )?NULL");
            patterns[c][1] = Pattern.compile(column + " (?:NOT )?IN \\((?!SELECT ).*\\)");
            patterns[c][2] = Pattern.compile(column + " (?:=|!=) (?!\\(SELECT ).*");
            patterns[c][3] = Pattern.compile(column + " (?:(?:=|<|>) \\(SELECT |BETWEEN \\(SELECT ).*");
        }
        final ObjList<String> leaves = new ObjList<>();
        for (int form = 0; form < 2; form++) {
            final ObjList<String> corpus = generateSymbolKeyCorpus(form == 1, SYMBOL_KEY_CORPUS_DRAWS);
            for (int i = 0, n = corpus.size(); i < n; i++) {
                leaves.clear();
                appendLeaves(corpus.getQuick(i), leaves);
                final int subQueryLeaf = indexOfSymbolSubQueryLeaf(leaves);
                if (subQueryLeaf < 0) {
                    continue;
                }
                for (int j = subQueryLeaf + 1, m = leaves.size(); j < m; j++) {
                    for (int c = 0; c < columns.length; c++) {
                        for (int f = 0; f < forms.length; f++) {
                            if (patterns[c][f].matcher(leaves.getQuick(j)).matches()) {
                                counts[c][f]++;
                            }
                        }
                    }
                }
            }
        }
        for (int c = 0; c < columns.length; c++) {
            for (int f = 0; f < forms.length; f++) {
                if (columns[c].equals("c_ip") && f == 3) {
                    Assert.assertEquals("an IPv4 column takes no sub-query leaf", 0, counts[c][f]);
                    continue;
                }
                Assert.assertTrue(
                        "the generator produced " + counts[c][f] + " leaves over " + columns[c] + " of the form " + forms[f]
                                + " after a SYMBOL sub-query leaf, want at least " + MIN_LEAVES_BESIDE_SYMBOL_SUB_QUERY_LEAF,
                        counts[c][f] >= MIN_LEAVES_BESIDE_SYMBOL_SUB_QUERY_LEAF
                );
            }
        }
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
    public void testNoSymbolSubQueryLeafOverSourcesThatKeyASymbol() {
        // A source whose own WHERE keys a SYMBOL column hands that key to the
        // scan that an outer WHERE over the source reads: the covering-index side
        // of SPLICE and HORIZON JOIN keys sym to one value, and an inner query
        // that tests a SYMBOL column for NULL keys that column. A SYMBOL sub-query
        // leaf in the outer WHERE would be a second key of that scan, so
        // appendWhere() draws none over such a source. It still draws them over
        // the table itself, over a WINDOW JOIN side and over an inner query that
        // tests another column, and the INT column still takes its scalar
        // sub-query leaf over the sources that key a SYMBOL. Over an inner query
        // that tests a SYMBOL column for NULL, the outer WHERE still keys sym and
        // s2 with constants, as it did before the sub-query leaf: of these
        // sources, only a covering-index side turns such leaves into ordering
        // comparisons.
        final FuzzTable table = symbolKeyTable();
        final String[] sources = {
                "covering-index sides",
                "inner queries that test a SYMBOL column for NULL",
                "WINDOW JOIN sides",
                "tables",
                "inner queries that test another column for NULL"
        };
        final int[] symbolSubQueryLeaves = new int[sources.length];
        final int[] scalarSubQueryLeaves = new int[sources.length];
        int constantSymbolKeysOverSymbolFilteredInnerQueries = 0;
        final Pattern symbolSubQueryLeaf = Pattern.compile("(?:sym|s2) (?:NOT )?IN \\(SELECT CASE ");
        final Pattern scalarSubQueryLeaf = Pattern.compile("c_int (?:=|<|>) \\(SELECT ");
        final ObjList<String> leaves = new ObjList<>();
        final Rnd rnd = new Rnd(0x5eed, 0xc0de);
        final StringSink where = new StringSink();
        for (int i = 0; i < 2 * KEYED_SOURCE_DRAWS; i++) {
            final FuzzSource source;
            final int kind;
            if (i < KEYED_SOURCE_DRAWS) {
                source = FuzzSource.rowIdJoinSide(rnd, table, table, false);
                kind = source.getFromSql().contains(" FROM t WHERE sym = '") ? 0
                        : source.getFromSql().contains(" WINDOW JOIN ") ? 2
                          : 3;
            } else {
                source = rnd.nextBoolean() ? FuzzSource.subquery(rnd, FuzzSource.direct(table)) : FuzzSource.cte(rnd, FuzzSource.direct(table), 0);
                final Matcher matcher = FILTERED_INNER_QUERY.matcher(source.getPrefixSql() + source.getFromSql());
                if (!matcher.find()) {
                    continue;
                }
                kind = matcher.group(1).equals("sym") || matcher.group(1).equals("s2") ? 1 : 4;
            }
            for (int j = 0; j < WHERES_PER_KEYED_SOURCE; j++) {
                where.clear();
                PredicateGenerator.appendWhere(where, rnd, source.getTable().getColumns(), null, 2, null, false);
                for (Matcher matcher = symbolSubQueryLeaf.matcher(where); matcher.find(); ) {
                    symbolSubQueryLeaves[kind]++;
                }
                for (Matcher matcher = scalarSubQueryLeaf.matcher(where); matcher.find(); ) {
                    scalarSubQueryLeaves[kind]++;
                }
                if (kind == 1 && where.length() > 0) {
                    leaves.clear();
                    appendLeaves(where.toString().substring(" WHERE ".length()), leaves);
                    for (int k = 0, m = leaves.size(); k < m; k++) {
                        if (isConstantSymbolKey(leaves.getQuick(k))) {
                            constantSymbolKeysOverSymbolFilteredInnerQueries++;
                        }
                    }
                }
            }
        }
        for (int kind = 0; kind < sources.length; kind++) {
            if (kind < 2) {
                Assert.assertEquals("SYMBOL sub-query leaves over " + sources[kind], 0, symbolSubQueryLeaves[kind]);
                Assert.assertTrue(
                        "the generator produced " + scalarSubQueryLeaves[kind] + " INT sub-query leaves over " + sources[kind]
                                + ", want at least " + MIN_SUB_QUERY_LEAVES_PER_KEYED_SOURCE,
                        scalarSubQueryLeaves[kind] >= MIN_SUB_QUERY_LEAVES_PER_KEYED_SOURCE
                );
            } else {
                Assert.assertTrue(
                        "the generator produced " + symbolSubQueryLeaves[kind] + " SYMBOL sub-query leaves over " + sources[kind]
                                + ", want at least " + MIN_SUB_QUERY_LEAVES_PER_KEYED_SOURCE,
                        symbolSubQueryLeaves[kind] >= MIN_SUB_QUERY_LEAVES_PER_KEYED_SOURCE
                );
            }
        }
        Assert.assertTrue(
                "the generator produced " + constantSymbolKeysOverSymbolFilteredInnerQueries + " leaves that key sym or s2 with constants over "
                        + sources[1] + ", want at least " + MIN_CONSTANT_SYMBOL_KEYS_OVER_SYMBOL_FILTERED_INNER_QUERIES,
                constantSymbolKeysOverSymbolFilteredInnerQueries >= MIN_CONSTANT_SYMBOL_KEYS_OVER_SYMBOL_FILTERED_INNER_QUERIES
        );
    }

    @Test
    public void testNotInPredicate() {
        assertCorpusMatches("NOT IN predicate", Pattern.compile("NOT IN \\("));
    }

    @Test
    public void testSpatialLeafShapes() throws Exception {
        // A WHERE clause from appendWhere() can test numeric columns with
        // within_box(), within_radius() and geo_within_radius_latlon(), the
        // first point of which may stand under a CASE over a sub-query.
        // generate(), which the ON clauses of HashJoinGroupByClause use, emits
        // none of them.
        final String whereCorpus = generateWhereCorpus();
        assertMatches(whereCorpus, "within_box()", Pattern.compile("within_box\\(c_int, c_int, "));
        assertMatches(whereCorpus, "within_radius()", Pattern.compile("within_radius\\(c_int, c_int, "));
        assertMatches(
                whereCorpus,
                "geo_within_radius_latlon() over remainders in range",
                Pattern.compile("geo_within_radius_latlon\\(\\(c_int % 90\\), \\(c_int % 180\\), ")
        );
        assertMatches(
                whereCorpus,
                "a spatial point under a CASE over a sub-query",
                Pattern.compile("(within_box|within_radius|geo_within_radius_latlon)\\(CASE WHEN c_int (=|<|>) \\(SELECT .* THEN ")
        );
        Assert.assertFalse("generate() emits no spatial predicate", generateCorpus().contains("within_"));

        // Each leaf over the numeric types compiles, as literals and with the
        // bounds bound to variables. The bind variables, the columns and the
        // sub-queries leave the filter of the bind variant stable within a
        // cursor, so it runs parallel; a list without a numeric column takes
        // no leaf. The bind context binds every bindable constant, so most
        // bind leaves of each function pass a bound, the centre or the radius
        // as a bind variable and keep a filter over it. A leaf of literals
        // passes the stability check too, so only the counts of those leaves
        // notice a generator that stopped binding the bounds and left the
        // fuzzer no spatial filter over bind variables.
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("c_byte", ByteType.INSTANCE));
        columns.add(new FuzzColumn("c_short", ShortType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_long", LongType.INSTANCE));
        columns.add(new FuzzColumn("c_float", FloatType.INSTANCE));
        columns.add(new FuzzColumn("c_double", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        final ObjList<FuzzColumn> noNumeric = new ObjList<>();
        noNumeric.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        noNumeric.add(new FuzzColumn("c_ts", TimestampType.INSTANCE));
        Assert.assertFalse(new PredicateGenerator(new Rnd(), 2).appendSpatialPredicate(new StringSink(), noNumeric, null, null));
        // the same seed draws the same leaf, as the bind draws come from the bind context
        final PredicateGenerator literalGenerator = new PredicateGenerator(new Rnd(0x5eed, 0x5ba7), 2);
        final PredicateGenerator bindGenerator = new PredicateGenerator(new Rnd(0x5eed, 0x5ba7), 2);
        final Rnd bindRnd = new Rnd(0x5eed, 0xb1d);
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE t (c_byte BYTE, c_short SHORT, c_int INT, c_long LONG, c_float FLOAT, c_double DOUBLE, sym SYMBOL, ts TIMESTAMP) "
                            + "TIMESTAMP(ts) PARTITION BY DAY"
            );
            final StringSink literalLeaf = new StringSink();
            final StringSink bindLeaf = new StringSink();
            final int[] functionCounts = new int[3];
            final int[] boundBindCounts = new int[3];
            int subQueryCount = 0;
            int bindFilterCount = 0;
            for (int i = 0; i < SPATIAL_LEAF_DRAWS; i++) {
                literalLeaf.clear();
                bindLeaf.clear();
                final BindContext bindContext = new BindContext(bindRnd, 100);
                Assert.assertTrue(literalGenerator.appendSpatialPredicate(literalLeaf, columns, null, null));
                Assert.assertTrue(bindGenerator.appendSpatialPredicate(bindLeaf, columns, null, bindContext));
                // a garbled column name fails to compile by design
                if (literalLeaf.toString().contains("bork_col")) {
                    continue;
                }
                final int function = literalLeaf.toString().startsWith("within_box(") ? 0 : literalLeaf.toString().startsWith("within_radius(") ? 1 : 2;
                functionCounts[function]++;
                if (literalLeaf.toString().contains("(SELECT ")) {
                    subQueryCount++;
                }
                try (RecordCursorFactory factory = select("SELECT * FROM t WHERE " + literalLeaf)) {
                    Assert.assertNotNull(literalLeaf.toString(), factory);
                }
                bindVariableService.clear();
                final ObjList<String> bindNames = bindContext.getBindNames();
                // a point is a column, its remainder or a CASE, so a bind
                // variable after a comma stands for a bound, the centre or the
                // radius
                boolean hasBoundBind = false;
                for (int j = 0, n = bindNames.size(); j < n; j++) {
                    bindVariableService.setStr(bindNames.getQuick(j), bindContext.getBindValues().getQuick(j));
                    hasBoundBind |= bindLeaf.toString().contains(", :" + bindNames.getQuick(j) + "::DOUBLE");
                }
                try (RecordCursorFactory factory = select("SELECT * FROM t WHERE " + bindLeaf)) {
                    // a call whose bounds are all NULL literals folds into false and leaves no filter
                    final Function filter = findFilter(factory);
                    if (filter != null) {
                        Assert.assertTrue("stable within a cursor: " + bindLeaf, filter.isStableWithinCursor());
                        bindFilterCount++;
                    }
                    if (hasBoundBind) {
                        Assert.assertNotNull("filter over a bind variable: " + bindLeaf, filter);
                        boundBindCounts[function]++;
                    }
                }
            }
            bindVariableService.clear();
            for (int count : functionCounts) {
                Assert.assertTrue(count > SPATIAL_LEAF_DRAWS / 6);
            }
            // a floor per function, so that none loses its bind variables
            // unnoticed; together they exceed SPATIAL_LEAF_DRAWS / 2
            for (int count : boundBindCounts) {
                Assert.assertTrue("leaves with a bound, centre or radius bind variable: " + count, count > SPATIAL_LEAF_DRAWS / 6);
            }
            Assert.assertTrue(subQueryCount > 0);
            Assert.assertTrue(bindFilterCount > SPATIAL_LEAF_DRAWS / 2);
        });
    }

    @Test
    public void testSubQueryLeafShapes() throws Exception {
        // A WHERE clause from appendWhere() can compare a column with an
        // uncorrelated sub-query: IN and NOT IN over an ORDER BY ... LIMIT for a
        // SYMBOL, a comparison with the top row of an ORDER BY ... LIMIT 1 for a
        // number or a TIMESTAMP, and BETWEEN two of them for a TIMESTAMP. generate(), which
        // the ON clauses of HashJoinGroupByClause use, emits none of them, as an
        // ON clause takes no sub-query.
        final String whereCorpus = generateWhereCorpus();
        assertMatches(whereCorpus, "IN over an ORDER BY ... LIMIT", Pattern.compile("sym IN \\(SELECT CASE .* ORDER BY 1 LIMIT 2\\)"));
        assertMatches(whereCorpus, "NOT IN over an ORDER BY ... LIMIT", Pattern.compile("sym NOT IN \\(SELECT CASE .* ORDER BY 1 LIMIT 2\\)"));
        assertMatches(whereCorpus, "a comparison with ORDER BY ... LIMIT 1", Pattern.compile("c_int (=|<|>) \\(SELECT .* ORDER BY 1 DESC LIMIT 1\\)"));
        assertMatches(whereCorpus, "BETWEEN two sub-queries", Pattern.compile("ts BETWEEN \\(SELECT .* ORDER BY 1 LIMIT 1\\) AND \\(SELECT"));
        // The SYMBOL leaf keeps every other key off the SYMBOL columns of its
        // WHERE (see testSymbolSubQueryLeafHasNoOtherSymbolKey), but it still
        // stands after another leaf, under OR and under NOT, NOT IN included,
        // which NOT normalization turns into the IN of a key, and a STRING_LIKE
        // leaf after it compares sym by order. No WHERE holds two of them.
        final String symbolLeaf = "sym (?:NOT )?IN \\(SELECT CASE WHEN x % 2 = 0 THEN '[^']*' ELSE '[^']*' END FROM long_sequence\\(2\\) ORDER BY 1 LIMIT 2\\)";
        assertMatches(whereCorpus, "NOT IN under NOT", Pattern.compile("NOT \\(sym NOT IN \\(SELECT CASE "));
        assertMatches(whereCorpus, "the SYMBOL leaf after another leaf", Pattern.compile(" (?:AND|OR) " + symbolLeaf));
        assertMatches(whereCorpus, "the SYMBOL leaf under OR", Pattern.compile(symbolLeaf + " OR | OR " + symbolLeaf + "\\)"));
        assertMatches(
                whereCorpus,
                "an ordering comparison on sym after the SYMBOL leaf",
                Pattern.compile(symbolLeaf + "[^\\n]* (?:AND|OR) [^\\n]*(?:\\bsym (?:<|<=|>|>=) | (?:<|<=|>|>=) sym\\b)")
        );
        Assert.assertFalse("two SYMBOL leaves in a WHERE", Pattern.compile("IN \\(SELECT CASE [^\\n]* IN \\(SELECT CASE ").matcher(whereCorpus).find());
        Assert.assertFalse("generate() emits no sub-query", generateCorpus().contains("(SELECT"));

        // Every leaf of every type that takes one is stable within a cursor and
        // not within an execution, which takes it to the parallel filter through
        // the sub-query functions alone; the other types take no leaf.
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_long", LongType.INSTANCE));
        columns.add(new FuzzColumn("c_float", FloatType.INSTANCE));
        columns.add(new FuzzColumn("c_double", DoubleType.INSTANCE));
        columns.add(new FuzzColumn("c_ts", TimestampType.INSTANCE));
        final PredicateGenerator generator = new PredicateGenerator(new Rnd(0x5eed, 0x5ab0), 2);
        Assert.assertFalse(generator.appendSubQueryPredicate(new StringSink(), new FuzzColumn("c_char", CharType.INSTANCE), null, null));
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, c_int INT, c_long LONG, c_float FLOAT, c_double DOUBLE, c_ts TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final StringSink leaf = new StringSink();
            int compiled = 0;
            for (int i = 0; i < SUB_QUERY_LEAF_DRAWS; i++) {
                for (int j = 0, n = columns.size(); j < n; j++) {
                    leaf.clear();
                    Assert.assertTrue(generator.appendSubQueryPredicate(leaf, columns.getQuick(j), null, null));
                    // a garbled column name fails to compile by design
                    if (leaf.toString().contains("bork_col")) {
                        continue;
                    }
                    try (RecordCursorFactory factory = select("SELECT * FROM t WHERE " + leaf)) {
                        RecordCursorFactory filtered = factory;
                        while (filtered.getFilter() == null) {
                            filtered = filtered.getBaseFactory();
                        }
                        final Function filter = filtered.getFilter();
                        Assert.assertTrue("stable within a cursor: " + leaf, filter.isStableWithinCursor());
                        Assert.assertFalse("stable within an execution: " + leaf, filter.isStableWithinExecution());
                    }
                    compiled++;
                }
            }
            Assert.assertTrue(compiled > SUB_QUERY_LEAF_DRAWS * columns.size() / 2);
        });
    }

    @Test
    public void testSymbolComparesAgainstNegativeUnquotedNumber() {
        assertCorpusMatches(
                "SYMBOL against a negative unquoted number",
                Pattern.compile("sym (=|!=) -\\d|-\\d+ (=|!=) sym")
        );
    }

    @Test
    public void testSymbolKeysStandAfterScalarSubQueryLeaf() {
        // Only a SYMBOL sub-query leaf keeps the other keys off the SYMBOL
        // columns of its WHERE. A comparison of the INT or the TIMESTAMP column
        // with a sub-query keys no SYMBOL column, so in the WHEREs of
        // generateSymbolKeyCorpus() a later leaf still keys sym or s2 with
        // constants, and a SYMBOL sub-query leaf still follows one.
        final Pattern scalarSubQueryLeaf = Pattern.compile("(?:\\w+\\.)?(?:c_int|ts) (?:(?:=|<|>) \\(SELECT |BETWEEN \\(SELECT ).*");
        final ObjList<String> leaves = new ObjList<>();
        int withConstantKeyAfter = 0;
        int withSymbolSubQueryLeafAfter = 0;
        for (int form = 0; form < 2; form++) {
            final ObjList<String> corpus = generateSymbolKeyCorpus(form == 1, SYMBOL_KEY_CORPUS_DRAWS);
            for (int i = 0, n = corpus.size(); i < n; i++) {
                leaves.clear();
                appendLeaves(corpus.getQuick(i), leaves);
                int scalarLeaf = 0;
                while (scalarLeaf < leaves.size() && !scalarSubQueryLeaf.matcher(leaves.getQuick(scalarLeaf)).matches()) {
                    scalarLeaf++;
                }
                boolean hasConstantKeyAfter = false;
                boolean hasSymbolSubQueryLeafAfter = false;
                for (int j = scalarLeaf + 1, m = leaves.size(); j < m; j++) {
                    hasConstantKeyAfter |= isConstantSymbolKey(leaves.getQuick(j));
                    hasSymbolSubQueryLeafAfter |= SYMBOL_SUB_QUERY_LEAF.matcher(leaves.getQuick(j)).matches();
                }
                if (hasConstantKeyAfter) {
                    withConstantKeyAfter++;
                }
                if (hasSymbolSubQueryLeafAfter) {
                    withSymbolSubQueryLeafAfter++;
                }
            }
        }
        Assert.assertTrue(
                "the generator produced " + withConstantKeyAfter + " WHEREs that key sym or s2 with constants after a scalar sub-query leaf, "
                        + "want at least " + MIN_CONSTANT_SYMBOL_KEYS_AFTER_SCALAR_SUB_QUERY_LEAF,
                withConstantKeyAfter >= MIN_CONSTANT_SYMBOL_KEYS_AFTER_SCALAR_SUB_QUERY_LEAF
        );
        Assert.assertTrue(
                "the generator produced " + withSymbolSubQueryLeafAfter + " WHEREs with a SYMBOL sub-query leaf after a scalar sub-query leaf, "
                        + "want at least " + MIN_SYMBOL_SUB_QUERY_LEAVES_AFTER_SCALAR_SUB_QUERY_LEAF,
                withSymbolSubQueryLeafAfter >= MIN_SYMBOL_SUB_QUERY_LEAVES_AFTER_SCALAR_SUB_QUERY_LEAF
        );
    }

    @Test
    public void testSymbolSubQueryLeafHasNoOtherSymbolKey() {
        // In a WHERE that holds a SYMBOL sub-query leaf, no other leaf is a key
        // on a SYMBOL column, the leaf's or another: an equality or inequality
        // with a constant, IS [NOT] NULL, an IN or NOT IN list of constants, or a
        // second sub-query. The leaves are the operands of NOT, AND and OR, so a
        // key under NOT counts, which NOT normalization can turn into a key
        // whatever its operator, and so does a NOT IN leaf, which turns into the
        // IN of a key under NOT.
        final Pattern symbolKey = symbolKeyLeaf("sym|s2");
        final ObjList<String> leaves = new ObjList<>();
        int withSubQueryLeaf = 0;
        int withOtherKey = 0;
        int withTwoSubQueryLeaves = 0;
        String example = null;
        for (int form = 0; form < 2; form++) {
            final ObjList<String> corpus = generateSymbolKeyCorpus(form == 1, SYMBOL_KEY_CORPUS_DRAWS);
            for (int i = 0, n = corpus.size(); i < n; i++) {
                leaves.clear();
                appendLeaves(corpus.getQuick(i), leaves);
                final int subQueryLeaf = indexOfSymbolSubQueryLeaf(leaves);
                if (subQueryLeaf < 0) {
                    continue;
                }
                withSubQueryLeaf++;
                int keys = 0;
                int subQueryLeaves = 0;
                for (int j = 0, m = leaves.size(); j < m; j++) {
                    if (j != subQueryLeaf && symbolKey.matcher(leaves.getQuick(j)).matches()) {
                        keys++;
                    }
                    if (SYMBOL_SUB_QUERY_LEAF.matcher(leaves.getQuick(j)).matches()) {
                        subQueryLeaves++;
                    }
                }
                if (keys > 0) {
                    withOtherKey++;
                    example = example == null ? corpus.getQuick(i) : example;
                }
                if (subQueryLeaves > 1) {
                    withTwoSubQueryLeaves++;
                }
            }
        }
        Assert.assertTrue(
                "the generator produced " + withSubQueryLeaf + " WHEREs with a SYMBOL sub-query leaf, want at least " + MIN_SYMBOL_SUB_QUERY_LEAF_WHERES,
                withSubQueryLeaf >= MIN_SYMBOL_SUB_QUERY_LEAF_WHERES
        );
        Assert.assertEquals("WHEREs with two SYMBOL sub-query leaves", 0, withTwoSubQueryLeaves);
        Assert.assertEquals("WHEREs with a SYMBOL sub-query leaf and another SYMBOL key, such as " + example, 0, withOtherKey);
    }

    @Test
    public void testSymbolSubQueryLeafIsTheOnlySymbolKeyOfItsScan() throws Exception {
        // A SYMBOL sub-query leaf is the key of the scan of an indexed column,
        // and the WHERE clause parser mishandles a second key on a SYMBOL column
        // of that scan, in whichever order it reads the conjuncts (bugs): an
        // equality on the column drops out of the filter, a second sub-query on
        // it fails with "Multiple lambda expressions not supported", and a key
        // on a more selective indexed column makes the sub-query look its values
        // up in that column. A table without an index keys no column, so each
        // WHERE of generateSymbolKeyCorpus() that holds the leaf returns the same
        // rows on a table that indexes both SYMBOL columns as on one that indexes
        // neither, or fails on both: read by a scan, and as the master of an
        // ASOF JOIN, whose join model reorders the conjuncts. sym is the more
        // selective column. The leaf stands after other leaves and before
        // STRING_LIKE leaves that compare by order, and the counts pin both.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_plain (sym SYMBOL, s2 SYMBOL, vk VARCHAR, c_int INT, c_ip IPv4, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY MONTH");
            execute(
                    "CREATE TABLE t_indexed (sym SYMBOL INDEX, s2 SYMBOL INDEX TYPE POSTING, vk VARCHAR, c_int INT, c_ip IPv4, ts TIMESTAMP) "
                            + "TIMESTAMP(ts) PARTITION BY MONTH"
            );
            execute("""
                    INSERT INTO t_plain SELECT
                        CASE x % 9 WHEN 0 THEN 's0' WHEN 1 THEN 's1' WHEN 2 THEN 's2' WHEN 3 THEN 's3'
                            WHEN 4 THEN 's4' WHEN 5 THEN 's5' WHEN 6 THEN '5' WHEN 7 THEN '-5' END,
                        CASE x % 4 WHEN 0 THEN 's1' WHEN 1 THEN 's2' WHEN 2 THEN 's3' END,
                        CASE x % 5 WHEN 0 THEN 's1' WHEN 1 THEN 'abc' WHEN 2 THEN 'zz' WHEN 3 THEN 'v' || x END,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE ((x * 37_813) % 400_000)::INT END,
                        (CASE x % 4 WHEN 0 THEN '10.0.0.1' WHEN 1 THEN '192.168.1.7' WHEN 2 THEN '255.255.0.1' END)::IPv4,
                        dateadd('d', x::INT, '2024-01-01'::TIMESTAMP)
                    FROM long_sequence(48)"""
            );
            execute("INSERT INTO t_indexed SELECT * FROM t_plain");
            execute("CREATE TABLE slave (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY MONTH");
            execute("INSERT INTO slave SELECT x::INT, dateadd('d', (x * 3)::INT, '2024-01-01'::TIMESTAMP) FROM long_sequence(20)");
            final ObjList<String> leaves = new ObjList<>();
            int compared = 0;
            int withEarlierLeaf = 0;
            int withLaterStringOrdering = 0;
            for (int form = 0; form < 2; form++) {
                final boolean isJoin = form == 1;
                final String select = isJoin ? "SELECT a.*, b.k FROM " : "SELECT * FROM ";
                final String where = isJoin ? " a ASOF JOIN slave b WHERE " : " WHERE ";
                final ObjList<String> corpus = generateSymbolKeyCorpus(isJoin, SYMBOL_KEY_QUERY_DRAWS);
                for (int i = 0, n = corpus.size(); i < n; i++) {
                    final String predicate = corpus.getQuick(i);
                    leaves.clear();
                    appendLeaves(predicate, leaves);
                    final int subQueryLeaf = indexOfSymbolSubQueryLeaf(leaves);
                    if (subQueryLeaf < 0) {
                        continue;
                    }
                    final String plain = outcomeOf(select + "t_plain" + where + predicate);
                    final String indexed = outcomeOf(select + "t_indexed" + where + predicate);
                    // as QueryFuzzTest skips a query that both storages reject, whatever the messages
                    if (plain.startsWith(ERROR_OUTCOME) && indexed.startsWith(ERROR_OUTCOME)) {
                        continue;
                    }
                    Assert.assertEquals(select + "t_indexed" + where + predicate, plain, indexed);
                    compared++;
                    if (subQueryLeaf > 0) {
                        withEarlierLeaf++;
                    }
                    for (int j = subQueryLeaf + 1, m = leaves.size(); j < m; j++) {
                        if (SYMBOL_KEY_STRING_ORDERING.matcher(leaves.getQuick(j)).matches()) {
                            withLaterStringOrdering++;
                            break;
                        }
                    }
                }
            }
            Assert.assertTrue(
                    "only " + compared + " WHEREs with a SYMBOL sub-query leaf compiled, want at least " + MIN_SYMBOL_SUB_QUERY_LEAF_QUERIES,
                    compared >= MIN_SYMBOL_SUB_QUERY_LEAF_QUERIES
            );
            Assert.assertTrue(
                    "only " + withEarlierLeaf + " of them had a leaf before it, want at least " + MIN_SYMBOL_SUB_QUERY_LEAF_NEIGHBOURS,
                    withEarlierLeaf >= MIN_SYMBOL_SUB_QUERY_LEAF_NEIGHBOURS
            );
            Assert.assertTrue(
                    "only " + withLaterStringOrdering + " of them compared a STRING_LIKE operand by order after it, want at least "
                            + MIN_SYMBOL_SUB_QUERY_LEAF_NEIGHBOURS,
                    withLaterStringOrdering >= MIN_SYMBOL_SUB_QUERY_LEAF_NEIGHBOURS
            );
        });
    }

    @Test
    public void testTwoSymbolKeysStandWithoutSymbolSubQueryLeaf() {
        // A key with constants keeps no other key off the SYMBOL columns of its
        // WHERE: without a SYMBOL sub-query leaf, two leaves of a WHERE of
        // generateSymbolKeyCorpus() still key sym or s2 with constants, a pair the
        // generator drew before the sub-query leaf.
        final ObjList<String> leaves = new ObjList<>();
        int withTwoKeys = 0;
        for (int form = 0; form < 2; form++) {
            final ObjList<String> corpus = generateSymbolKeyCorpus(form == 1, SYMBOL_KEY_CORPUS_DRAWS);
            for (int i = 0, n = corpus.size(); i < n; i++) {
                leaves.clear();
                appendLeaves(corpus.getQuick(i), leaves);
                if (indexOfSymbolSubQueryLeaf(leaves) >= 0) {
                    continue;
                }
                int keys = 0;
                for (int j = 0, m = leaves.size(); j < m; j++) {
                    if (isConstantSymbolKey(leaves.getQuick(j))) {
                        keys++;
                    }
                }
                if (keys > 1) {
                    withTwoKeys++;
                }
            }
        }
        Assert.assertTrue(
                "the generator produced " + withTwoKeys + " WHEREs that key sym or s2 with constants twice, want at least "
                        + MIN_WHERES_WITH_TWO_CONSTANT_SYMBOL_KEYS,
                withTwoKeys >= MIN_WHERES_WITH_TWO_CONSTANT_SYMBOL_KEYS
        );
    }

    @Test
    public void testUuidComparesWithOrderingOperator() {
        // uuidCol > uuidCol2 is the shape issue 7546 crashed the JVM on.
        assertCorpusMatches("UUID ordering over two columns", orderingOverColumns("c_uuid", "c_uuid2"));
        assertCorpusMatches("UUID ordering against a literal", orderingAgainstLiteral("c_uuid", UUID_LITERAL));
    }

    /**
     * Appends the leaves of a predicate that {@link PredicateGenerator} builds
     * to {@code leaves}: the operands of its NOT, AND and OR, which it puts in
     * parentheses, so a comparison inside a function call, a CASE, a sub-query
     * or a nested comparison stays inside its leaf. The AND of a BETWEEN two
     * sub-queries reads as a conjunction, which splits that leaf in two halves
     * that compare no SYMBOL column.
     */
    static void appendLeaves(String predicate, ObjList<String> leaves) {
        if (predicate.startsWith("NOT (") && closingParenthesis(predicate, 4) == predicate.length() - 1) {
            appendLeaves(predicate.substring(5, predicate.length() - 1), leaves);
            return;
        }
        if (predicate.startsWith("(") && closingParenthesis(predicate, 0) == predicate.length() - 1) {
            final String group = predicate.substring(1, predicate.length() - 1);
            int depth = 0;
            boolean isQuoted = false;
            int operand = 0;
            for (int i = 0, n = group.length(); i < n; i++) {
                final char c = group.charAt(i);
                if (c == '\'') {
                    isQuoted = !isQuoted;
                } else if (!isQuoted && c == '(') {
                    depth++;
                } else if (!isQuoted && c == ')') {
                    depth--;
                } else if (!isQuoted && depth == 0 && (group.startsWith(" AND ", i) || group.startsWith(" OR ", i))) {
                    appendLeaves(group.substring(operand, i), leaves);
                    operand = i + (group.startsWith(" AND ", i) ? " AND ".length() : " OR ".length());
                    i = operand - 1;
                }
            }
            if (operand > 0) {
                appendLeaves(group.substring(operand), leaves);
                return;
            }
        }
        leaves.add(predicate);
    }

    /**
     * Matches a whole leaf that the WHERE clause parser can take for a key on
     * one of the columns that the regex {@code columns} names, qualified or
     * not: an equality or inequality with a constant on either side, IS [NOT]
     * NULL, an IN or NOT IN list of constants, or an IN or NOT IN sub-query.
     */
    static Pattern symbolKeyLeaf(String columns) {
        final String column = "(?:\\w+\\.)?(?:" + columns + ")";
        return Pattern.compile(column + " (?:=|!=) " + KEY_CONSTANT
                + "|" + KEY_CONSTANT + " (?:=|!=) " + column
                + "|" + column + " IS (?:NOT )?NULL"
                + "|" + column + " (?:NOT )?IN \\(" + KEY_CONSTANT + "(?:, " + KEY_CONSTANT + ")*\\)"
                + "|" + column + " (?:NOT )?IN \\(SELECT .*");
    }

    private static void assertCorpusMatches(String what, Pattern pattern) {
        assertMatches(generateCorpus(), what, pattern);
    }

    private static void assertMatches(String corpus, String what, Pattern pattern) {
        Assert.assertTrue(
                "the generator produced no " + what + " in " + CORPUS_SIZE + " predicates",
                pattern.matcher(corpus).find()
        );
    }

    // The index of the parenthesis that closes the one at index open of text,
    // past quoted strings, or -1 when none does.
    private static int closingParenthesis(String text, int open) {
        int depth = 0;
        boolean isQuoted = false;
        for (int i = open, n = text.length(); i < n; i++) {
            final char c = text.charAt(i);
            if (c == '\'') {
                isQuoted = !isQuoted;
            } else if (!isQuoted && c == '(') {
                depth++;
            } else if (!isQuoted && c == ')' && --depth == 0) {
                return i;
            }
        }
        return -1;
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

    // Returns the filter of the first factory down the tree that has one, or
    // null when none has.
    private static Function findFilter(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f.getFilter() != null) {
                return f.getFilter();
            }
        }
        return null;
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

    // The predicates of the WHERE clauses appendWhere() emits over
    // symbolKeyColumns() in the given number of draws: those of a scan, at
    // depth 2 without a qualifier, or those of a join, at depth 1 qualified
    // with a.
    private static ObjList<String> generateSymbolKeyCorpus(boolean isJoin, int draws) {
        final ObjList<FuzzColumn> columns = symbolKeyColumns();
        final Rnd rnd = isJoin ? new Rnd(0x5eed, 0x5b1d) : new Rnd(0x5eed, 0x5ca1);
        final ObjList<String> corpus = new ObjList<>();
        final StringSink where = new StringSink();
        for (int i = 0; i < draws; i++) {
            where.clear();
            PredicateGenerator.appendWhere(where, rnd, columns, isJoin ? "a" : null, isJoin ? 1 : 2, null, false);
            if (where.length() > 0) {
                corpus.add(where.toString().substring(" WHERE ".length()));
            }
        }
        return corpus;
    }

    // The WHERE clauses appendWhere() emits over columns(), one per line.
    private static String generateWhereCorpus() {
        ObjList<FuzzColumn> columns = columns();
        Rnd rnd = new Rnd(0x5eed, 0xf117e5);
        StringSink corpus = new StringSink();
        for (int i = 0; i < CORPUS_SIZE; i++) {
            PredicateGenerator.appendWhere(corpus, rnd, columns, null, 2, null, false);
            corpus.put('\n');
        }
        return corpus.toString();
    }

    // The index of the first SYMBOL sub-query leaf of leaves, or -1 when none is.
    private static int indexOfSymbolSubQueryLeaf(ObjList<String> leaves) {
        for (int i = 0, n = leaves.size(); i < n; i++) {
            if (SYMBOL_SUB_QUERY_LEAF.matcher(leaves.getQuick(i)).matches()) {
                return i;
            }
        }
        return -1;
    }

    // True when the leaf keys sym or s2 of symbolKeyColumns() with constants: a
    // key form of symbolKeyLeaf() other than a sub-query.
    private static boolean isConstantSymbolKey(String leaf) {
        return SYMBOL_KEY_LEAF.matcher(leaf).matches() && !leaf.contains(" IN (SELECT ");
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
     *     {@code WhereClauseParser.analyzeLess} finds
     *     {@code nodesEqual(lhs, rhs)} on a STRICT operator, sets the model's
     *     intrinsic value to FALSE, and no filter is compiled at all -- with or
     *     without a sibling conjunct beside it;</li>
     *     <li>{@code WHERE c_ip <= c_ip} does reach the compiled filter. The
     *     non-strict arm records a tautology and leaves the node in the
     *     residual. So does a self-comparison under an OR, or one nested inside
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

    // What the query returns, its rows sorted, as an index can return them in
    // another order than a scan, or the message of the error it fails with,
    // without its position.
    private static String outcomeOf(String sql) {
        final StringSink rows = new StringSink();
        try {
            printSql(sql, rows);
        } catch (SqlException e) {
            return ERROR_OUTCOME + e.getFlyweightMessage();
        } catch (CairoException e) {
            return ERROR_OUTCOME + e.getFlyweightMessage();
        } catch (ImplicitCastException e) {
            return ERROR_OUTCOME + e.getFlyweightMessage();
        }
        final String[] lines = rows.toString().split("\n");
        Arrays.sort(lines);
        return String.join("\n", lines);
    }

    // Two SYMBOL columns, so that a key on one can meet a sub-query leaf on the
    // other, a VARCHAR, whose leaves draw STRING_LIKE operands as the SYMBOLs'
    // do, and an INT, an IPv4 and a TIMESTAMP, which take every other leaf
    // form.
    private static ObjList<FuzzColumn> symbolKeyColumns() {
        final ObjList<FuzzColumn> columns = new ObjList<>();
        columns.add(new FuzzColumn("sym", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("s2", SymbolType.INSTANCE));
        columns.add(new FuzzColumn("vk", VarcharType.INSTANCE));
        columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
        columns.add(new FuzzColumn("c_ip", IPv4Type.INSTANCE));
        columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));
        return columns;
    }

    // symbolKeyColumns() as table t, whose sym has a posting index that covers
    // vk and c_int, so that FuzzSource.rowIdJoinSide() can read it through a
    // covering-index scan.
    private static FuzzTable symbolKeyTable() {
        final ObjList<String> covered = new ObjList<>();
        covered.add("vk");
        covered.add("c_int");
        final ObjList<FuzzColumn> columns = symbolKeyColumns();
        columns.setQuick(0, new FuzzColumn("sym", SymbolType.INSTANCE, new FuzzIndex(FuzzIndex.Kind.POSTING, covered)));
        return new FuzzTable("t", columns, "ts");
    }
}
