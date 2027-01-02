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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.regex.RegexpReplaceVarcharFunctionFactory;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Compares the regular expressions of the Rust expression engine with LEGACY's functions, and so with
 * {@code java.util.regex}, see {@link NativeExpressionComparison}. The property {@code questdb.fuzz.regex} sets the number
 * of random queries, each with patterns of every construct over texts made of the same few pieces.
 */
public class NativeRegexExpressionTest extends AbstractCairoTest {
    private static final String[] ASSERTIONS = {"^", "$", "\\b", "\\B", "\\A", "\\z", "\\Z", "\\G"};
    private static final String[] CLASSES = {
            ".", "\\d", "\\D", "\\w", "\\W", "\\s", "\\S", "\\h", "\\H", "\\v", "\\V", "\\R", "\\X", "\\p{L}", "\\P{Lu}", "\\pN", "\\p{IsAlphabetic}",
            "\\p{Alpha}", "\\p{Punct}", "\\p{IsLatin}", "\\p{InGreek}", "\\p{javaLowerCase}", "\\p{sc=Cyrillic}", "\\p{IsEmoji}", "\\P{ASCII}"
    };
    private static final String COLUMNS = "v, s, c";
    private static final String[] FLAGS = {"i", "iu", "m", "s", "d", "x", "U", "iU", "md", "ims"};
    private static final String[] GROUPS = {"(", "(", "(", "(?:", "(?:", "(?<name>", "(?=", "(?!", "(?<=", "(?<!", "(?>"};
    private static final String[] MALFORMED = {
            "(", ")", "[", "]", "{", "}", "*", "+", "?", "\\", "(?", "(?<", "(?<a", "(?<a>", "[^", "&&", "{2", "{2,1}", "{99999999999}", "\\p", "\\p{", "\\p{Foo}",
            "\\p{IsFoo}", "\\p{sc=Foo}", "\\x", "\\x{110000}", "\\u12", "\\08", "\\c", "\\k", "\\k<b>", "\\N{foo}", "\\Q", "\\E", "\\y", "\\_", "b-a", "(?y)", "(?i",
            "\\b{x}", "#", " ", "|", "-", ",", "\u00e9", "\n"
    };
    /**
     * The characters {@code java.util.regex} may read of the texts of a table to find the matches of a random pattern.
     * A pattern that needs more takes a time that is exponential in the length of a text, and the engine gives up on it.
     */
    private static final int MAX_READS = 1 << 20;
    /**
     * Letters whose other case is special, marks, characters of every length, line terminators and flags of countries.
     */
    private static final String[] PIECES = {
            "a", "b", "c", "a", "b", "A", "B", "1", "2", "_", " ", "-", "\n", "\r", "\r\n", "k", "K", "\u212a", "i", "I", "\u0130", "\u0131", "s", "\u017f", "\u00df", "\u1e9e",
            "\u00e9", "\u00c9", "e\u0301", "\u0301", "\u20ac", "\u0085", "\u2028", "\ud83d\ude00", "\ud801\udc28", "\ud801\udc00", "\ud83c\udde9\ud83c\uddea", "\u1100\u1161\u11a8",
            "\u0915\u094d\u0937", "\u01c4", "\u01c5", "\u01c6"
    };
    private static final String[] QUANTIFIERS = {"*", "+", "?", "*?", "+?", "??", "*+", "++", "?+", "{2}", "{1,2}", "{2,}", "{0,2}?", "{1,2}+", "{0}"};
    private static final String[] REPLACEMENTS = {
            "", "x", "$0", "$1", "$2", "<$1>", "$1$0", "$10", "\\$1", "\\\\", "\\", "$", "$a", "${name}", "${other}", "${}", "${1a}", "${name", "\u00e9$0\ud83d\ude00", "$1\u20ac"
    };
    private static final int ROUNDS = Integer.getInteger("questdb.fuzz.regex", 60);
    // an error without a timeout behind it. It reads a text without one from each of its characters to its end
    private static final String SLOW_PATTERN = ".*error(?!.*timeout)";
    private final ObjList<String> texts = new ObjList<>();

    /**
     * A pattern that takes a time exponential in the length of the text, for which LEGACY has no limit and no cancel,
     * ends the query once the matcher took its steps. The next query runs.
     */
    @Test
    public void testCancelWithinABatch() throws Exception {
        // the rows of one batch take many calls of the engine, between which the query sees that it is cancelled
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, 1 k, rpad(x::VARCHAR, 6_000, 'a')::VARCHAR v, rpad(x::VARCHAR, 6_000, 'a')::SYMBOL y FROM long_sequence(25))");
            execute("CREATE TABLE u AS (SELECT 1 k, 'bb' z)");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            final CancellingBreaker breaker = new CancellingBreaker();
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : new String[]{
                        "SELECT x FROM t WHERE v !~ '<pattern>'",
                        "SELECT x FROM t WHERE y !~ '<pattern>'",
                        "SELECT x, v ~ '<pattern>' FROM t",
                        "SELECT v ~ '<pattern>' m, count() FROM t",
                        "SELECT t.x FROM t JOIN u ON t.k = u.k WHERE (t.v || u.z) !~ '<pattern>'",
                        "SELECT t.x, u.z FROM t LEFT JOIN u ON t.k = u.k AND (t.v || u.z) ~ '<pattern>'",
                }) {
                    final int quickChecks;
                    try (RecordCursorFactory factory = select(sql.replace("<pattern>", "error"))) {
                        quickChecks = breaker.run(factory, 0);
                    }
                    try (RecordCursorFactory factory = select(sql.replace("<pattern>", SLOW_PATTERN))) {
                        final int checks = breaker.run(factory, 0);
                        Assert.assertTrue(sql + ", " + checks + " checks, " + quickChecks + " without a slow row", checks >= quickChecks + 15);
                        for (int cancelAt : new int[]{checks / 3, checks / 2}) {
                            final CairoException e = Assert.assertThrows(CairoException.class, () -> breaker.run(factory, cancelAt));
                            Assert.assertTrue(e.isCancellation());
                            Assert.assertEquals(sql, cancelAt, breaker.checks);
                        }
                        Assert.assertEquals(sql, checks, breaker.run(factory, 0));
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testHostilePatternEndsTheQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, rpad('a', 60, 'a') s FROM long_sequence(3))");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String projection : new String[]{"s ~ '(a+)+\\1b'", "regexp_replace(s, '(a+)+\\1b', 'x')"}) {
                    assertQuery("SELECT " + projection + " FROM t").noLeakCheck().fails(-1, "regular expression takes too many steps [limit=134217728]");
                }
                try (RecordCursorFactory factory = select("SELECT s ~ '(a+)+\\1b' FROM t"); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // the data is at fault and not the engine (CellError path)
                    final CairoException failure = Assert.assertThrows(CairoException.class, () -> CursorPrinter.println(cursor, factory.getMetadata(), new StringSink()));
                    Assert.assertFalse(failure.isCritical());
                    Assert.assertFalse(failure.isKernelDefect());
                }
                // KernelError::query path across JNI also produces a non-critical, non-defect CairoException
                try (RecordCursorFactory factory = select("SELECT approx_median(-1.0) FROM long_sequence(1)"); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final CairoException failure = Assert.assertThrows(CairoException.class, () -> CursorPrinter.println(cursor, factory.getMetadata(), new StringSink()));
                    TestUtils.assertContains(failure.getFlyweightMessage(), "Negative values cannot be recorded");
                    Assert.assertFalse(failure.isCritical());
                    Assert.assertFalse(failure.isKernelDefect());
                }
                assertQuery("SELECT count() FROM t WHERE s ~ '(a+)\\1$'").noLeakCheck().noRandomAccess().sizeMayVary().returns("count\n3\n");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLongTexts() throws Exception {
        assertMemoryLeak(() -> {
            // Java recurses for each iteration, and its stack overflows
            final int count = 50_000;
            execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR, s STRING, c CHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final String text = "ab".repeat(count) + "c";
            insert(text, new Utf8String(text), 'a');
            compareWith("v ~ '^(a|b)*c$'", "true");
            compareWith("s ~ '^(?:(a|b)*)(?=c)\\1'", "false");
            compareWith("s !~ '^(a|b)*+c(?<=(b)c)'", "false");
        });
    }

    @Test
    public void testNamedCharacters() throws Exception {
        // Rust compiles no pattern with a name before Java told it the character
        assertMemoryLeak(() -> {
            createTable(TestUtils.generateRandom(LOG), 100);
            final String[] patterns = {
                    "\\N{LATIN SMALL LETTER A}", "[\\N{LATIN SMALL LETTER A}\\N{LATIN SMALL LETTER B}]+", "\\N{GRINNING FACE}|\\N{euro sign}",
                    "(?i)\\N{LATIN SMALL LETTER A}\\N{LATIN SMALL LETTER A}?"
            };
            for (String pattern : patterns) {
                bindVariableService.clear();
                bindVariableService.setStr(0, pattern);
                final String split = quote(pattern.substring(0, 5)) + " || " + quote(pattern.substring(5));
                for (String argument : new String[]{quote(pattern), split, "$1"}) {
                    compare("v ~ " + argument + ", s !~ " + argument + ", regexp_replace(s, " + argument + ", '<$0>')");
                }
            }
            for (String pattern : new String[]{"a\\N{NO SUCH NAME}", "\\N{LATIN SMALL LETTER A}\\N{}", "\\N{LATIN SMALL LETTER A", "\\N{\u00e9}"}) {
                bindVariableService.clear();
                bindVariableService.setStr(0, pattern);
                compareFailure("s ~ " + quote(pattern));
                compareFailure("v ~ $1");
            }
        });
    }

    @Test
    public void testMalformedPatterns() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd, 10);
            compareFailure("s ~ 'a\tb(?<n>c)[d'");
            int count = 0;
            for (int i = 0; i < 50 * ROUNDS; i++) {
                final String pattern = malformed(rnd);
                if (!isValid(pattern)) {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, pattern);
                    compareFailure(switch (count++ % 3) {
                        case 0 -> "s ~ $1";
                        case 1 -> "v ~ $1";
                        default -> "regexp_replace(s, $1, 'x')";
                    });
                }
            }
            Assert.assertTrue(count > 0);
        });
    }

    @Test
    public void testMatchChar() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TestUtils.generateRandom(LOG), 300);
            compare("s ~ 'a'::CHAR, s !~ 'a'::CHAR, v ~ 'b'::CHAR, s ~ '\u20ac'::CHAR, s !~ '\u00e9'::CHAR, s ~ NULL::CHAR, 'abc' ~ 'c'::CHAR, NULL::STRING !~ 'c'::CHAR");
        });
    }

    @Test
    public void testMatchFuzz() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd, 200);
            final StringSink projection = new StringSink();
            for (int i = 0; i < ROUNDS; i++) {
                projection.clear();
                bindVariableService.clear();
                for (int k = 0; k < 6; k++) {
                    final String pattern = pattern(rnd);
                    if (k < 2) {
                        bindVariableService.setStr(k, pattern);
                    }
                    final String argument = k < 2 ? "$" + (k + 1) : quote(pattern);
                    projection.put(k > 0 ? ", " : "").put("v ~ ").put(argument).put(", s ~ ").put(argument);
                    if (k >= 2) {
                        // this operator takes constants alone
                        projection.put(", s !~ ").put(argument);
                    }
                }
                compare(projection.toString());
            }
        });
    }

    @Test
    public void testManySlowTexts() throws Exception {
        // the pattern looks for an error from each start of a text: 20 texts take more steps together than one may
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, (x % 3)::INT k, v, v::STRING s, v::SYMBOL y FROM (
                            SELECT x, CASE x % 5
                                WHEN 0 THEN rpad(x::VARCHAR, 3_000, 'a')
                                WHEN 1 THEN x || ' error ' || rpad('', 2_000, 'b')
                                WHEN 2 THEN x || ' error ' || rpad('', 2_000, 'b') || ' timeout'
                                WHEN 3 THEN x || ' timeout error \u00e9'
                            END::VARCHAR v
                            FROM long_sequence(100)
                        )
                    )
                    """);
            execute("CREATE TABLE u AS (SELECT (x % 3)::INT k, CASE WHEN x = 1 THEN 'timeout' ELSE 'error' END z FROM long_sequence(2))");
            final StringSink matching = new StringSink();
            final StringSink others = new StringSink();
            final StringSink projected = new StringSink();
            final StringSink joined = new StringSink();
            final StringSink extended = new StringSink();
            int matchCount = 0;
            for (int x = 1; x <= 100; x++) {
                final boolean isMatch = x % 5 == 1 || x % 5 == 3;
                matchCount += isMatch ? 1 : 0;
                (isMatch ? matching : others).put(x).put('\n');
                final int length = switch (x % 5) {
                    case 0 -> 3_000;
                    case 1 -> 2_001;
                    case 2 -> Integer.toString(x).length() + 2_015;
                    case 3 -> 2;
                    default -> -1;
                };
                projected.put(x).put('\t').put(isMatch).put('\t').put(!isMatch).put('\t').put(length).put('\n');
                // a timeout behind the text where k is 1, an error where it is 2; NULL || z is z
                final boolean isJoined = x % 3 == 2;
                if (isJoined) {
                    joined.put(x).put('\n');
                }
                extended.put(x).put('\t').put(isJoined ? "error" : "").put('\n');
            }
            final String expectedMatches = "x\n" + matching;
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String column : new String[]{"v", "s", "y"}) {
                    assertQuery("SELECT x FROM t WHERE " + column + " ~ '" + SLOW_PATTERN + "'").noLeakCheck().noRandomAccess().sizeMayVary().returns(expectedMatches);
                }
                assertQuery("SELECT x FROM t WHERE v !~ '" + SLOW_PATTERN + "'").noLeakCheck().noRandomAccess().sizeMayVary().returns("x\n" + others);
                assertQuery("SELECT x, v ~ '" + SLOW_PATTERN + "' a, s !~ '" + SLOW_PATTERN + "' b, length(regexp_replace(s, '" + SLOW_PATTERN + "', '')) c FROM t")
                        .noLeakCheck().noRandomAccess().sizeMayVary().returns("x\ta\tb\tc\n" + projected);
                assertQuery("SELECT y ~ '" + SLOW_PATTERN + "' m, count() FROM t ORDER BY m")
                        .noLeakCheck().noRandomAccess().sizeMayVary().returns("m\tcount\nfalse\t" + (100 - matchCount) + "\ntrue\t" + matchCount + "\n");
                assertQuery("SELECT t.x FROM t JOIN u ON t.k = u.k WHERE (t.s || u.z) ~ '" + SLOW_PATTERN + "' ORDER BY x")
                        .noLeakCheck().noRandomAccess().sizeMayVary().returns("x\n" + joined);
                assertQuery("SELECT t.x, u.z FROM t LEFT JOIN u ON t.k = u.k AND (t.s || u.z) ~ '" + SLOW_PATTERN + "' ORDER BY x")
                        .noLeakCheck().noRandomAccess().sizeMayVary().returns("x\tz\n" + extended);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
            // what counts its rows counts each once
            new NativeExpressionComparison(sqlExecutionContext, "x, v, s, y", "t").ordered().compare(
                    "rnd_int(), timestamp_sequence(0, 1_000), v ~ '" + SLOW_PATTERN + "', CASE WHEN x % 2 = 0 THEN rnd_long() END,"
                            + " regexp_replace(v, '" + SLOW_PATTERN + "', '<$0>'), y !~ '" + SLOW_PATTERN + "', rnd_double()"
            );
        });
    }

    @Test
    public void testNulls() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TestUtils.generateRandom(LOG), 20);
            compare("s ~ NULL, v ~ NULL, s !~ NULL, NULL ~ 'a', NULL !~ 'a', s ~ '', v ~ '', s !~ ''");
            compare("regexp_replace(s, NULL, 'x'), regexp_replace(v, NULL, 'x'), regexp_replace(s, 'a', NULL), regexp_replace(v, 'a', NULL), regexp_replace(NULL, 'a', 'x')");
            bindVariableService.clear();
            bindVariableService.setStr(0, null);
            bindVariableService.setStr(1, "a");
            compare("s ~ $1, v ~ $1, regexp_replace(s, $1, 'x'), regexp_replace(v, $2, $1), regexp_replace(v, $1, $1)");
            // a malformed pattern fails also without a replacement
            bindVariableService.setStr(1, "a(");
            compareFailure("regexp_replace(v, $2, $1)");
        });
    }

    @Test
    public void testReplaceFuzz() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd, 200);
            final StringSink projection = new StringSink();
            for (int i = 0; i < ROUNDS; i++) {
                projection.clear();
                bindVariableService.clear();
                for (int k = 0; k < 6; k++) {
                    final String pattern = pattern(rnd);
                    final String replacement = REPLACEMENTS[rnd.nextInt(REPLACEMENTS.length)];
                    if (k == 0) {
                        bindVariableService.setStr(0, pattern);
                        bindVariableService.setStr(1, replacement);
                    }
                    projection.put(k > 0 ? ", " : "").put("regexp_replace(").put(k % 2 == 0 ? 'v' : 's').put(", ")
                            .put(k == 0 ? "$1" : quote(pattern)).put(", ").put(k == 0 ? "$2" : quote(replacement)).put(')');
                }
                compare(projection.toString());
            }
        });
    }

    @Test
    public void testReplaceLength() throws Exception {
        final int maxLength = 6;
        node1.setProperty(PropertyKey.CAIRO_SQL_STR_FUNCTION_BUFFER_MAX_SIZE, maxLength);
        assertMemoryLeak(() -> {
            createTable(TestUtils.generateRandom(LOG), 200);
            // the length counts before each match, so the last may go over the limit
            compare("regexp_replace(s, 'a', 'xyz'), regexp_replace(v, '', '\u20ac'), regexp_replace('aaa', 'a', 'xyz'), regexp_replace('aa', 'a', 'xyz'), regexp_replace('aaaaaaa', 'a', 'x'), regexp_replace('aaaaaaaa', 'a', 'x')");
        });
    }

    @Test
    public void testReplaceWithGroup() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd, 200);
            // with a constant pattern from ^ to $ the group replaces the text, and a VARCHAR may be one of bytes. LEGACY
            // matches a VARCHAR that is no UTF-8 up to the fault where the pattern reads characters: such a text is NULL
            for (int i = 0; i < ROUNDS; i++) {
                final StringSink projection = new StringSink();
                final StringSink reference = new StringSink();
                for (int k = 0; k < 6; k++) {
                    String pattern;
                    do {
                        pattern = "^" + (k % 2 == 0 ? bytes(rnd) : pattern(rnd)) + "$";
                    } while (!isValid(pattern) || !isCheap(pattern));
                    final int groups = Pattern.compile(pattern).matcher("").groupCount();
                    final String call = "regexp_replace(" + (k < 4 ? 'v' : 's') + ", " + quote(pattern) + ", '$" + rnd.nextInt(groups + 1) + "')";
                    projection.put(k > 0 ? ", " : "").put(call);
                    reference.put(k > 0 ? ", " : "");
                    if (k < 4 && !RegexpReplaceVarcharFunctionFactory.canSkipUtf8Decoding(pattern)) {
                        reference.put("CASE WHEN v::STRING IS NOT NULL THEN ").put(call).put(" END");
                    } else {
                        reference.put(call);
                    }
                }
                new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").compareWith(projection.toString(), reference.toString());
            }
            compareFailure("regexp_replace(v, '^(a)$', '$2')");
        });
    }

    /**
     * Cases a random pattern seldom has.
     */
    @Test
    public void testSemantics() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TestUtils.generateRandom(LOG), 300);
            for (String pattern : new String[]{
                    // the text of a group that a loop repeats, and of one a look captures
                    "((a)|b)+", "(a|ab)(c|bcd)*", "((a)*b?){2}", "(?=(a+))a*b\\1", "(?:(a)|b)*", "(a*)*", "(a*)+?b", "(a|b)*?c", "((a)?b)*",
                    // possessive and atomic groups do not give back
                    "a*+a", "(?>a|ab)c", "[ab]++b", "(?:a|b)++c", "(?>a*)b",
                    // looks
                    "(?<=a|bc)b", "(?<!a)b", "(?<=(a))b\\1", "(?!ab)a", "a(?=b(?=c))", "(?<=^a)b", "(?<=a{1,2})b", "(?<=\\b)a",
                    // the end of the text, and of a line
                    "a$", "(?m)^a", "(?m)a$", "(?d)a$", "(?md)^b$", "a\\Z", "a\\z", "$", "^", "(?s)a.b", "a.b", "(?d)a.",
                    // one run at the start of the text
                    "^a", "(?d)^a", "^[ab]+", "^(a+)", "\\Aa", "^.",
                    // matches after the last one, and between graphemes
                    "\\Ga", "\\X", "\\b{g}", "a\\b{g}", "\\R", "\\R{2}", "\\r\\R", "\\b", "\\B", "(?U)\\b",
                    // classes
                    "[a-c&&[^b]]", "[^a-c&&b]", "[a&&b]", "[&&a]", "[a&&]", "[a-c&&[ab]&&[b]]", "[\\]a]", "[a-]", "[-a]", "[a\\-c]", "[^\\W_]", "[[ab][^c]]", "[\\Qa]\\E]",
                    // cases
                    "(?i)k", "(?iu)k", "(?i)\u0131", "(?iu)\u0131", "(?iu)\u00df", "(?iu)[a-z]", "(?i)[A-C]", "(?iu)\u00c9", "(?i)\u00c9", "(?i)(a)\\1", "(?iu)(.)\\1", "a(?i)b(?-i)c", "(?i:a)b",
                    // text without a meaning, comments, and characters by number or name
                    "\\Qa.b\\E", "\\Qa", "(?x) a b # c", "(?x)a#b\nb", "(?x)[a b]", "\\x61", "\\x{1F600}", "\\u0061", "\\ud83d\\ude00", "\\0141", "\\N{LATIN SMALL LETTER A}", "\\cJ", "\\t|\\n|\\r|\\f|\\a|\\e",
                    // counts, and references to groups that are not there
                    "a{2}", "a{0}", "a{1,2}?", "(a){2,}", "(ab){0,1}", "(a)\\11", "\\1(a)", "(a)?\\1", "(?<n>a)\\k<n>",
            }) {
                final String argument = quote(pattern);
                compare("v ~ " + argument + ", s ~ " + argument + ", s !~ " + argument
                        + ", regexp_replace(v, " + argument + ", '<$0>'), regexp_replace(s, " + argument + ", '<$0>')");
            }
        });
    }

    /**
     * A pattern Java runs over the bytes of a VARCHAR: with no class but of the form {@code [..]+}.
     */
    private static String bytes(Rnd rnd) {
        final String[] tokens = {"a", "b", "(a|b)", "(.*)", "(.+)", "(.*?)", ".", ".*", "[^a]+", "([ab]+)", "([^b]+)", "(a)?", "(?:a|b)*", "(.)", "(..)", "(\\n)", "$", "(b*)", "|", "(?i)", "\\."};
        final StringSink sink = new StringSink();
        do {
            sink.put(tokens[rnd.nextInt(tokens.length)]);
        } while (rnd.nextInt(4) != 0);
        return sink.toString();
    }

    /**
     * Compares the engine with LEGACY on {@code SELECT <projection> FROM t}.
     */
    private static void compare(String projection) throws Exception {
        new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").compare(projection);
    }

    /**
     * Compares the engine with {@code expected}, the value of the only row, where Java's stack overflows.
     */
    private static void compareWith(String projection, String expected) throws Exception {
        final ObjList<ObjList<String>> rows = new ObjList<>();
        rows.add(new ObjList<>(expected));
        new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").compare(projection, rows);
    }

    /**
     * As {@link #compare}, for a statement that fails as a whole, with the same error at the same position in both.
     */
    private static void compareFailure(String projection) throws Exception {
        final NativeExpressionComparison comparison = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t");
        comparison.compare(projection);
        Assert.assertEquals(projection, 1, comparison.failureCount());
    }

    /**
     * Creates {@code t} with random texts, among them NULL, the empty text, lone surrogates and bytes that are no UTF-8.
     */
    private void createTable(Rnd rnd, int rows) throws Exception {
        texts.clear();
        execute("CREATE TABLE t (ts TIMESTAMP, v VARCHAR, s STRING, c CHAR) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        try (TableWriter writer = getWriter("t")) {
            for (int i = 0; i < rows; i++) {
                final String text = i == 0 ? null : i == 1 ? "" : i == 2 ? "abcabbcaabbabacabcd" : text(rnd);
                if (text != null) {
                    texts.add(text);
                }
                final TableWriter.Row row = writer.newRow(i * 1_000L);
                row.putVarchar(1, text == null ? null : i % 16 == 15 ? damaged(text, rnd) : new Utf8String(text));
                row.putStr(2, text != null && i % 16 == 14 ? text + (rnd.nextBoolean() ? "\ud83d" : "\ude00a") : text);
                row.putChar(3, i % 7 == 6 ? 0 : PIECES[rnd.nextInt(PIECES.length)].charAt(0));
                row.append();
            }
            writer.commit();
        }
    }

    private static Utf8String damaged(String text, Rnd rnd) {
        final byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        bytes[rnd.nextInt(bytes.length)] = (byte) (0x80 + rnd.nextInt(0x80));
        return new Utf8String(bytes, false);
    }

    private static void insert(String text, Utf8String varchar, char c) {
        try (TableWriter writer = getWriter("t")) {
            final TableWriter.Row row = writer.newRow(0);
            row.putVarchar(1, varchar);
            row.putStr(2, text);
            row.putChar(3, c);
            row.append();
            writer.commit();
        }
    }

    private boolean isCheap(String pattern) {
        final CountedText text = new CountedText();
        final Matcher matcher = Pattern.compile(pattern).matcher(text);
        for (int i = 0, n = texts.size(); i < n; i++) {
            text.text = texts.getQuick(i);
            matcher.reset();
            try {
                while (matcher.find()) {
                    // the next match may cost more
                }
            } catch (TooManyReadsException e) {
                return false;
            }
        }
        return true;
    }

    private static boolean isValid(String pattern) {
        try {
            Pattern.compile(pattern);
            return true;
        } catch (PatternSyntaxException e) {
            return false;
        }
    }

    private String malformed(Rnd rnd) {
        final StringSink sink = new StringSink();
        do {
            sink.put(rnd.nextBoolean() ? MALFORMED[rnd.nextInt(MALFORMED.length)] : pattern(rnd));
        } while (rnd.nextInt(3) != 0);
        return sink.toString();
    }

    private String pattern(Rnd rnd) {
        final StringSink sink = new StringSink();
        do {
            sink.clear();
            if (rnd.nextInt(5) == 0) {
                sink.put("(?").put(FLAGS[rnd.nextInt(FLAGS.length)]).put(')');
            }
            putAlternatives(sink, rnd, 2);
        } while (!isValid(sink.toString()) || !isCheap(sink.toString()));
        return sink.toString();
    }

    private static void putAlternatives(StringSink sink, Rnd rnd, int depth) {
        do {
            for (int i = rnd.nextInt(4); i > 0; i--) {
                putAtom(sink, rnd, depth);
                if (rnd.nextInt(5) < 2) {
                    sink.put(QUANTIFIERS[rnd.nextInt(QUANTIFIERS.length)]);
                }
            }
            if (rnd.nextInt(4) != 0) {
                return;
            }
            sink.put('|');
        } while (true);
    }

    private static void putAtom(StringSink sink, Rnd rnd, int depth) {
        final int kind = rnd.nextInt(16);
        if (kind < 6 || depth == 0 && kind > 11) {
            sink.put(PIECES[rnd.nextInt(kind < 4 ? 5 : PIECES.length)]);
        } else if (kind < 8) {
            sink.put(CLASSES[rnd.nextInt(CLASSES.length)]);
        } else if (kind < 10) {
            sink.put(rnd.nextInt(3) == 0 ? "[^" : "[");
            for (int i = 1 + rnd.nextInt(3); i > 0; i--) {
                switch (rnd.nextInt(6)) {
                    case 0 -> sink.put("a-c");
                    case 1 -> sink.put(CLASSES[1 + rnd.nextInt(CLASSES.length - 1)]);
                    case 2 -> sink.put("&&");
                    case 3 -> sink.put("[b\u00e0-\u00ff]");
                    default -> sink.put(PIECES[rnd.nextInt(PIECES.length)]);
                }
            }
            sink.put(']');
        } else if (kind == 10) {
            sink.put(ASSERTIONS[rnd.nextInt(ASSERTIONS.length)]);
        } else if (kind == 11) {
            sink.put('\\').put(1 + rnd.nextInt(2));
        } else {
            sink.put(GROUPS[rnd.nextInt(GROUPS.length)]);
            putAlternatives(sink, rnd, depth - 1);
            sink.put(')');
        }
    }

    private static String quote(String text) {
        return "'" + text.replace("'", "''") + "'";
    }

    private static String text(Rnd rnd) {
        final StringSink sink = new StringSink();
        final int limit = rnd.nextInt(16) == 0 ? 20 : 7;
        final int pieces = rnd.nextInt(3) == 0 ? PIECES.length : 5;
        for (int i = 0, n = 1 + rnd.nextInt(limit); i < n; i++) {
            sink.put(PIECES[rnd.nextInt(pieces)]);
        }
        return sink.toString();
    }

    /**
     * Cancels the query at one of its checks.
     */
    private static class CancellingBreaker extends AtomicBooleanCircuitBreaker {
        private int cancelAt;
        private int checks;

        private CancellingBreaker() {
            super(engine);
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            if (++checks == cancelAt) {
                cancel();
            }
            super.statefulThrowExceptionIfTrippedNoThrottle();
        }

        /**
         * Reads the rows of {@code factory}, cancels at the check {@code cancelAt} unless that is 0, and returns how many there were.
         */
        private int run(RecordCursorFactory factory, int cancelAt) throws Exception {
            reset();
            this.cancelAt = cancelAt;
            checks = 0;
            int rows = 0;
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    rows++;
                }
            }
            Assert.assertTrue(rows == 25 || rows == 1);
            return checks;
        }
    }

    private static class CountedText implements CharSequence {
        private int reads;
        private String text = "";

        @Override
        public char charAt(int index) {
            if (++reads > MAX_READS) {
                throw new TooManyReadsException();
            }
            return text.charAt(index);
        }

        @Override
        public int length() {
            return text.length();
        }

        @Override
        public CharSequence subSequence(int start, int end) {
            return text.subSequence(start, end);
        }

        @Override
        public String toString() {
            return text;
        }
    }

    private static class TooManyReadsException extends RuntimeException {
    }
}
