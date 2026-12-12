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

package io.questdb.test.griffin.engine.functions.regex;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.regex.AbstractLikeVarcharFunctionFactory;
import io.questdb.std.Chars;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class LikeVarcharFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testBindVariableConcatIndexed() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_varchar('H','E','L','L','O') name from long_sequence(2000))");

            bindVariableService.setStr(0, "H");
            try (RecordCursorFactory factory = select("select * from x where name like '%' || $1 || '%'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    Assert.assertNotEquals(-1, sink.toString().indexOf('H'));
                }
            }
        });
    }

    @Test
    public void testBindVariableConcatNamed() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_varchar('H','E','L','L','O') name from long_sequence(2000))");

            bindVariableService.setStr("str", "H");
            try (RecordCursorFactory factory = select("select * from x where name like '%' || :str || '%'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    Assert.assertNotEquals(-1, sink.toString().indexOf('H'));
                }
            }
        });
    }

    @Test
    public void testConstContainsSwarAnchorsOnRarestByte() throws Exception {
        // The SWAR scan returns the same rows whichever pattern byte it searches for, but it verifies the whole
        // pattern at each occurrence of that byte, so it runs fastest on the byte that is rarest in text.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s VARCHAR)");
            // URLs repeat '.' in every host name; 'g' is rarer than 'o', 'l' and 'e' in English
            assertSwarAnchorByte((byte) 'g', ".google.");
            // the space, 'e' and 't' are the most common bytes of English text
            assertSwarAnchorByte((byte) 'h', "the ");
            // 'x' is among the rarest English letters; '/' separates every URL path segment
            assertSwarAnchorByte((byte) 'x', "/index");
            // capitals make up a few percent of text, spread over 26 letters, so 'G' is rarer than 'g', 'l', 'o'
            // and 'e'; a rare first byte stays the anchor
            assertSwarAnchorByte((byte) 'G', "Google");
            // U+0449 is D1 89: every Russian letter from р to я starts with 0xD1, while among Russian letters
            // only щ ends in 0x89
            assertSwarAnchorByte((byte) 0x89, "щ");
            // U+0434 is D0 B4: every uppercase Russian letter and а to п start with 0xD0, while among Russian
            // letters only д ends in 0xB4
            assertSwarAnchorByte((byte) 0xB4, "д");
        });
    }

    @Test
    public void testContainsPatternRoutesByByteSize() throws Exception {
        // The three scans print the same plan (s like %p%), report the same cost and return the same rows,
        // so only the filter's class shows which one a pattern gets. The byte and generic scans are private,
        // so the test names them by their binary names.
        final String byteScan = AbstractLikeVarcharFunctionFactory.class.getName() + "$ConstContainsByteVarcharFunction";
        final String swarScan = AbstractLikeVarcharFunctionFactory.ConstContainsSwarVarcharFunction.class.getName();
        final String genericScan = AbstractLikeVarcharFunctionFactory.class.getName() + "$ConstContainsVarcharFunction";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s VARCHAR)");
            execute("INSERT INTO t VALUES (1, NULL), (2, 'x.google.y')");
            // the pattern's size in UTF-8 bytes decides, not its length in chars or code points
            assertContainsFilterClass(byteScan, "z");            // 1 byte
            assertContainsFilterClass(swarScan, "é");            // 1 char, 2 bytes
            assertContainsFilterClass(swarScan, "ez");           // 2 bytes
            assertContainsFilterClass(swarScan, "\uD83D\uDE80"); // 1 code point, 2 chars, 4 bytes
            assertContainsFilterClass(swarScan, "abcdefgh");     // 8 bytes
            assertContainsFilterClass(swarScan, "абвг");         // 4 chars, 8 bytes
            assertContainsFilterClass(genericScan, "abcdefghi"); // 9 bytes
            assertContainsFilterClass(genericScan, "абвгд");     // 5 chars, 10 bytes
        });
    }

    @Test
    public void testEmptyLike() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            create table x as (
                            select cast('ABCGE' as varchar) as name from long_sequence(1)
                            union
                            select cast('SBDHDJ' as varchar) as name from long_sequence(1)
                            union
                            select cast('BDGDGGG' as varchar) as name from long_sequence(1)
                            union
                            select cast('AAAAVVV' as varchar) as name from long_sequence(1)
                            )"""
            );

            assertQuery("select * from x where name like ''")
                    .noLeakCheck()
                    .returns("name\n");
        });
    }

    @Test
    public void testInvalidRegex() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            create table x as (
                            select cast('ABCGE' as varchar) as name from long_sequence(1)
                            union
                            select cast('SBDHDJ' as varchar) as name from long_sequence(1)
                            union
                            select cast('BDGDGGG' as varchar) as name from long_sequence(1)
                            union
                            select cast('AAAAVVV' as varchar) as name from long_sequence(1)
                            )"""
            );

            assertQuery("select * from x where name like '[][n'")
                    .noLeakCheck()
                    .returns("name\n");
        });
    }

    @Test
    public void testLikeCharacterNoMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_varchar() name from long_sequence(2000))");
            try (RecordCursorFactory factory = select("select * from x where name like 'H'")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    println(factory, cursor);
                    Assert.assertEquals(-1, Chars.indexOf(sink, 'H'));
                }
            }
        });
    }

    @Test
    public void testLikeEscapeAtEndRegConstFunc() throws Exception {
        String createTable = "CREATE TABLE myTable (name varchar)";
        String query = "SELECT * FROM myTable WHERE name LIKE '%docs\\';";
        assertQuery(query)
                .ddl(createTable)
                .fails(5, "found [tok='%docs\\', len=6] LIKE pattern must not end with escape character");
    }

    @Test
    public void testLikeEscapeAtEndRegExpFunc() throws Exception {
        String createTable = "CREATE TABLE myTable (name varchar)";
        String query = "SELECT * FROM myTable WHERE name LIKE '_%docs\\';";
        assertQuery(query)
                .ddl(createTable)
                .fails(6, "found [tok='_%docs\\', len=7] LIKE pattern must not end with escape character");
    }

    @Test
    public void testLikeEscapeOneSlashes() throws Exception {
        String createTable = "CREATE TABLE myTable (name varchar)";
        String insertRow = "INSERT INTO myTable  (name) VALUES ('The path is \\_ignore');";

        String query = "SELECT * FROM myTable WHERE name LIKE 'The path is \\_ignore';";
        String expected1 = "name\n";
        String expected2 = "name\n";

        assertQuery(query)
                .ddl(createTable)
                .mutateWith(insertRow)
                .expectSize()
                .sizeMayVary()
                .returns(expected1, expected2);
    }

    @Test
    public void testLikeEscapeThreeSlashes() throws Exception {
        String createTable = "CREATE TABLE myTable (name varchar)";
        String insertRow = "INSERT INTO myTable  (name) VALUES ('The path is \\_ignore');";

        String query = "SELECT * FROM myTable WHERE name LIKE 'The path is \\\\\\_ignore';";
        String expected1 = "name\n";
        String expected2 = "name\nThe path is \\_ignore\n";

        assertQuery(query)
                .ddl(createTable)
                .mutateWith(insertRow)
                .expectSize()
                .sizeMayVary()
                .returns(expected1, expected2);
    }

    @Test
    public void testLikeEscapeTwoSlashes() throws Exception {
        String createTable = "CREATE TABLE myTable (name varchar)";
        String insertRow = "INSERT INTO myTable  (name) VALUES ('The path is \\_ignore');";

        String query = "SELECT * FROM myTable WHERE name LIKE 'The path is \\\\_ignore';";
        String expected1 = "name\n";
        String expected2 = "name\nThe path is \\_ignore\n";

        assertQuery(query)
                .ddl(createTable)
                .mutateWith(insertRow)
                .expectSize()
                .sizeMayVary()
                .returns(expected1, expected2);
    }

    @Test
    public void testLikeNotRealEscape() throws Exception {
        String createTable = "CREATE TABLE myTable (name varchar)";
        String insertRow = "INSERT INTO myTable  (name) VALUES ('\\\\?\\D:\\path');";

        String query = "SELECT * FROM myTable WHERE name LIKE '\\\\\\\\_\\\\%';";
        String expected1 = "name\n";
        String expected2 = "name\n\\\\?\\D:\\path\n";

        assertQuery(query)
                .ddl(createTable)
                .mutateWith(insertRow)
                .expectSize()
                .sizeMayVary()
                .returns(expected1, expected2);
    }

    @Test
    public void testLikePercentageAtEnd() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            create table x as (
                            select cast('ABCGE' as varchar) as name from long_sequence(1)
                            union
                            select cast('SBDHDJ' as varchar) as name from long_sequence(1)
                            union
                            select cast('BDGDGGG' as varchar) as name from long_sequence(1)
                            union
                            select cast('AAAAVVV' as varchar) as name from long_sequence(1)
                            )"""
            );
            assertQuery("select * from x where name like 'ABC%'")
                    .noLeakCheck()
                    .returns("""
                            name
                            ABCGE
                            """);
        });
    }

    @Test
    public void testLikePercentageAtEndNonAscii() throws Exception {
        assertMemoryLeak(() -> {
            execute(
                    """
                            create table x as (
                            select cast('фу' as varchar) as name from long_sequence(1)
                            union
                            select cast('бар' as varchar) as name from long_sequence(1)
                            union
                            select cast('баз' as varchar) as name from long_sequence(1)
                            )"""
            );
            assertQuery("select * from x where name like 'фу%'")
                    .noLeakCheck()
                    .returns("""
                            name
                            фу
                            """);
        });
    }

    @Test
    public void testLongPatternLike() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x ( s varchar )");
            execute("insert into x values ( 'foobar' ), ( 'foobarbaz' ), ( 'foobarfoo' ), ( 'bazbarfoo foobarbaz' ), ( 'bazbarfoo foobarbaz bazbarfoo' ), ( null ) ");

            assertLike("s\n", "select * from x where s like '%yyy%'");
            assertLike("s\nfoobar\nfoobarbaz\nfoobarfoo\n", "select * from x where s like 'foobar%'");
            assertLike("s\nfoobarbaz\nbazbarfoo foobarbaz\n", "select * from x where s like '%barbaz'");
            assertLike("s\nfoobar\nfoobarbaz\nfoobarfoo\nbazbarfoo foobarbaz\nbazbarfoo foobarbaz bazbarfoo\n", "select * from x where s like '%f%'");
            assertLike("s\nfoobar\nfoobarbaz\nfoobarfoo\nbazbarfoo foobarbaz\nbazbarfoo foobarbaz bazbarfoo\n", "select * from x where s like '%o%'");
            assertLike("s\nfoobar\nfoobarbaz\nfoobarfoo\nbazbarfoo foobarbaz\nbazbarfoo foobarbaz bazbarfoo\n", "select * from x where s like '%ob%'");
            assertLike("s\nfoobar\nfoobarbaz\nfoobarfoo\nbazbarfoo foobarbaz\nbazbarfoo foobarbaz bazbarfoo\n", "select * from x where s like '%foo%'");
            assertLike("s\nfoobar\nfoobarbaz\nfoobarfoo\nbazbarfoo foobarbaz\nbazbarfoo foobarbaz bazbarfoo\n", "select * from x where s like '%foobar%'");
            assertLike("s\nfoobarbaz\nbazbarfoo foobarbaz\nbazbarfoo foobarbaz bazbarfoo\n", "select * from x where s like '%foobarb%'");
            assertLike("s\nfoobarbaz\nbazbarfoo foobarbaz\nbazbarfoo foobarbaz bazbarfoo\n", "select * from x where s like '%foobarba%'");
            assertLike("s\nfoobarbaz\nbazbarfoo foobarbaz\nbazbarfoo foobarbaz bazbarfoo\n", "select * from x where s like '%foobarbaz%'");
            assertLike("s\n", "select * from x where s like 'foofoofoo%'");
            assertLike("s\n", "select * from x where s like '%foofoofoo'");
            assertLike("s\n", "select * from x where s like '%foofoofoo%'");
        });
    }

    @Test
    public void testLongPatternLikeNonAscii() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x ( s varchar )");
            execute("insert into x values ( 'фубар' ), ( 'фубарбаз' ), ( 'фубарфу' ), ( 'базбарфу фубарбаз' ), ( 'базбарфу фубарбаз базбарфу' ), ( null ) ");

            assertLike("s\nфубар\nфубарбаз\nфубарфу\n", "select * from x where s like 'фубар%'");
            assertLike("s\nфубарбаз\nбазбарфу фубарбаз\n", "select * from x where s like '%барбаз'");
            assertLike("s\nфубар\nфубарбаз\nфубарфу\nбазбарфу фубарбаз\nбазбарфу фубарбаз базбарфу\n", "select * from x where s like '%ф%'");
            assertLike("s\nфубар\nфубарбаз\nфубарфу\nбазбарфу фубарбаз\nбазбарфу фубарбаз базбарфу\n", "select * from x where s like '%фу%'");
            assertLike("s\nфубар\nфубарбаз\nфубарфу\nбазбарфу фубарбаз\nбазбарфу фубарбаз базбарфу\n", "select * from x where s like '%фуб%'");
            assertLike("s\nфубар\nфубарбаз\nфубарфу\nбазбарфу фубарбаз\nбазбарфу фубарбаз базбарфу\n", "select * from x where s like '%фуба%'");
            assertLike("s\nфубар\nфубарбаз\nфубарфу\nбазбарфу фубарбаз\nбазбарфу фубарбаз базбарфу\n", "select * from x where s like '%фубар%'");
            assertLike("s\nфубарбаз\nбазбарфу фубарбаз\nбазбарфу фубарбаз базбарфу\n", "select * from x where s like '%фубарба%'");
            assertLike("s\nфубарбаз\nбазбарфу фубарбаз\nбазбарфу фубарбаз базбарфу\n", "select * from x where s like '%фубарбаз%'");
            assertLike("s\n", "select * from x where s like 'фуфуфу%'");
            assertLike("s\n", "select * from x where s like '%фуфуфу'");
            assertLike("s\n", "select * from x where s like '%фуфуфу%'");
        });
    }

    @Test
    public void testNonConstantExpression() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_varchar() name from long_sequence(10))");
            assertQuery("select * from x where name like rnd_str('foo','bar')")
                    .fails(32, "use constant or bind variable");
        });
    }

    @Test
    public void testNotLikeCharacterMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_varchar('H', 'A', 'ZK') name from long_sequence(20))");
            assertQuery("select * from x where not name like 'H'")
                    .noLeakCheck()
                    .returns("""
                            name
                            A
                            ZK
                            ZK
                            ZK
                            ZK
                            A
                            A
                            A
                            ZK
                            A
                            A
                            A
                            A
                            A
                            """);
        });
    }

    @Test
    public void testNotLikeStringMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select rnd_varchar('KL', 'VK', 'XJ', 'TTT') name from long_sequence(30))");
            assertQuery("select * from x where not name like 'XJ'")
                    .noLeakCheck()
                    .returns("""
                            name
                            KL
                            VK
                            TTT
                            VK
                            TTT
                            TTT
                            KL
                            KL
                            KL
                            TTT
                            VK
                            KL
                            KL
                            VK
                            VK
                            TTT
                            TTT
                            KL
                            VK
                            TTT
                            KL
                            KL
                            TTT
                            KL
                            """);
        });
    }

    @Test
    public void testConstContainsSwarExhaustive() throws Exception {
        // Patterns exercising patternSize 1..8 (+ 9-byte non-SWAR fallback), rare-byte anchor at
        // index 0, middle, and last byte, Cyrillic lead bytes (0xD0/0xD1), and 4-byte UTF-8.
        final String[] patterns = {
                "z",          // 1B
                "ez",         // 2B, anchor at end (1)
                "ze",         // 2B, anchor at start (0)
                ".g.",        // 3B, anchor in middle (1)
                "Google",     // 6B, uppercase anchor at start (0)
                ".google.",   // 8B, anchor at index 1 ('g' rarer than '.')
                "eeeeeeez",   // 8B, anchor at last byte (7)
                "zeeeeeee",   // 8B, anchor at first byte (0)
                "eeezeeee",   // 8B, anchor in middle (3)
                "eeGzee",     // 6B, uppercase anchor in middle (2)
                "ДG",         // 3B UTF-8 (0xD0 0x94 'G'), anchor at ASCII 'G' (2)
                "Янд",        // 6B Cyrillic UTF-8 (0xD0/0xD1 lead bytes)
                "\uD83D\uDE80", // 4B UTF-8 emoji
                "error",      // 5B, anchor byte repeats inside the pattern
                "abcdefghi"   // 9B (> MAX_SIZE fallback)
        };

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, s VARCHAR)");

            final String[] rows = buildSwarTestRows(patterns);
            final StringSink insert = new StringSink();
            insert.put("INSERT INTO t VALUES ");
            for (int i = 0; i < rows.length; i++) {
                if (i > 0) {
                    insert.put(',');
                }
                insert.put('(').put(i).put(',');
                if (rows[i] == null) {
                    insert.put("NULL");
                } else {
                    insert.put('\'').put(rows[i]).put('\'');
                }
                insert.put(')');
            }
            execute(insert.toString());

            final StringSink expected = new StringSink();
            final StringSink expectedNotLike = new StringSink();
            for (String pattern : patterns) {
                expected.clear();
                expected.put("id\n");
                expectedNotLike.clear();
                expectedNotLike.put("id\n");
                for (int i = 0; i < rows.length; i++) {
                    if (rows[i] != null && rows[i].contains(pattern)) {
                        expected.put(i).put('\n');
                    } else {
                        // BOOLEAN has no NULL: LIKE is false for a NULL value, so NOT LIKE returns the NULL row.
                        expectedNotLike.put(i).put('\n');
                    }
                }
                assertQuery("SELECT id FROM t WHERE s LIKE '%" + pattern + "%' ORDER BY id")
                        .noLeakCheck()
                        .returns(expected.toString());
                assertQuery("SELECT id FROM t WHERE s NOT LIKE '%" + pattern + "%' ORDER BY id")
                        .noLeakCheck()
                        .returns(expectedNotLike.toString());
            }
        });
    }

    private static String[] buildSwarTestRows(String[] patterns) {
        final java.util.ArrayList<String> list = new java.util.ArrayList<>();
        list.add(null);
        list.add("");

        // Every length 1..25 with plain filler and with embedded matches at every valid offset.
        for (int len = 1; len <= 25; len++) {
            list.add("a".repeat(len));
        }

        // Exact matches at every offset across short (<8), exact 8, overlapping tail (9..15), and multi-word (16..26) strings.
        final String[] corePatterns = {"z", "ez", "ze", ".g.", ".google.", "eeeeeeez", "zeeeeeee", "eeezeeee", "Google", "ДG", "Янд", "\uD83D\uDE80", "error", "abcdefghi"};
        for (String pat : corePatterns) {
            list.add(pat);
            for (int totalLen : new int[]{pat.length(), 7, 8, 9, 10, 13, 14, 15, 16, 17, 23, 24}) {
                if (totalLen < pat.length()) {
                    continue;
                }
                final int maxStart = totalLen - pat.length();
                for (int start = 0; start <= maxStart; start++) {
                    list.add("a".repeat(start) + pat + "b".repeat(maxStart - start));
                }
            }
            // Decoys: each proper prefix and suffix of the pattern, cut at a code point boundary, right before it.
            // A prefix repeats the pattern's first bytes 1..7 bytes ahead of the match and a suffix its last ones,
            // so for nearly every choice of anchor byte a failing anchor candidate precedes the matching one in the
            // same 8-byte scan block. Leading filler 0..7 covers every block offset; trailing filler 8 keeps the
            // pair in the main loop, no trailing filler moves it into the tail window or, under 8 bytes, the
            // short-string scan.
            for (int cut = Character.charCount(pat.codePointAt(0)); cut < pat.length(); cut += Character.charCount(pat.codePointAt(cut))) {
                for (String decoy : new String[]{pat.substring(0, cut), pat.substring(cut)}) {
                    for (int lead = 0; lead < 8; lead++) {
                        list.add("a".repeat(lead) + decoy + pat);
                        list.add("a".repeat(lead) + decoy + pat + "b".repeat(8));
                    }
                }
            }
        }

        // Near-misses: anchor byte placed at invalid boundary positions (< anchorIdx or > size - patternSize + anchorIdx),
        // partial prefix/suffix matches, and byte value (anchor ^ 0x01) adjacent to anchor (SwarUtils.markZeroBytes false positive).
        list.add("zeeeee");                      // shorter than "zeeeeeee"
        list.add("zeeeeee");                     // 7 chars, 1 short of 8
        list.add("eeeeeee");                     // missing 'z' at end
        list.add("zaaaaaaaa");                   // 'z' at pos 0 (< anchorIdx=7 for "eeeeeeez")
        list.add("aaaaaaaaz");                   // 'z' at pos 8 for "zeeeeeee" (past maxAnchorPos)
        list.add("aaaaaaaze");                   // partial "zeeeeeee" at tail
        list.add("aaaaaaeeezeee");               // 1 byte short of "eeezeeee" at tail
        list.add("aaaaaaa.googl.");              // 1 byte mismatch inside ".google."
        list.add(".google");                     // 7B prefix of ".google."
        list.add("google.");                     // 7B suffix of ".google."
        list.add("aaaaaaaa{zaaaaaaa");           // '{' (0x7B = 'z' ^ 0x01) next to 'z' triggers SWAR 0x01 false positive
        list.add("aaaaaaaz{aaaaaaaa");           // '{' after 'z' triggers SWAR 0x01 false positive in higher lane
        list.add("aaaaaaa{aaaaaaa");             // '{' alone (no 'z')
        list.add("aaaaaaaaG");                   // 'G' at very end (invalid for "Google", valid for "ДG" only if preceded by Д)
        list.add("aaaaaaДaG");                   // 'Д' separated from 'G'
        list.add("ДДДДДДДДД");                   // pure Cyrillic without 'G' or "Янд"
        list.add("ДДДДДДДДДG");                  // Cyrillic prefix + "ДG" at the very end
        list.add("ЯнЯнЯнЯнЯн");                  // repeated 2-char prefix of "Янд" without 'д'

        // Real text where a pattern byte recurs before the match in the same 8-byte scan block: in the main
        // loop ("server error", "http://images.google.com/") and in the tail window ("err error", "https://img.google.com").
        list.add("server error");
        list.add("err error");
        list.add("http://images.google.com/");
        list.add("https://img.google.com");

        // A one-code-point pattern has no decoy cut. U+1F600 (F0 9F 98 80) shares the lead byte and two continuation
        // bytes with the rocket (F0 9F 9A 80), so it puts a failing candidate before the match: in the tail window
        // (8 and 9 bytes) and in the main loop (16 bytes).
        list.add("\uD83D\uDE00\uD83D\uDE80");
        list.add("a\uD83D\uDE00\uD83D\uDE80");
        list.add("\uD83D\uDE00\uD83D\uDE80bbbbbbbb");

        return list.toArray(new String[0]);
    }

    @Test
    public void testSimpleLikeNonAscii() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x ( s varchar ) ");
            execute("insert into x values ( 'ф' ), ( 'фф' ), ( null ) ");

            assertLike("s\nф\n", "select * from x where s like 'ф'");
            assertLike("s\nф\n", "select * from x where s like '_'");
            assertLike("s\nф\nфф\n", "select * from x where s like '%'");
            assertLike("s\nф\nфф\n", "select * from x where s like 'ф%'");
            assertLike("s\nф\nфф\n", "select * from x where s like '%ф'");
            assertLike("s\nф\nфф\n", "select * from x where s like '%ф%'");
            assertLike("s\n", "select * from x where s like 'ы%'");
            assertLike("s\n", "select * from x where s like '%ы'");
        });
    }

    @Test
    public void testSimplePatternLike() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x ( s varchar ) ");
            execute("insert into x values ( 'v' ), ( 'vv' ), ( null ) ");

            assertLike("s\nv\n", "select * from x where s like 'v'");
            assertLike("s\nv\n", "select * from x where s like '_'");
            assertLike("s\nv\nvv\n", "select * from x where s like '%'");
            assertLike("s\nv\nvv\n", "select * from x where s like 'v%'");
            assertLike("s\nv\nvv\n", "select * from x where s like '%v'");
            assertLike("s\nv\nvv\n", "select * from x where s like '%v%'");
            assertLike("s\n", "select * from x where s like 'w%'");
            assertLike("s\n", "select * from x where s like '%w'");
            assertLike("s\nv\nvv\n", "select * from x where s like '%%'");
            assertLike("s\n", "select * from x where s like '%\\%'");
            assertLike("s\n", "select * from x where s like '\\_'");
        });
    }

    private static void assertContainsFilterClass(String expectedClassName, String pattern) throws SqlException {
        try (RecordCursorFactory factory = select("SELECT id FROM t WHERE s LIKE '%" + pattern + "%'")) {
            Assert.assertEquals(pattern, expectedClassName, findFilter(factory).getClass().getName());
        }
    }

    private static void assertSwarAnchorByte(byte expectedAnchorByte, String pattern) throws SqlException {
        try (RecordCursorFactory factory = select("SELECT id FROM t WHERE s LIKE '%" + pattern + "%'")) {
            final Function filter = findFilter(factory);
            if (filter instanceof AbstractLikeVarcharFunctionFactory.ConstContainsSwarVarcharFunction swarScan) {
                Assert.assertEquals(pattern, expectedAnchorByte, swarScan.getAnchorByte());
            } else {
                Assert.fail(pattern + ": expected the SWAR scan, got " + filter.getClass().getName());
            }
        }
    }

    private static Function findFilter(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            final Function filter = f.getFilter();
            if (filter != null) {
                return filter;
            }
        }
        Assert.fail("no filter in the factory tree under " + factory.getClass().getSimpleName());
        return null;
    }

    private void assertLike(String expected, String query) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .returns(expected);
        assertQuery(query.replace("like", "ilike"))
                .noLeakCheck()
                .returns(expected);
    }
}
