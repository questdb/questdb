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

package io.questdb.test.cairo.lv;

import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Every live view log line writes user text through {@code LogRecord.$safe(CharSequence)}, which
 * writes UTF-8: the names users choose for views, base tables and columns, and the messages that
 * can carry them, such as {@code table does not exist [table=...]}. {@code $(CharSequence)} writes
 * only the low byte of each char, for the ASCII literals that make up most of a line, so a name
 * that is not ASCII came out garbled, or as bytes that are not UTF-8. {@link LiveViewLogNameTest}
 * reads such lines off the real log; this scan covers every line, most of which only a fault
 * reaches.
 * <p>
 * User text is the sole argument of a {@code $} or {@code $safe} call that names a view, table or
 * column name, a column, or a message: {@code viewName}, {@code getViewName()},
 * {@code getTableName()}, {@code getColumnName(i)}, {@code brokenColumn},
 * {@code getFlyweightMessage()}, {@code stateMsg}. The scan reads every source under
 * {@code io/questdb/cairo/lv}, and in every other main source each statement that names a
 * {@code LiveViewEvent}, comments and literals skipped.
 */
public class LiveViewLogNameSourceTest {
    private static final Pattern LOG_CALL = Pattern.compile("\\.\\s*\\$(safe)?\\s*\\(");
    private static final Pattern USER_TEXT = Pattern.compile(
            "(?i)\\b\\w*(?:(?:view|table|column)name|column|message|msg)\\b"
    );

    @Test
    public void testEveryLoggedNameIsWrittenAsUtf8() throws IOException {
        final Path sourceRoot = LiveViewNoGcSourceHygieneTest.findSourceRoot();
        final Path liveViewSources = sourceRoot.resolve("io/questdb/cairo/lv");
        final List<String> violations = new ArrayList<>();
        int safeCalls = 0;
        try (Stream<Path> files = Files.walk(sourceRoot)) {
            for (Path file : (Iterable<Path>) files.filter(path -> path.toString().endsWith(".java")).sorted()::iterator) {
                final boolean isLiveViewSource = file.startsWith(liveViewSources);
                final String source = Files.readString(file, StandardCharsets.UTF_8);
                if (isLiveViewSource || source.contains("LiveViewEvent")) {
                    safeCalls += findViolations(sourceRoot.relativize(file).toString(), source, isLiveViewSource, violations);
                }
            }
        }
        Assert.assertTrue(
                "live view user text logged a byte per char:" + System.lineSeparator()
                        + String.join(System.lineSeparator(), violations),
                violations.isEmpty()
        );
        Assert.assertTrue("the scan must find the live view lines that log user text [calls=" + safeCalls + ']', safeCalls > 200);
    }

    @Test
    public void testScannerAcceptsUserTextThroughSafeAndOtherArguments() {
        final List<String> violations = new ArrayList<>();
        // A call with more than one argument is no LogRecord.$(CharSequence): a $safe that writes
        // part of the text, or a SqlException that names a position.
        final int safeCalls = findViolations("C.java", """
                class C {
                    void log(TableToken tableToken, String viewName, String routeName, RecordMetadata metadata, int a, int position) throws SqlException {
                        LiveViewEvent.A.info(LOG).$("a [view=").$safe(viewName).$(", prefix=").$safe(viewName, 0, 2).I$();
                        LiveViewEvent.B.info(LOG).$("b [viewName=").$(tableToken).$(", route=").$(routeName).I$();
                        // LiveViewEvent.C.info(LOG).$("c [view=").$(viewName).I$();
                        LiveViewEvent.D.info(LOG).$("d [abstention=").$(LiveViewRebuildRestatementGuard.abstentionName(a))
                                .$(", columns=").$(metadata.getColumnCount()).I$();
                        if (position < 0) {
                            throw SqlException.$(position, viewName);
                        }
                        throw SqlException.$(op.getViewNamePosition(), "view name ").put(viewName);
                    }
                }
                """, true, violations);
        Assert.assertEquals(1, safeCalls);
        Assert.assertEquals(List.of(), violations);
    }

    @Test
    public void testScannerFlagsUserTextLoggedThroughDollar() {
        final List<String> violations = new ArrayList<>();
        final int safeCalls = findViolations("C.java", """
                class C {
                    void log(LiveViewInstance instance, TableToken baseToken, RecordMetadata metadata, String viewName, String brokenColumn, CairoException e, boolean isRetiring) {
                        LiveViewEvent.A.info(LOG).$("a [view=").$(viewName).I$();
                        LiveViewEvent.B.info(LOG).$("b [view=")
                                .$(instance.getDefinition().getViewName())
                                .$(", baseTable=").$(baseToken.getTableName()).I$();
                        LiveViewEvent.C.info(LOG).$("c [timestamp=").$(metadata.getColumnName(metadata.getTimestampIndex())).I$();
                        LiveViewEvent.D.info(LOG).$("d [view=").$(isRetiring ? viewName : "-").I$();
                        LiveViewEvent.E.info(LOG).$("e [column=").$(brokenColumn).I$();
                        LiveViewEvent.F.error(LOG).$("f [error=").$(e.getFlyweightMessage()).I$();
                    }
                }
                """, true, violations);
        Assert.assertEquals(0, safeCalls);
        Assert.assertEquals(
                List.of(
                        "C.java:3: $(viewName)",
                        "C.java:5: $(instance.getDefinition().getViewName())",
                        "C.java:6: $(baseToken.getTableName())",
                        "C.java:7: $(metadata.getColumnName(metadata.getTimestampIndex()))",
                        "C.java:8: $(isRetiring ? viewName : \"-\")",
                        "C.java:9: $(brokenColumn)",
                        "C.java:10: $(e.getFlyweightMessage())"
                ),
                violations
        );
    }

    @Test
    public void testScannerReadsOnlyLiveViewLinesOutsideTheLiveViewPackage() {
        final List<String> violations = new ArrayList<>();
        final int safeCalls = findViolations("C.java", """
                class C {
                    void log(String tableName, String viewName) {
                        LOG.info().$("t [table=").$(tableName).I$();
                        LiveViewEvent.X.info(LOG).$("v [view=").$(viewName).$(", table=").$safe(tableName).I$();
                        LOG.info().$("u [table=").$safe(tableName).I$();
                    }
                }
                """, false, violations);
        Assert.assertEquals(1, safeCalls);
        Assert.assertEquals(List.of("C.java:4: $(viewName)"), violations);
    }

    // The offset of the parenthesis that closes the one at open.
    private static int closing(String code, int open) {
        int depth = 0;
        for (int i = open, n = code.length(); i < n; i++) {
            final char c = code.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')' && --depth == 0) {
                return i;
            }
        }
        throw new AssertionError("unbalanced ( at offset " + open);
    }

    // Adds each call in source, the file at fileName, that logs user text through $() to violations,
    // and returns how many calls log user text through $safe(). A live view source has every call
    // read, any other source only the calls in a statement that names a LiveViewEvent.
    private static int findViolations(String fileName, String source, boolean isLiveViewSource, List<String> violations) {
        // Kept line for line, so an offset into code is one into source.
        final String code = LiveViewNoGcSourceHygieneTest.stripCommentsAndLiterals(source);
        int safeCalls = 0;
        if (isLiveViewSource) {
            safeCalls += findViolations(fileName, source, code, 0, code.length(), violations);
        } else {
            final Matcher event = Pattern.compile("\\bLiveViewEvent\\b").matcher(code);
            int statementEnd = 0;
            while (event.find()) {
                if (event.start() < statementEnd) {
                    continue;
                }
                final int statementStart = statementBoundary(code, event.start(), -1) + 1;
                statementEnd = statementBoundary(code, event.end(), 1);
                safeCalls += findViolations(fileName, source, code, statementStart, statementEnd, violations);
            }
        }
        return safeCalls;
    }

    private static int findViolations(String fileName, String source, String code, int lo, int hi, List<String> violations) {
        int safeCalls = 0;
        final Matcher call = LOG_CALL.matcher(code).region(lo, hi);
        while (call.find()) {
            final int open = call.end() - 1;
            final int close = closing(code, open);
            final String argument = code.substring(open + 1, close);
            if (isSoleArgument(argument) && USER_TEXT.matcher(argument).find()) {
                if (call.group(1) != null) {
                    safeCalls++;
                } else {
                    violations.add(fileName + ':' + lineOf(code, call.start()) + ": $(" + singleLine(source.substring(open + 1, close)) + ')');
                }
            }
        }
        return safeCalls;
    }

    // Whether argument, a call's argument list, holds one argument: no comma outside a nested call.
    private static boolean isSoleArgument(String argument) {
        if (argument.isBlank()) {
            return false;
        }
        int depth = 0;
        for (int i = 0, n = argument.length(); i < n; i++) {
            final char c = argument.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                return false;
            }
        }
        return true;
    }

    private static int lineOf(String code, int offset) {
        int line = 1;
        for (int i = 0; i < offset; i++) {
            if (code.charAt(i) == '\n') {
                line++;
            }
        }
        return line;
    }

    // The text with each run of whitespace made one space, and trimmed.
    private static String singleLine(String text) {
        return text.trim().replaceAll("\\s+", " ");
    }

    // The offset of the nearest ';', '{' or '}' from offset on, in direction step, or the code's
    // edge past the last one.
    private static int statementBoundary(String code, int offset, int step) {
        for (int i = offset; i >= 0 && i < code.length(); i += step) {
            final char c = code.charAt(i);
            if (c == ';' || c == '{' || c == '}') {
                return i;
            }
        }
        return step < 0 ? -1 : code.length();
    }
}
