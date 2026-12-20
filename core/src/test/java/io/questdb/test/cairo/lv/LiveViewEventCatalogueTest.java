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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.lv.LiveViewEvent;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Keeps {@link LiveViewEvent} in step with the code that logs: a live view line that bypasses its
 * event is one a {@link LiveViewEventRecorder} cannot see, and an event no code logs any more is
 * one an assertion that it was not logged passes on without checking anything. Reads the main
 * sources, from the core module the build runs the tests in.
 */
public class LiveViewEventCatalogueTest {
    // A logger's level method, which begins a line without an event.
    private static final Pattern BARE_LEVEL_METHOD = Pattern.compile(
            "\\bLOG\\s*\\.\\s*(info|error|critical|advisory|debug|infoW|errorW|debugW|advisoryW|xinfo|xerror|xcritical|xadvisory|xdebug|xInfoW|xErrorW|xDebugW)\\s*\\(\\s*\\)"
    );
    private static final Path LIVE_VIEW_SOURCES = Paths.get("src", "main", "java", "io", "questdb", "cairo", "lv");
    private static final Path MAIN_SOURCES = Paths.get("src", "main", "java");

    @Test
    public void testEveryEventHasALogSite() throws IOException {
        final Pattern reference = Pattern.compile("\\bLiveViewEvent\\s*\\.\\s*(\\w+)");
        final Set<String> referenced = new HashSet<>();
        for (Path source : javaSources(MAIN_SOURCES)) {
            final String text = Files.readString(source);
            if (text.contains("LiveViewEvent") && !source.getFileName().toString().equals("LiveViewEvent.java")) {
                final Matcher matcher = reference.matcher(withoutComments(text));
                while (matcher.find()) {
                    referenced.add(matcher.group(1));
                }
            }
        }
        final List<String> unlogged = new ArrayList<>();
        for (LiveViewEvent event : LiveViewEvent.values()) {
            if (!referenced.contains(event.name())) {
                unlogged.add(event.name());
            }
        }
        Assert.assertEquals("events no code logs", "[]", unlogged.toString());
    }

    @Test
    public void testLinesNamingALiveViewGoThroughAnEvent() throws IOException {
        final Pattern bareLiveViewLine = Pattern.compile(BARE_LEVEL_METHOD.pattern() + "\\s*\\.\\s*\\$\\(\\s*\"[^\"]*live view");
        final List<String> bare = new ArrayList<>();
        for (Path source : javaSources(MAIN_SOURCES)) {
            final String text = Files.readString(source);
            if (!text.contains("live view")) {
                continue;
            }
            final Matcher matcher = bareLiveViewLine.matcher(withoutComments(text));
            while (matcher.find()) {
                bare.add(source.getFileName() + ": " + matcher.group());
            }
        }
        Assert.assertEquals("live view lines logged without an event", "[]", bare.toString());
    }

    @Test
    public void testLiveViewCodeLogsThroughEvents() throws IOException {
        final List<String> bare = new ArrayList<>();
        final List<Path> sources = javaSources(LIVE_VIEW_SOURCES);
        Assert.assertTrue("the live view sources must be readable from " + LIVE_VIEW_SOURCES.toAbsolutePath(), sources.size() > 100);
        for (Path source : sources) {
            final Matcher matcher = BARE_LEVEL_METHOD.matcher(withoutComments(Files.readString(source)));
            while (matcher.find()) {
                bare.add(source.getFileName() + ": " + matcher.group());
            }
        }
        Assert.assertEquals("live view code logging without an event", "[]", bare.toString());
    }

    private static List<Path> javaSources(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            return paths.filter(path -> path.toString().endsWith(".java")).sorted().toList();
        }
    }

    // Drops block and line comments, which name events and level methods in their prose, and keeps
    // string literals, which a line comment's start can sit in.
    private static String withoutComments(String source) {
        final StringBuilder code = new StringBuilder(source.length());
        int i = 0;
        final int n = source.length();
        while (i < n) {
            final char c = source.charAt(i);
            if (c == '"') {
                final int end = endOfStringLiteral(source, i);
                code.append(source, i, end);
                i = end;
            } else if (c == '\'' && i + 2 < n) {
                final int end = source.indexOf('\'', source.charAt(i + 1) == '\\' ? i + 3 : i + 2) + 1;
                code.append(source, i, end);
                i = end;
            } else if (source.startsWith("//", i)) {
                final int end = source.indexOf('\n', i);
                i = end < 0 ? n : end;
            } else if (source.startsWith("/*", i)) {
                final int end = source.indexOf("*/", i + 2);
                i = end < 0 ? n : end + 2;
            } else {
                code.append(c);
                i++;
            }
        }
        return code.toString();
    }

    private static int endOfStringLiteral(String source, int start) {
        if (source.startsWith("\"\"\"", start)) {
            return source.indexOf("\"\"\"", start + 3) + 3;
        }
        int i = start + 1;
        while (source.charAt(i) != '"') {
            i += source.charAt(i) == '\\' ? 2 : 1;
        }
        return i + 1;
    }
}
