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

package io.questdb.test.griffin.model;

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TickCalendarServiceFactory;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.LongList;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractTest;
import io.questdb.test.cairo.TestTickCalendarService;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

public class TickExprParanoiaTest extends AbstractTest {

    @Test
    public void testTickExprParanoiaEnabledInsideJUnit() throws Exception {
        Assert.assertTrue(ParanoiaState.TICK_EXPR_PARANOIA_MODE);

        final FactoryProvider factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        final CairoConfiguration configuration = new DefaultCairoConfiguration(temp.newFolder().getAbsolutePath()) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return factoryProvider;
            }
        };
        final long now = MicrosFormatUtils.parseTimestamp("2025-01-02T15:00:00.000000Z");
        final LongList out = new LongList();
        final StringSink sink = new StringSink();

        final long compileBefore = IntervalUtils.getCompileTickExprCallCountForTesting();
        final long staticBefore = IntervalUtils.getStaticElementCompileCallCountForTesting();
        final long evalBefore = CompiledTickExpression.getEvaluateCallCountForTesting();
        final long valBefore = CompiledTickExpression.getValidateCallCountForTesting();
        final String calExpr = "[$today,2025-01-03,2025-01-06]#XNYS;1h";
        final CompiledTickExpression compiled = IntervalUtils.compileTickExpr(
                MicrosTimestampDriver.INSTANCE,
                configuration,
                calExpr,
                0,
                calExpr.length(),
                0
        );
        compiled.validate(now, out);
        Assert.assertEquals(1L, IntervalUtils.getCompileTickExprCallCountForTesting() - compileBefore);
        Assert.assertEquals(2L, IntervalUtils.getStaticElementCompileCallCountForTesting() - staticBefore);
        Assert.assertEquals(1L, CompiledTickExpression.getValidateCallCountForTesting() - valBefore);
        Assert.assertEquals(1L, CompiledTickExpression.getEvaluateCallCountForTesting() - evalBefore);

        final long durBefore = IntervalUtils.getDurationValidateCallCountForTesting();
        out.clear();
        sink.clear();
        IntervalUtils.parseTickExpr(MicrosTimestampDriver.INSTANCE, configuration, "$today#XNYS;1h", 0, 14, 0, out, sink, now);
        Assert.assertEquals(1L, IntervalUtils.getDurationValidateCallCountForTesting() - durBefore);

        final long tsBefore = IntervalUtils.getTimeSuffixValidateCallCountForTesting();
        out.clear();
        sink.clear();
        final String timeExpr = "[2025-01-02T09:00]T10:00";
        IntervalUtils.parseTickExpr(MicrosTimestampDriver.INSTANCE, configuration, timeExpr, 0, timeExpr.length(), 0, out, sink, now);
        Assert.assertEquals(1L, IntervalUtils.getTimeSuffixValidateCallCountForTesting() - tsBefore);
    }

    @Test
    public void testTickExprParanoiaOffOutsideJUnit() throws Exception {
        // The server runs with -ea (questdb.sh, docker-entrypoint.sh, systemd.service), so an
        // assert cannot keep tick expression test counters and O(N) checks out of production.
        // A JVM started with -ea and no test framework on the stack must find the mode off and
        // leave every test-only counter at zero.
        File javaExecutable = new File(new File(System.getProperty("java.home"), "bin"), "java");
        if (!javaExecutable.exists()) {
            javaExecutable = new File(javaExecutable.getPath() + ".exe");
        }
        final String classPath = Paths.get(
                TickExprParanoiaMain.class.getProtectionDomain().getCodeSource().getLocation().toURI()
        ) + File.pathSeparator + Paths.get(
                IntervalUtils.class.getProtectionDomain().getCodeSource().getLocation().toURI()
        );
        final File dbRoot = temp.newFolder();
        final File resultFile = temp.newFile();
        final File outFile = temp.newFile();
        final File errFile = temp.newFile();
        final Process process = new ProcessBuilder(
                javaExecutable.getAbsolutePath(),
                "-ea",
                "--sun-misc-unsafe-memory-access=allow",
                "--enable-native-access=ALL-UNNAMED",
                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.time.zone=ALL-UNNAMED",
                "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
                "-cp",
                classPath,
                TickExprParanoiaMain.class.getName(),
                dbRoot.getAbsolutePath(),
                resultFile.getAbsolutePath()
        ).redirectOutput(outFile).redirectError(errFile).start();
        try {
            process.getOutputStream().close();
            if (!process.waitFor(30, TimeUnit.SECONDS)) {
                Assert.fail("process timed out:\n" + Files.readString(errFile.toPath(), StandardCharsets.UTF_8));
            }
            final String err = Files.readString(errFile.toPath(), StandardCharsets.UTF_8);
            Assert.assertEquals(err, 0, process.exitValue());
            Assert.assertEquals(
                    err,
                    "TICK_EXPR_PARANOIA_MODE=false" + System.lineSeparator(),
                    Files.readString(resultFile.toPath(), StandardCharsets.UTF_8)
            );
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly().onExit().join();
            }
        }
    }
}
