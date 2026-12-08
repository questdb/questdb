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
import io.questdb.test.cairo.TestTickCalendarService;
import org.jetbrains.annotations.NotNull;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Verifies {@link ParanoiaState#TICK_EXPR_PARANOIA_MODE} stays off and all tick expression
 * test-only counters remain zero in a JVM running with {@code -ea} and no test framework on the
 * stack, matching the production server.
 * {@link TickExprParanoiaTest#testTickExprParanoiaOffOutsideJUnit()} runs this class in its own JVM.
 */
public final class TickExprParanoiaMain {

    private TickExprParanoiaMain() {
    }

    public static void main(String[] args) throws Exception {
        boolean isAssertionsEnabled = false;
        assert (isAssertionsEnabled = true);
        if (!isAssertionsEnabled) {
            throw new AssertionError("expected -ea to be enabled");
        }
        if (ParanoiaState.TICK_EXPR_PARANOIA_MODE) {
            throw new AssertionError("expected TICK_EXPR_PARANOIA_MODE=false outside JUnit");
        }

        final FactoryProvider factoryProvider = new DefaultFactoryProvider() {
            @Override
            public @NotNull TickCalendarServiceFactory getTickCalendarServiceFactory() {
                return () -> TestTickCalendarService.INSTANCE;
            }
        };
        final CairoConfiguration configuration = new DefaultCairoConfiguration(args[0]) {
            @Override
            public @NotNull FactoryProvider getFactoryProvider() {
                return factoryProvider;
            }
        };
        final long now = MicrosFormatUtils.parseTimestamp("2025-01-02T15:00:00.000000Z");
        final LongList out = new LongList();
        final StringSink sink = new StringSink();

        // 1. Static elements + calendar + duration compile, validate, and evaluate
        final String calExpr = "[$today,2025-01-03,2025-01-06]#XNYS;1h";
        final CompiledTickExpression compiledCal = IntervalUtils.compileTickExpr(
                MicrosTimestampDriver.INSTANCE,
                configuration,
                calExpr,
                0,
                calExpr.length(),
                0
        );
        out.clear();
        compiledCal.validate(now, out);
        if (out.size() == 0) {
            throw new AssertionError("expected non-empty calendar intervals");
        }
        out.clear();
        compiledCal.evaluate(out, now);
        if (out.size() == 0) {
            throw new AssertionError("expected non-empty evaluated calendar intervals");
        }

        // 2. Multi-batch date range evaluate with time override and duration
        final String rangeExpr = "$today..$today+400dT09:30;1h";
        final CompiledTickExpression compiledRange = IntervalUtils.compileTickExpr(
                MicrosTimestampDriver.INSTANCE,
                configuration,
                rangeExpr,
                0,
                rangeExpr.length(),
                0
        );
        out.clear();
        compiledRange.evaluate(out, now);
        if (out.size() != 401 * 2) {
            throw new AssertionError("unexpected range interval count: " + (out.size() / 2));
        }

        // 2b. Multi-slot day-filtered date range crossing mergeThreshold
        final String dayFilteredExpr = "[$today..$today+2000d]T[09:30,14:30]#Sat;1h";
        final CompiledTickExpression compiledDayFiltered = IntervalUtils.compileTickExpr(
                MicrosTimestampDriver.INSTANCE,
                configuration,
                dayFilteredExpr,
                0,
                dayFilteredExpr.length(),
                0
        );
        out.clear();
        compiledDayFiltered.evaluate(out, now);
        if (out.size() == 0) {
            throw new AssertionError("expected non-empty day-filtered intervals");
        }

        // 3. Per-row parse paths: validateDuration, validateTimeSuffix, date-var range, bracket union
        final String[] parseExprs = {
                "$today#XNYS;1h",
                "[2025-01-02T09:00]T10:00",
                "$today..$today+300dT09:30;1h",
                "2025-01-[01..31]T09:30;1h",
                "$today..$today+30dT09:30@America/New_York;1h",
                "[$today..$today+200d]T[10:00,09:00]#Tue;1m",
                "2025-01-01T[00:00;1s,00:00;24h,12:00;1s;2s;1025]"
        };
        for (String expr : parseExprs) {
            out.clear();
            sink.clear();
            IntervalUtils.parseTickExpr(
                    MicrosTimestampDriver.INSTANCE,
                    configuration,
                    expr,
                    0,
                    expr.length(),
                    0,
                    out,
                    sink,
                    now
            );
            if (out.size() == 0) {
                throw new AssertionError("expected intervals for: " + expr);
            }
        }

        assertZero("compileStaticMergeIntervalCount", IntervalUtils.getCompileStaticMergeIntervalCountForTesting());
        assertZero("compileTickExprCallCount", IntervalUtils.getCompileTickExprCallCountForTesting());
        assertZero("dateVarRangeMergeIntervalCount", IntervalUtils.getDateVarRangeMergeIntervalCountForTesting());
        assertZero("droppedMergeIntervalCount", IntervalUtils.getDroppedMergeIntervalCountForTesting());
        assertZero("durationValidateCallCount", IntervalUtils.getDurationValidateCallCountForTesting());
        assertZero("finalMergeSortedIntervalCount", IntervalUtils.getFinalMergeSortedIntervalCountForTesting());
        assertZero("repeatCapScanIterationCount", IntervalUtils.getRepeatCapScanIterationCountForTesting());
        assertZero("staticElementCompileCallCount", IntervalUtils.getStaticElementCompileCallCountForTesting());
        assertZero("staticOwnExtentMergeIntervalCount", IntervalUtils.getStaticOwnExtentMergeIntervalCountForTesting());
        assertZero("timeSuffixValidateCallCount", IntervalUtils.getTimeSuffixValidateCallCountForTesting());
        assertZero("unionRangeMergeIntervalCount", IntervalUtils.getUnionRangeMergeIntervalCountForTesting());
        assertZero("evaluateCallCount", CompiledTickExpression.getEvaluateCallCountForTesting());
        assertZero("validateCallCount", CompiledTickExpression.getValidateCallCountForTesting());
        assertZero("cal.calendarUnionIntervalCount", compiledCal.getCalendarUnionIntervalCountForTesting());
        assertZero("cal.finalUnionIntervalCount", compiledCal.getFinalUnionIntervalCountForTesting());
        assertZero("cal.rangeMergeIntervalCount", compiledCal.getRangeMergeIntervalCountForTesting());
        assertZero("cal.unsortedMergeCount", compiledCal.getUnsortedMergeCountForTesting());
        assertZero("range.calendarUnionIntervalCount", compiledRange.getCalendarUnionIntervalCountForTesting());
        assertZero("range.finalUnionIntervalCount", compiledRange.getFinalUnionIntervalCountForTesting());
        assertZero("range.rangeMergeIntervalCount", compiledRange.getRangeMergeIntervalCountForTesting());
        assertZero("range.unsortedMergeCount", compiledRange.getUnsortedMergeCountForTesting());
        assertZero("dayFiltered.rangeMergeIntervalCount", compiledDayFiltered.getRangeMergeIntervalCountForTesting());
        assertZero("dayFiltered.unsortedMergeCount", compiledDayFiltered.getUnsortedMergeCountForTesting());

        Files.writeString(
                Path.of(args[1]),
                "TICK_EXPR_PARANOIA_MODE=" + ParanoiaState.TICK_EXPR_PARANOIA_MODE + System.lineSeparator(),
                StandardCharsets.UTF_8
        );
    }

    private static void assertZero(String name, long actual) {
        if (actual != 0L) {
            throw new AssertionError("expected " + name + " == 0 outside JUnit, got " + actual);
        }
    }
}
