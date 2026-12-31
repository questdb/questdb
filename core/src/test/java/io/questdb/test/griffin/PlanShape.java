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

package io.questdb.test.griffin;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;

import java.util.function.Predicate;

/**
 * Renders the factory tree of a physical plan as "Node > Node > ...", keeping every node line
 * (factory, algorithm, scan) and dropping attribute lines such as "filter:" or "intervals:".
 */
final class PlanShape {
    private PlanShape() {
    }

    static void assertSameRows(CairoEngine engine, SqlExecutionContext context, String sql) throws Exception {
        final StringSink firstPass = new StringSink();
        final StringSink secondPass = new StringSink();
        try (
                RecordCursorFactory factory = engine.select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            CursorPrinter.println(cursor, factory.getMetadata(), firstPass);
            cursor.toTop();
            CursorPrinter.println(cursor, factory.getMetadata(), secondPass);
        }
        TestUtils.assertEquals(sql, firstPass, secondPass);
    }

    static <T extends LogicalPlan> void assertPlanned(CairoEngine engine, SqlExecutionContext context, String sql, Class<T> type, PlanAssertion<T> assertion) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignore = compiler.compile(sql, context).getRecordCursorFactory()
        ) {
            final T found = find(compiler.getPlanForTesting(), type);
            Assert.assertNotNull(found);
            assertion.check(found);
        }
    }

    /**
     * The names of the columns of its own input that {@code step} puts out.
     */
    static String columnNames(JoinInput step) {
        final OutputSchema output = step.getOutput();
        final ObjList<CharSequence> names = new ObjList<>();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (step.getInput().getOutput().getColumnIndexById(output.getColumnId(i)) >= 0) {
                names.add(output.getColumnName(i));
            }
        }
        return names.toString();
    }

    static <T extends LogicalPlan> T find(LogicalPlan plan, Class<T> type) {
        return find(plan, type, ignore -> true);
    }

    static <T extends LogicalPlan> T find(LogicalPlan plan, Class<T> type, Predicate<T> filter) {
        if (type.isInstance(plan) && filter.test(type.cast(plan))) {
            return type.cast(plan);
        }
        if (plan instanceof JoinPlan join) {
            for (int i = 0, n = join.getOrderedInputs().size(); i < n; i++) {
                final LogicalPlan input = join.getOrderedInputs().getQuick(i).getInput();
                final T found = input == null ? null : find(input, type, filter);
                if (found != null) {
                    return found;
                }
            }
            return null;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final T found = find(plan.inputAt(i), type, filter);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    static String of(RecordCursorFactory factory, SqlExecutionContext context) {
        final TextPlanSink sink = new TextPlanSink();
        sink.of(factory, context);
        final StringBuilder shape = new StringBuilder();
        for (int i = 1, n = sink.getLineCount(); i <= n; i++) {
            final String line = sink.getLine(i).toString().trim();
            if (line.isEmpty() || isAttribute(line)) {
                continue;
            }
            if (!shape.isEmpty()) {
                shape.append(" > ");
            }
            shape.append(line);
        }
        return shape.toString();
    }

    private static boolean isAttribute(String line) {
        if (!Character.isLowerCase(line.charAt(0))) {
            return false;
        }
        for (int i = 1, n = line.length(); i < n; i++) {
            final char c = line.charAt(i);
            if (c == ':') {
                return true;
            }
            if (!Character.isLetter(c) && c != '_' && c != ' ') {
                return false;
            }
        }
        return false;
    }

    @FunctionalInterface
    interface PlanAssertion<T> {
        void check(T plan);
    }
}
