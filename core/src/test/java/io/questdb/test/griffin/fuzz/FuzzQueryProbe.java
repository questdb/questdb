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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Chars;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf16Sink;

import java.io.BufferedOutputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

public class FuzzQueryProbe {
    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        try (
                CairoEngine engine = new CairoEngine(new TestConfiguration(root.resolve("db").toString(), Boolean.parseBoolean(args[1])));
                var queries = Files.newBufferedReader(root.resolve("queries"));
                var results = new ObjectOutputStream(new BufferedOutputStream(Files.newOutputStream(root.resolve("results"))))
        ) {
            SqlExecutionContext context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE);
            for (String line; (line = queries.readLine()) != null; ) {
                String sql = new String(Base64.getDecoder().decode(line), StandardCharsets.UTF_8);
                results.writeObject(run(engine, context, sql));
                results.reset();
            }
            results.writeObject(null);
        }
    }

    static Result run(CairoEngine engine, SqlExecutionContext context, String sql) {
        return run(engine, context, sql, false);
    }

    static Result run(CairoEngine engine, SqlExecutionContext context, String sql, boolean fullFatJoins) {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            compiler.setFullFatJoins(fullFatJoins);
            try (RecordCursorFactory factory = CairoEngine.select(compiler, sql, context); RecordCursor cursor = factory.getCursor(context)) {
                RecordMetadata metadata = factory.getMetadata();
                int columns = metadata.getColumnCount();
                StringSink schema = new StringSink();
                schema.put(metadata.getTimestampIndex());
                boolean[] fp = new boolean[columns];
                for (int i = 0; i < columns; i++) {
                    int type = metadata.getColumnType(i);
                    schema.put(' ').putQuoted(metadata.getColumnName(i)).put(':').put(type);
                    fp[i] = type == ColumnType.DOUBLE || type == ColumnType.FLOAT;
                }
                StringSink rows = new StringSink();
                int count = materialize(cursor, metadata, columns, rows);
                return new Result(schema.toString(), count, fp, rows.toString(), null);
            }
        } catch (SqlException | ImplicitCastException e) {
            return error(e);
        } catch (CairoException e) {
            if (isDecimalAggregationOverflow(e)) {
                return error(e);
            }
            throw e;
        }
    }

    public static int materialize(RecordCursor cursor, RecordMetadata metadata, int columns, StringSink rows) {
        return materialize(cursor, metadata, columns, (Utf16Sink) rows);
    }

    public static int materialize(RecordCursor cursor, RecordMetadata metadata, int columns, Utf16Sink rows) {
        return materialize(cursor, metadata, columns, rows, Long.MAX_VALUE);
    }

    public static int materialize(RecordCursor cursor, RecordMetadata metadata, int columns, StringSink rows, long limit) {
        return materialize(cursor, metadata, columns, (Utf16Sink) rows, limit);
    }

    public static int materialize(RecordCursor cursor, RecordMetadata metadata, int columns, Utf16Sink rows, long limit) {
        int count = 0;
        StringSink cell = new StringSink();
        Record record = cursor.getRecord();
        while (limit-- > 0 && cursor.hasNext()) {
            appendRow(record, metadata, columns, rows, cell);
            count++;
        }
        return count;
    }

    // Most rewinds return the first pass verbatim. Keep its prefix by reference until a row differs.
    static Rewind readRewind(RecordCursor cursor, RecordMetadata metadata, int columns, CharSequence firstPass) {
        final Record record = cursor.getRecord();
        final StringSink cell = new StringSink();
        final StringSink row = new StringSink();
        QueryRunner.QueryRows different = null;
        int matched = 0;
        int count = 0;
        while (cursor.hasNext()) {
            count++;
            if (different != null) {
                appendRow(record, metadata, columns, different, cell);
                continue;
            }
            row.clear();
            appendRow(record, metadata, columns, row, cell);
            if (row.length() <= firstPass.length() - matched
                    && Chars.equals(row, firstPass, matched, matched + row.length())) {
                matched += row.length();
            } else {
                different = new QueryRunner.QueryRows();
                different.put(firstPass, 0, matched);
                different.put(row);
            }
        }
        if (different == null && matched < firstPass.length()) {
            different = new QueryRunner.QueryRows();
            different.put(firstPass, 0, matched);
        }
        return new Rewind(count, different == null ? firstPass : different);
    }

    record Rewind(int count, CharSequence rows) {
    }

    /**
     * Appends one encoded row using caller-owned scratch for each column.
     */
    public static void appendRow(Record record, RecordMetadata metadata, int columns, StringSink rows, StringSink cell) {
        appendRow(record, metadata, columns, (Utf16Sink) rows, cell);
    }

    public static void appendRow(Record record, RecordMetadata metadata, int columns, Utf16Sink rows, StringSink cell) {
        for (int i = 0; i < columns; i++) {
            cell.clear();
            int type = ColumnType.tagOf(metadata.getColumnType(i));
            if ((type == ColumnType.STRING && record.getStrA(i) == null)
                    || (type == ColumnType.SYMBOL && record.getSymA(i) == null)
                    || (type == ColumnType.VARCHAR && record.getVarcharA(i) == null)) {
                rows.put("\\N");
            } else {
                CursorPrinter.printColumn(record, metadata, i, cell, false);
                appendCell(rows, cell);
            }
            rows.put('\t');
        }
        rows.put('\n');
    }

    private static Result error(Exception error) {
        return new Result("", 0, null, "", error.getClass().getSimpleName() + ": " + ((FlyweightMessageContainer) error).getFlyweightMessage());
    }

    static boolean isDecimalAggregationOverflow(Throwable t) {
        if (!(t instanceof CairoException ce)) {
            return false;
        }
        final CharSequence msg = ce.getFlyweightMessage();
        return Chars.contains(msg, "aggregation failed") && Chars.containsLowerCase(msg, "overflow");
    }

    static void appendCell(Utf16Sink rows, CharSequence cell) {
        for (int i = 0, n = cell.length(); i < n; i++) {
            char c = cell.charAt(i);
            switch (c) {
                case '\t' -> rows.put("\\t");
                case '\n' -> rows.put("\\n");
                case '\r' -> rows.put("\\r");
                case '\\' -> rows.put("\\\\");
                default -> rows.put(c);
            }
        }
    }

    static final class TestConfiguration extends DefaultCairoConfiguration {
        private final boolean expressionAliases;

        TestConfiguration(String root, boolean expressionAliases) {
            super(root);
            this.expressionAliases = expressionAliases;
        }

        @Override
        public boolean isColumnAliasExpressionEnabled() {
            return expressionAliases;
        }
    }

    record Result(String schema, int count, boolean[] fp, String rows, String error) implements Serializable {
    }
}
