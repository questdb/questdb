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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanLines;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Renders a batch plan as RFC-8259 JSON for {@code EXPLAIN (FORMAT JSON)} and
 * {@code EXPLAIN (ANALYZE, FORMAT JSON)}. Emits a single-element JSON array whose
 * object holds the {@code Plan} tree and, when applicable, summary metrics
 * ({@code cpuTimeNs}, {@code cpuTime}, {@code wallTimeNs}, {@code wallTime},
 * {@code peakMemoryBytes}, {@code peakMemory}) and {@code notes}.
 */
public final class BatchJsonExplain implements PlanLines {
    private static final ObjList<String> EMPTY_NOTES = new ObjList<>(0);
    // reusable scratch lists for grouping details/predicates without duplicate JSON keys
    private final IntList entryNext = new IntList();
    private final ObjList<String> groupKeys = new ObjList<>();
    private final IntList groupHeads = new IntList();
    private final IntList groupTails = new IntList();
    private final IntList segmentIds = new IntList();
    private final StringSink sink = new StringSink();
    private final ObjList<String> statementNotes;
    private final StringSink scratch = new StringSink();
    private boolean isParallel;
    private int nextNodeId;
    private int segmentCount;

    public BatchJsonExplain() {
        this(EMPTY_NOTES);
    }

    public BatchJsonExplain(ObjList<String> statementNotes) {
        this.statementNotes = statementNotes;
    }

    @Override
    public CharSequence getLine(int idx) {
        return sink;
    }

    @Override
    public int getLineCount() {
        return 1;
    }

    @Override
    public int getLineLength(int idx) {
        return sink.length();
    }

    @Override
    public void of(RecordCursorFactory factory, SqlExecutionContext executionContext) {
        final BatchRecordCursorFactory batch = (BatchRecordCursorFactory) factory;
        render(batch.getExplainRoot(), batch.getNotes());
    }

    public void render(ExplainNode root, ObjList<String> planNotes) {
        sink.clear();
        segmentIds.clear();
        isParallel = false;
        segmentCount = 1;
        collectSegments(root, 0);
        final boolean hasSegments = isParallel && segmentCount > 1;
        nextNodeId = 0;

        sink.put("[\n");
        sink.put("  {\n");
        sink.put("    \"Plan\": ");
        writeNode(root, 2, hasSegments);

        if (root.getTotalNanos() >= 0) {
            final long cpuNanos = root.getCpuNanos() >= 0 ? root.getCpuNanos() : root.getTotalNanos();
            final long wallNanos = root.getTotalNanos();
            writeLongField(2, "cpuTimeNs", cpuNanos, true);
            scratch.clear();
            BatchExplain.formatTime(cpuNanos, scratch);
            writeStringField(2, "cpuTime", scratch, true);
            writeLongField(2, "wallTimeNs", wallNanos, true);
            scratch.clear();
            BatchExplain.formatTime(wallNanos, scratch);
            writeStringField(2, "wallTime", scratch, true);
            final long peakMem = root.getPeakMemoryBytes();
            if (peakMem >= 0) {
                writeLongField(2, "peakMemoryBytes", peakMem, true);
                scratch.clear();
                BatchExplain.formatBytes(peakMem, scratch);
                writeStringField(2, "peakMemory", scratch, true);
            }
            final long[] execMetrics = root.getExecutionMetrics();
            if (execMetrics != null) {
                final PlanAnalysis.Metric[] all = PlanAnalysis.Metric.VALUES;
                for (int i = 0; i < all.length; i++) {
                    final String key = all[i].getJsonKey();
                    if (key != null && execMetrics[i] > 0) {
                        writeLongField(2, key, execMetrics[i], true);
                    }
                }
            }
        }

        final int totalNotes = planNotes.size() + statementNotes.size();
        if (totalNotes > 0) {
            sink.put(",\n");
            indent(2);
            sink.put("\"notes\": [\n");
            int written = 0;
            for (int i = 0, n = planNotes.size(); i < n; i++) {
                if (written++ > 0) {
                    sink.put(",\n");
                }
                indent(3);
                putJsonString(planNotes.getQuick(i), sink);
            }
            for (int i = 0, n = statementNotes.size(); i < n; i++) {
                if (written++ > 0) {
                    sink.put(",\n");
                }
                indent(3);
                putJsonString(statementNotes.getQuick(i), sink);
            }
            sink.put('\n');
            indent(2);
            sink.put(']');
        }

        sink.put("\n  }\n]");
    }

    private static void putJsonString(@Nullable CharSequence value, CharSink<?> out) {
        if (value == null) {
            out.put("null");
            return;
        }
        out.put('"');
        for (int i = 0, n = value.length(); i < n; i++) {
            final char c = value.charAt(i);
            switch (c) {
                case '"' -> out.put("\\\"");
                case '\\' -> out.put("\\\\");
                case '\b' -> out.put("\\b");
                case '\f' -> out.put("\\f");
                case '\n' -> out.put("\\n");
                case '\r' -> out.put("\\r");
                case '\t' -> out.put("\\t");
                default -> {
                    if (c < 0x20) {
                        out.put("\\u00").put(Numbers.hexDigits[(c >>> 4) & 0xF]).put(Numbers.hexDigits[c & 0xF]);
                    } else {
                        out.put(c);
                    }
                }
            }
        }
        out.put('"');
    }

    private void collectSegments(ExplainNode node, int segmentId) {
        segmentIds.add(segmentId);
        isParallel |= node.isParallel();
        for (int i = 0, n = node.getChildCount(); i < n; i++) {
            final ExplainNode child = node.getChild(i);
            final int childSegId = BatchExplain.isNewSegment(node, child, i) ? segmentCount++ : segmentId;
            collectSegments(child, childSegId);
        }
    }

    private void indent(int level) {
        for (int i = 0; i < level; i++) {
            sink.put("  ");
        }
    }

    /**
     * Writes either non-predicate details ({@code isPredicate == false}) or predicates ({@code isPredicate == true})
     * as a JSON object under {@code fieldName}, grouping repeated keys into JSON string arrays so every key is unique.
     */
    private void writeDetailMap(ExplainNode node, int level, String fieldName, boolean isPredicate) {
        final int count = node.getDetailCount();
        if (count == 0) {
            return;
        }
        final String readMode = node.getReadMode();
        groupKeys.clear();
        groupHeads.clear();
        groupTails.clear();
        entryNext.setAll(count, -1);

        for (int i = 0; i < count; i++) {
            if (node.getDetailIsPredicate(i) != isPredicate) {
                continue;
            }
            final String key = node.getDetailName(i);
            if (key == null || !isPredicate && readMode != null && "read".equals(key)) {
                continue;
            }
            int group = -1;
            for (int g = 0, gn = groupKeys.size(); g < gn; g++) {
                if (groupKeys.getQuick(g).equals(key)) {
                    group = g;
                    break;
                }
            }
            if (group < 0) {
                groupKeys.add(key);
                groupHeads.add(i);
                groupTails.add(i);
            } else {
                entryNext.setQuick(groupTails.getQuick(group), i);
                groupTails.setQuick(group, i);
            }
        }
        if (groupKeys.size() == 0) {
            return;
        }
        sink.put(",\n");
        indent(level);
        putJsonString(fieldName, sink);
        sink.put(": {\n");
        for (int g = 0, gn = groupKeys.size(); g < gn; g++) {
            if (g > 0) {
                sink.put(",\n");
            }
            indent(level + 1);
            putJsonString(groupKeys.getQuick(g), sink);
            sink.put(": ");
            final int head = groupHeads.getQuick(g);
            final int second = entryNext.getQuick(head);
            if (second < 0) {
                putJsonString(node.getDetailValue(head), sink);
            } else {
                sink.put('[');
                int cur = head;
                while (cur >= 0) {
                    if (cur != head) {
                        sink.put(", ");
                    }
                    putJsonString(node.getDetailValue(cur), sink);
                    cur = entryNext.getQuick(cur);
                }
                sink.put(']');
            }
        }
        sink.put('\n');
        indent(level);
        sink.put('}');
    }

    private void writeLongField(int level, String name, long value, boolean hasPreceding) {
        if (hasPreceding) {
            sink.put(",\n");
        }
        indent(level);
        putJsonString(name, sink);
        sink.put(": ").put(value);
    }

    private void writeNode(ExplainNode node, int level, boolean hasSegments) {
        final int id = nextNodeId++;
        final int fieldLevel = level + 1;
        sink.put("{\n");
        writeLongField(fieldLevel, "id", id, false);
        writeStringField(fieldLevel, "Node Type", node.getOperation(), true);
        if (hasSegments) {
            scratch.clear();
            scratch.put('S').put(segmentIds.getQuick(id));
            writeStringField(fieldLevel, "segment", scratch, true);
        }
        if (node.getTable() != null) {
            writeStringField(fieldLevel, "table", node.getTable(), true);
        }
        writeLongField(fieldLevel, "workers", node.getWorkers(), true);
        if (node.getOutput() != null) {
            writeStringField(fieldLevel, "output", node.getOutput(), true);
        }
        writeDetailMap(node, fieldLevel, "details", false);
        writeDetailMap(node, fieldLevel, "predicates", true);
        if (node.getNote() != null) {
            writeStringField(fieldLevel, "note", node.getNote(), true);
        }
        if (node.getRows() >= 0) {
            writeLongField(fieldLevel, "rows", node.getRows(), true);
        }
        if (node.getNanos() >= 0) {
            writeLongField(fieldLevel, "timeNs", node.getNanos(), true);
            scratch.clear();
            BatchExplain.formatTime(node.getNanos(), scratch);
            writeStringField(fieldLevel, "time", scratch, true);
        }
        if (node.getReadMode() != null) {
            writeStringField(fieldLevel, "readMode", node.getReadMode(), true);
        }
        if (node.getStorageFormat() != null) {
            writeStringField(fieldLevel, "storageFormat", node.getStorageFormat(), true);
        }
        if (node.getBytesRead() >= 0) {
            writeLongField(fieldLevel, "bytesRead", node.getBytesRead(), true);
        }
        if (node.getSkippedPartitions() > 0) {
            writeLongField(fieldLevel, "skippedPartitions", node.getSkippedPartitions(), true);
        }
        if (node.getSkippedRowGroups() > 0) {
            writeLongField(fieldLevel, "skippedRowGroups", node.getSkippedRowGroups(), true);
        }
        if (node.getDictionaryDroppedRows() > 0) {
            writeLongField(fieldLevel, "dictionaryDroppedRows", node.getDictionaryDroppedRows(), true);
        }
        final int childCount = node.getChildCount();
        if (childCount > 0) {
            sink.put(",\n");
            indent(fieldLevel);
            sink.put("\"Plans\": [\n");
            for (int i = 0; i < childCount; i++) {
                if (i > 0) {
                    sink.put(",\n");
                }
                indent(fieldLevel + 1);
                writeNode(node.getChild(i), fieldLevel + 1, hasSegments);
            }
            sink.put('\n');
            indent(fieldLevel);
            sink.put(']');
        }
        sink.put('\n');
        indent(level);
        sink.put('}');
    }

    private void writeStringField(int level, String name, CharSequence value, boolean hasPreceding) {
        if (hasPreceding) {
            sink.put(",\n");
        }
        indent(level);
        putJsonString(name, sink);
        sink.put(": ");
        putJsonString(value, sink);
    }
}
