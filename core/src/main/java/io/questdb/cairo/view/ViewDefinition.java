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

package io.questdb.cairo.view;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.file.ReadableBlock;
import io.questdb.cairo.vm.Vm;
import io.questdb.std.Chars;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;

/**
 * Represents a database view's metadata, including its SQL definition and dependencies.
 * <p>
 * This class is used to persist and load view definitions from disk, tracking which
 * tables and columns a view references for dependency management and schema validation.
 */
public class ViewDefinition implements Mutable {
    /**
     * Marks a column of {@link #getDependencies()} that the view lends only to a read that sets none of its
     * OVERRIDABLE variables: a column that only a read whose plan differs from the plan of the view's own SELECT
     * scans, such as one that keeps a sub-query whole and returns none of its columns, and a column the view's own
     * SELECT reads through another view that lends it only to such reads, when that SELECT sets none of the other
     * view's variables. A read that sets a variable can make the view read any column the variable's position sees,
     * so it reads such a column as the reader. Column names cannot hold the marker.
     */
    public static final char OTHER_READ_COLUMN_PREFIX = '?';
    // every column of the table, lent as the columns OTHER_READ_COLUMN_PREFIX marks
    public static final String OTHER_READ_WILDCARD = "?*";
    public static final String VIEW_DEFINITION_FILE_NAME = "_view";
    public static final int VIEW_DEFINITION_FORMAT_EXTRA_MSG_TYPE = 1;
    public static final int VIEW_DEFINITION_FORMAT_MSG_TYPE = 0;
    /**
     * The format version this build records a definition in: its dependencies hold the columns that the sub-queries
     * of the view's expressions read, which read their tables through the view, see {@link #hasSubQueryReads()}.
     */
    public static final int VIEW_DEFINITION_FORMAT_VERSION = 1;
    /**
     * The format version of a definition an earlier release recorded, which has no version block. Such a release read
     * the tables of the sub-queries of the view's expressions as the reader, so its dependencies hold none of the
     * columns those sub-queries read, or hold the columns an older walk listed for them, which may be more than they
     * read. A read of such a view keeps reading the tables of those sub-queries as the reader until ALTER VIEW or CREATE
     * OR REPLACE VIEW records the view again. A read of a view that this build recorded over such a view reads them
     * through that view, which recorded the columns they read, see {@link #hasSubQueryReads()}.
     */
    public static final int VIEW_DEFINITION_FORMAT_VERSION_INITIAL = 0;
    public static final int VIEW_DEFINITION_FORMAT_VERSION_MSG_TYPE = 2;
    /**
     * Maps table names to the set of column names referenced from each table.
     * <p>
     * For example, for a view defined as:
     * <pre>SELECT a, b FROM table1 JOIN table2 ON table1.x = table2.y</pre>
     * the dependencies would contain:
     * <ul>
     *   <li>"table1" → {"a", "x"}</li>
     *   <li>"table2" → {"b", "y"}</li>
     * </ul>
     * Used for tracking view invalidation when underlying tables change,
     * cycle detection, and schema validation. A reader of the view needs no permission on the columns
     * listed for a table, {@code *} standing for every column of it. A column marked with
     * {@link #OTHER_READ_COLUMN_PREFIX}, and {@link #OTHER_READ_WILDCARD}, are lent only to a read
     * that sets none of the view's OVERRIDABLE variables.
     */
    private final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
    private int formatVersion = VIEW_DEFINITION_FORMAT_VERSION;
    private boolean isAudited;
    private long seqTxn = -1L;
    private String viewSql;
    private TableToken viewToken;

    public static void append(@NotNull ViewDefinition viewDefinition, @NotNull AppendableBlock block) {
        block.putStr(viewDefinition.getViewSql());
        block.putLong(viewDefinition.getSeqTxn());

        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = viewDefinition.getDependencies();
        final ObjList<CharSequence> tableNames = dependencies.keys();
        final int numOfDependencies = tableNames.size();
        block.putInt(numOfDependencies);
        for (int i = 0; i < numOfDependencies; i++) {
            final CharSequence tableName = tableNames.getQuick(i);
            block.putStr(tableName);
            final LowerCaseCharSequenceHashSet columns = dependencies.get(tableName);
            block.putInt(columns.size());
            for (int j = 0; j < columns.getKeyCount(); j++) {
                final CharSequence key = columns.getKey(j);
                if (key != null) {
                    block.putStr(key);
                }
            }
        }
    }

    /**
     * Writes the definition block, the version block for a definition this build records, and the extra block only for
     * a view that is actually audited.
     * <p>
     * Emitting the extra block unconditionally would change the on-disk shape of every view for a
     * flag that is false on all but the few that opted in. An audited view does carry the extra block;
     * an older build skips the block types it does not know, so it still loads the view, but if it
     * then rewrites the definition - an ALTER VIEW, a CREATE OR REPLACE VIEW, or a checkpoint it
     * takes - the flag is dropped, and rolling forward again reads the view as not audited.
     * <p>
     * A definition this build records carries the version block, so a downgrade that rewrites it drops the version too,
     * for every view, and rolling forward again reads the view as an earlier release's, whose sub-queries read their
     * tables as the reader until ALTER VIEW records it again: the direction that lends nothing. A definition of
     * {@link #VIEW_DEFINITION_FORMAT_VERSION_INITIAL}, which an earlier release recorded, has no version block, so its
     * file stays as that release wrote it.
     */
    public static void append(@NotNull ViewDefinition viewDefinition, @NotNull BlockFileWriter writer) {
        final AppendableBlock block = writer.append();
        append(viewDefinition, block);
        block.commit(VIEW_DEFINITION_FORMAT_MSG_TYPE);
        if (viewDefinition.getFormatVersion() > VIEW_DEFINITION_FORMAT_VERSION_INITIAL) {
            final AppendableBlock versionBlock = writer.append();
            versionBlock.putInt(viewDefinition.getFormatVersion());
            versionBlock.commit(VIEW_DEFINITION_FORMAT_VERSION_MSG_TYPE);
        }
        if (viewDefinition.isAudited()) {
            final AppendableBlock extra = writer.append();
            appendExtra(viewDefinition, extra);
            extra.commit(VIEW_DEFINITION_FORMAT_EXTRA_MSG_TYPE);
        }
        writer.commit();
    }

    public static void appendExtra(@NotNull ViewDefinition viewDefinition, @NotNull AppendableBlock block) {
        block.putBool(viewDefinition.isAudited());
    }

    public static void readFrom(
            @NotNull ViewDefinition destDefinition,
            @NotNull BlockFileReader reader,
            @NotNull Path path,
            int rootLen,
            @NotNull TableToken viewToken
    ) {
        path.trimTo(rootLen).concat(viewToken.getDirName()).concat(VIEW_DEFINITION_FILE_NAME);
        reader.of(path.$());
        boolean hasDefinitionBlock = false;
        // Collected rather than applied as it is read: readDefinitionBlock() ends in init(), which
        // resets the flag, so an extra block read before the definition block would be silently
        // undone by it. The loop is written to walk blocks in any order, and the flag has to
        // survive that - a compliance marking that fails open on a reordered file is worse than
        // one that fails loudly.
        boolean isAudited = false;
        // collected like the flag, and for the same reason
        int formatVersion = VIEW_DEFINITION_FORMAT_VERSION_INITIAL;
        final BlockFileReader.BlockCursor cursor = reader.getCursor();
        while (cursor.hasNext()) {
            final ReadableBlock block = cursor.next();
            if (block.type() == VIEW_DEFINITION_FORMAT_MSG_TYPE) {
                hasDefinitionBlock = true;
                readDefinitionBlock(destDefinition, block, viewToken);
                // keep going, the extra block may follow
                continue;
            }
            if (block.type() == VIEW_DEFINITION_FORMAT_VERSION_MSG_TYPE) {
                formatVersion = block.getInt(0);
                continue;
            }
            if (block.type() == VIEW_DEFINITION_FORMAT_EXTRA_MSG_TYPE) {
                isAudited = readExtraBlock(block);
                // Keep going rather than return: a file carrying the extra block but no definition
                // block has no view SQL to build from, and returning here would hand back an empty
                // definition instead of reaching the check below.
                continue;
            }
        }

        if (!hasDefinitionBlock) {
            throw CairoException.critical(0)
                    .put("cannot read view definition, block not found [path=").put(path)
                    .put(']');
        }
        // A file with no extra block is either a view created before auditing existed or one
        // that never opted in - append() writes the block only when the flag is set. Both read
        // back as not audited, which is the local's initial value.
        destDefinition.isAudited = isAudited;
        // a file with no version block is one an earlier release wrote
        destDefinition.formatVersion = formatVersion;
    }

    @Override
    public void clear() {
        viewToken = null;
        viewSql = null;
        seqTxn = -1L;
        isAudited = false;
        formatVersion = VIEW_DEFINITION_FORMAT_VERSION;
        dependencies.clear();
    }

    public LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> getDependencies() {
        return dependencies;
    }

    /**
     * The format version the definition was recorded in, see {@link #VIEW_DEFINITION_FORMAT_VERSION} and
     * {@link #VIEW_DEFINITION_FORMAT_VERSION_INITIAL}.
     */
    public int getFormatVersion() {
        return formatVersion;
    }

    public long getSeqTxn() {
        return seqTxn;
    }

    public String getViewSql() {
        return viewSql;
    }

    public TableToken getViewToken() {
        return viewToken;
    }

    /**
     * Whether the dependencies hold the columns the sub-queries of the view's expressions read, so that those
     * sub-queries read their tables through the view, see {@code SqlOptimiser.optimiseExpressionModels()}: a
     * definition this build or a later one recorded. The sub-queries of a view an earlier release recorded read their
     * tables as the reader, see {@link #VIEW_DEFINITION_FORMAT_VERSION_INITIAL}. The scans of a view another view reads
     * read through the outermost one, so the definition of the outermost view decides, for the sub-queries of every
     * view under it.
     */
    public boolean hasSubQueryReads() {
        return formatVersion > VIEW_DEFINITION_FORMAT_VERSION_INITIAL;
    }

    /**
     * Initializes a definition this build records, in {@link #VIEW_DEFINITION_FORMAT_VERSION}.
     */
    public void init(
            @NotNull TableToken viewToken,
            @NotNull String viewSql,
            long seqTxn,
            boolean isAudited
    ) {
        this.viewToken = viewToken;
        this.viewSql = viewSql;
        this.seqTxn = seqTxn;
        this.isAudited = isAudited;
        this.formatVersion = VIEW_DEFINITION_FORMAT_VERSION;
    }

    public void init(
            @NotNull TableToken viewToken,
            @NotNull String viewSql,
            @NotNull LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
            int formatVersion,
            long seqTxn,
            boolean isAudited
    ) {
        init(viewToken, viewSql, seqTxn, isAudited);
        this.formatVersion = formatVersion;

        // shallow copy, all table and column names should be string objects in the dependencies map
        this.dependencies.putAll(dependencies);
    }

    /**
     * Reports whether queries reading this view emit a row into the view audit table.
     * {@code CREATE VIEW ... WITH AUDIT} sets the flag, and the definition's extra block carries
     * it. {@link #append(ViewDefinition, BlockFileWriter)} writes that block only when the flag is
     * set, so a view that never opted in - including any view created before auditing existed -
     * has no extra block and reads back as not audited.
     */
    public boolean isAudited() {
        return isAudited;
    }

    private static void readDefinitionBlock(
            ViewDefinition destDefinition,
            ReadableBlock block,
            TableToken viewToken
    ) {
        assert block.type() == VIEW_DEFINITION_FORMAT_MSG_TYPE;

        long offset = 0;

        final CharSequence viewSql = block.getStr(offset);
        if (viewSql == null || viewSql.isEmpty()) {
            throw CairoException.critical(0)
                    .put("view SQL is empty [view=")
                    .put(viewToken.getTableName())
                    .put(']');
        }
        offset += Vm.getStorageLength(viewSql);
        final String viewSqlStr = Chars.toString(viewSql);

        final long seqTxn = block.getLong(offset);
        offset += Long.BYTES;

        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = destDefinition.getDependencies();
        final int numOfDependencies = block.getInt(offset);
        offset += Integer.BYTES;

        for (int i = 0; i < numOfDependencies; i++) {
            final String tableName = Chars.toString(block.getStr(offset));
            offset += Vm.getStorageLength(tableName);

            final int numOfColumns = block.getInt(offset);
            offset += Integer.BYTES;

            final LowerCaseCharSequenceHashSet columns = new LowerCaseCharSequenceHashSet();
            for (int j = 0; j < numOfColumns; j++) {
                final CharSequence columnName = block.getStr(offset);
                offset += Vm.getStorageLength(columnName);
                columns.add(Chars.toString(columnName));
            }

            dependencies.put(tableName, columns);
        }

        destDefinition.init(viewToken, viewSqlStr, seqTxn, false);
    }

    /**
     * Returns the flag rather than writing it, so that {@link #readFrom} owns when it is applied -
     * see the comment there on block order.
     */
    private static boolean readExtraBlock(ReadableBlock block) {
        assert block.type() == VIEW_DEFINITION_FORMAT_EXTRA_MSG_TYPE;
        return block.getBool(0);
    }
}
