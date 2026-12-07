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

package io.questdb.test.griffin.engine.functions.catalogue;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableDefinitionExtension;
import io.questdb.cairo.TableStructure;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@code tables()} shows the columns of the engine's table definition extension after its own, and reads each
 * value once per row, when a query reads it.
 */
public class TablesExtensionColumnsTest extends AbstractCairoTest {
    private static final ColumnsExtension EXTENSION = new ColumnsExtension();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = configuration -> new CairoEngine(configuration) {
            @Override
            protected TableDefinitionExtension newTableDefinitionExtension(CairoConfiguration configuration) {
                return EXTENSION;
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testExtensionColumnReadOncePerRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE alpha (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE bravo (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            try (
                    RecordCursorFactory factory = select("SELECT ext_upper FROM tables()");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final Record record = cursor.getRecord();
                EXTENSION.reads.set(0);
                int rows = 0;
                while (cursor.hasNext()) {
                    final CharSequence value = record.getStrA(0);
                    Assert.assertEquals(value.length(), record.getStrLen(0));
                    TestUtils.assertEquals(value, record.getStrB(0));
                    Assert.assertEquals(++rows, EXTENSION.reads.get());
                }
                Assert.assertEquals(2, rows);
            }
        });
    }

    @Test
    public void testExtensionColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE alpha (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE bravo (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            assertQuery("SELECT table_name, ext_upper, ext_alpha FROM tables() ORDER BY table_name")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            table_name\text_upper\text_alpha
                            alpha\tALPHA\tthe alpha table
                            bravo\tBRAVO\t
                            """);
        });
    }

    @Test
    public void testExtensionColumnsFollowTheirOwn() throws Exception {
        assertMemoryLeak(() -> {
            try (RecordCursorFactory factory = select("tables()")) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(49, metadata.getColumnCount());
                Assert.assertEquals("expire_cleanup_every", metadata.getColumnName(46));
                Assert.assertEquals("ext_upper", metadata.getColumnName(47));
                Assert.assertEquals(ColumnType.STRING, metadata.getColumnType(47));
                Assert.assertEquals("ext_alpha", metadata.getColumnName(48));
                Assert.assertEquals(ColumnType.STRING, metadata.getColumnType(48));
            }
        });
    }

    @Test
    public void testExtensionColumnsUnread() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE alpha (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY");
            EXTENSION.reads.set(0);
            assertQuery("SELECT table_name FROM tables()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            table_name
                            alpha
                            """);
            Assert.assertEquals(0, EXTENSION.reads.get());
        });
    }

    // Shows two columns: the table name in upper case, and a description of table alpha alone.
    private static class ColumnsExtension implements TableDefinitionExtension {
        private final ReadOnlyObjList<String> columnNames;
        private final ObjList<String> fileNames = new ObjList<>();
        private final AtomicInteger reads = new AtomicInteger();

        private ColumnsExtension() {
            final ObjList<String> names = new ObjList<>();
            names.add("ext_upper");
            names.add("ext_alpha");
            this.columnNames = names;
        }

        @Override
        public void convertDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                @Nullable TableStructure structure,
                int commitMode
        ) {
        }

        @Override
        public ReadOnlyObjList<String> getDefinitionFileNames() {
            return fileNames;
        }

        @Override
        public ReadOnlyObjList<String> getTablesColumnNames() {
            return columnNames;
        }

        @Override
        public boolean isTransactionLogForeign(TableToken tableToken) {
            return false;
        }

        @Override
        public Reader newReader() {
            return new Reader() {
                @Override
                public void close() {
                }

                @Override
                public void putCreateClauses(TableToken tableToken, CharSink<?> sink) {
                }

                @Override
                public boolean putTablesColumn(TableToken tableToken, int columnIndex, CharSink<?> sink) {
                    if (columnIndex == 0) {
                        reads.incrementAndGet();
                        sink.put(tableToken.getTableName().toUpperCase());
                        return true;
                    }
                    if (Chars.equals(tableToken.getTableName(), "alpha")) {
                        sink.put("the alpha table");
                        return true;
                    }
                    return false;
                }
            };
        }

        @Override
        public void writeDefinitionFiles(
                FilesFacade ff,
                Path path,
                int dirLen,
                TableToken tableToken,
                TableStructure structure,
                int commitMode
        ) {
        }
    }
}
