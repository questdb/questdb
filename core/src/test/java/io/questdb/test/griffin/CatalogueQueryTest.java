/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | |/ _ \/ __| __| | | |  _ \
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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class CatalogueQueryTest extends AbstractCairoTest {
    private static final String PARTITION_COLUMNS = "index\tpartitionBy\tname\tminTimestamp\tmaxTimestamp\tnumRows\tdiskSize\tdiskSizeHuman\treadOnly\tactive\tattached\tdetached\tattachable\thasParquetGenerated\tisParquet\tparquetFileSize\tseqTxn\tisRemotelyServed\tdeadRows\tlastWriteTimestamp\tpieceCount";

    @Test
    public void testEmptyCataloguesPreserveAllColumnMetadata() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> names = new ObjList<>();
            names.add("pg_description");
            names.add("pg_enum");
            names.add("pg_index");
            names.add("pg_inherits");
            names.add("pg_locks");
            names.add("pg_range");
            names.add("pg_roles");
            names.add("pg_catalog.pg_shdescription");
            names.add("information_schema.key_column_usage");
            names.add("information_schema.referential_constraints");
            names.add("information_schema.table_constraints");
            names.add("pg_catalog.pg_description");
            names.add("pg_catalog.pg_index");
            names.add("pg_catalog.pg_inherits");
            names.add("pg_catalog.pg_locks");
            names.add("pg_catalog.pg_roles");
            {
                final int i = 0;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        objoid	classoid	objsubid	description
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        objoid	classoid	objsubid	description
                        """);
            }
            {
                final int i = 1;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        oid	enumtypid	enumsortorder	enumlabel
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        oid	enumtypid	enumsortorder	enumlabel
                        """);
            }
            {
                final int i = 2;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        indexrelid	indrelid	indnatts	indnkeyatts	indisunique	indnullsnotdistinct	indisprimary	indisexclusion	indimmediate	indisclustered	indisvalid	indcheckxmin	indisready	indislive	indisreplident	indkey	indcollation	indclass	indoption	indexprs	indpred
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        indexrelid	indrelid	indnatts	indnkeyatts	indisunique	indnullsnotdistinct	indisprimary	indisexclusion	indimmediate	indisclustered	indisvalid	indcheckxmin	indisready	indislive	indisreplident	indkey	indcollation	indclass	indoption	indexprs	indpred
                        """);
            }
            {
                final int i = 3;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        inhrelid	inhparent	inhseqno
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        inhrelid	inhparent	inhseqno
                        """);
            }
            {
                final int i = 4;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        locktype	database	relation	page	tuple	virtualxid	transactionid	classid	objid	objsubid	virtualtransaction	pid	mode	granted	fastpath	waitstart
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        locktype	database	relation	page	tuple	virtualxid	transactionid	classid	objid	objsubid	virtualtransaction	pid	mode	granted	fastpath	waitstart
                        """);
            }
            {
                final int i = 5;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        rngtypid	rngsubtype	rngcollation	rngsubopc	rngcanonical	rngsubdiff
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        rngtypid	rngsubtype	rngcollation	rngsubopc	rngcanonical	rngsubdiff
                        """);
            }
            {
                final int i = 6;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        rolname	rolsuper	rolinherit	rolcreaterole	rolcreatedb	rolcanlogin	rolreplication	rolconnlimit	rolpassword	rolvaliduntil	rolbypassrls	rolconfig	oid
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        rolname	rolsuper	rolinherit	rolcreaterole	rolcreatedb	rolcanlogin	rolreplication	rolconnlimit	rolpassword	rolvaliduntil	rolbypassrls	rolconfig	oid
                        """);
            }
            {
                final int i = 7;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        objoid	classoid	description
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        objoid	classoid	description
                        """);
            }
            {
                final int i = 8;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        constraint_catalog	constraint_schema	constraint_name	table_catalog	table_schema	table_name	column_name	ordinal_position	position_in_unique_constraint
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        constraint_catalog	constraint_schema	constraint_name	table_catalog	table_schema	table_name	column_name	ordinal_position	position_in_unique_constraint
                        """);
            }
            {
                final int i = 9;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        constraint_catalog	constraint_schema	constraint_name	unique_constraint_catalog	unique_constraint_schema	unique_constraint_name	match_option	update_rule	delete_rule
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        constraint_catalog	constraint_schema	constraint_name	unique_constraint_catalog	unique_constraint_schema	unique_constraint_name	match_option	update_rule	delete_rule
                        """);
            }
            {
                final int i = 10;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        constraint_catalog	constraint_schema	constraint_name	table_catalog	table_schema	table_name	constraint_type	is_deferrable	initially_deferred	enforced	nulls_distinct
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        constraint_catalog	constraint_schema	constraint_name	table_catalog	table_schema	table_name	constraint_type	is_deferrable	initially_deferred	enforced	nulls_distinct
                        """);
            }
            {
                final int i = 11;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        objoid	classoid	objsubid	description
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        objoid	classoid	objsubid	description
                        """);
            }
            {
                final int i = 12;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        indexrelid	indrelid	indnatts	indnkeyatts	indisunique	indnullsnotdistinct	indisprimary	indisexclusion	indimmediate	indisclustered	indisvalid	indcheckxmin	indisready	indislive	indisreplident	indkey	indcollation	indclass	indoption	indexprs	indpred
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        indexrelid	indrelid	indnatts	indnkeyatts	indisunique	indnullsnotdistinct	indisprimary	indisexclusion	indimmediate	indisclustered	indisvalid	indcheckxmin	indisready	indislive	indisreplident	indkey	indcollation	indclass	indoption	indexprs	indpred
                        """);
            }
            {
                final int i = 13;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        inhrelid	inhparent	inhseqno
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        inhrelid	inhparent	inhseqno
                        """);
            }
            {
                final int i = 14;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        locktype	database	relation	page	tuple	virtualxid	transactionid	classid	objid	objsubid	virtualtransaction	pid	mode	granted	fastpath	waitstart
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        locktype	database	relation	page	tuple	virtualxid	transactionid	classid	objid	objsubid	virtualtransaction	pid	mode	granted	fastpath	waitstart
                        """);
            }
            {
                final int i = 15;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "()", """
                        rolname	rolsuper	rolinherit	rolcreaterole	rolcreatedb	rolcanlogin	rolreplication	rolconnlimit	rolpassword	rolvaliduntil	rolbypassrls	rolconfig	oid
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i), """
                        rolname	rolsuper	rolinherit	rolcreaterole	rolcreatedb	rolcanlogin	rolreplication	rolconnlimit	rolpassword	rolvaliduntil	rolbypassrls	rolconfig	oid
                        """);
            }
            assertRowsOnly("SELECT count() FROM pg_catalog.pg_locks()", """
                    count
                    0
                    """);
            assertRowsOnly(
                    "SELECT 7 AS answer FROM information_schema.table_constraints()",
                    """
                            answer
                            """
            );
        });
    }

    @Test
    public void testEngineCataloguesJoinFilterAndProject() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW lp_catalogue_view AS (SELECT id FROM lp_catalogue_a)");
            drainWalAndViewQueues();
            assertRowsOnly("SELECT table_name FROM all_tables() ORDER BY table_name", """
                    table_name
                    lp_catalogue_a
                    lp_catalogue_b
                    lp_catalogue_view
                    """);
            assertRowsOnly(
                    "SELECT table_name,table_type,is_insertable_into FROM information_schema.tables ORDER BY table_name",
                    """
                            table_name	table_type	is_insertable_into
                            lp_catalogue_a	BASE TABLE	true
                            lp_catalogue_b	BASE TABLE	true
                            lp_catalogue_view	VIEW	false
                            """
            );
            assertRowsOnly(
                    "SELECT table_name,column_name,data_type,ordinal_position FROM information_schema.columns() ORDER BY table_name,ordinal_position",
                    """
                            table_name	column_name	data_type	ordinal_position
                            lp_catalogue_a	id	integer	0
                            lp_catalogue_a	label	character varying	1
                            lp_catalogue_a	ts	timestamp without time zone	2
                            lp_catalogue_b	id	bigint	0
                            lp_catalogue_view	id	integer	0
                            """
            );
            assertRowsOnly(
                    "SELECT table_name,column_name,data_type FROM information_schema.questdb_columns ORDER BY table_name,ordinal_position",
                    """
                            table_name	column_name	data_type
                            lp_catalogue_a	id	INT
                            lp_catalogue_a	label	STRING
                            lp_catalogue_a	ts	TIMESTAMP
                            lp_catalogue_b	id	LONG
                            lp_catalogue_view	id	INT
                            """
            );
            assertRowsOnly(
                    "SELECT view_name,view_sql,view_status FROM views() ORDER BY view_name",
                    """
                            view_name	view_sql	view_status
                            lp_catalogue_view	SELECT id FROM lp_catalogue_a	valid
                            """
            );
            assertRowsOnly(
                    "SELECT name,signature,runtime_constant,type FROM functions() WHERE name='abs' ORDER BY signature",
                    """
                            name	signature	runtime_constant	type
                            abs	abs(D)	false	STANDARD
                            abs	abs(E)	false	STANDARD
                            abs	abs(I)	false	STANDARD
                            abs	abs(L)	false	STANDARD
                            abs	abs(Ξ)	false	STANDARD
                            """
            );
            assertRowsOnly(
                    "SELECT t.table_name,c.column_name,c.data_type FROM information_schema.tables t "
                            + "JOIN information_schema.questdb_columns c ON t.table_name=c.table_name "
                            + "WHERE t.is_insertable_into ORDER BY t.table_name,c.ordinal_position",
                    """
                            table_name	column_name	data_type
                            lp_catalogue_a	id	INT
                            lp_catalogue_a	label	STRING
                            lp_catalogue_a	ts	TIMESTAMP
                            lp_catalogue_b	id	LONG
                            """
            );
            assertRowsOnly("SELECT count() FROM all_tables()", """
                    count
                    3
                    """);
            assertRowsOnly("SELECT 7 AS answer FROM views()", """
                    answer
                    7
                    """);
        });
    }

    @Test
    public void testExplainRetainsExistingCatalogueFactories() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertExplain("EXPLAIN SELECT * FROM pg_namespace()", """
                    QUERY PLAN
                    GenericRecord
                    """, """
                    -----------------------------------------------
                    | Id | Operation     | Table        | Workers |
                    -----------------------------------------------
                    |  0 | Function Scan | pg_namespace |       1 |
                    -----------------------------------------------
                    """);
            assertExplain("EXPLAIN SELECT * FROM pg_catalog.pg_database()", """
                    QUERY PLAN
                    pg_database()
                    """, """
                    ----------------------------------------------
                    | Id | Operation     | Table       | Workers |
                    ----------------------------------------------
                    |  0 | Function Scan | pg_database |       1 |
                    ----------------------------------------------
                    """);
            assertExplain("EXPLAIN SELECT * FROM pg_catalog.pg_locks()", """
                    QUERY PLAN
                    Empty table
                    """, """
                    -------------------------------------------
                    | Id | Operation     | Table    | Workers |
                    -------------------------------------------
                    |  0 | Function Scan | pg_locks |       1 |
                    -------------------------------------------
                    """);
            assertExplain("EXPLAIN SELECT * FROM information_schema.tables()", """
                    QUERY PLAN
                    information_schema.tables
                    """, """
                    ------------------------------------------------------------
                    | Id | Operation     | Table                     | Workers |
                    ------------------------------------------------------------
                    |  0 | Function Scan | information_schema.tables |       1 |
                    ------------------------------------------------------------
                    """);
            assertExplain("EXPLAIN SELECT * FROM information_schema.columns()", """
                    QUERY PLAN
                    information_schema.columns()
                    """, """
                    -------------------------------------------------------------
                    | Id | Operation     | Table                      | Workers |
                    -------------------------------------------------------------
                    |  0 | Function Scan | information_schema.columns |       1 |
                    -------------------------------------------------------------
                    """);
            assertExplain("EXPLAIN SELECT * FROM views()", """
                    QUERY PLAN
                    views()
                    """, """
                    ----------------------------------------
                    | Id | Operation     | Table | Workers |
                    ----------------------------------------
                    |  0 | Function Scan | views |       1 |
                    ----------------------------------------
                    """);
            assertExplain("EXPLAIN SELECT * FROM functions()", """
                    QUERY PLAN
                    functions()
                    """, """
                    --------------------------------------------
                    | Id | Operation     | Table     | Workers |
                    --------------------------------------------
                    |  0 | Function Scan | functions |       1 |
                    --------------------------------------------
                    """);
        });
    }

    @Test
    public void testFailedBindingClosesPreparationsAndRecovers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_catalogue_dest (id INT)");
            final ObjList<String> queries = new ObjList<>();
            final IntList positions = new IntList();
            final ObjList<String> messages = new ObjList<>();
            queries.add("SELECT * FROM pg_database(1)");
            positions.add(14);
            messages.add("wrong number of arguments for function `pg_database`; expected: 0, provided: 1");
            queries.add("SELECT missing FROM pg_namespace()");
            positions.add(7);
            messages.add("Invalid column: missing");
            queries.add("SELECT missing FROM pg_class()");
            positions.add(7);
            messages.add("Invalid column: missing");
            queries.add("SELECT missing FROM pg_catalog.pg_attrdef()");
            positions.add(7);
            messages.add("Invalid column: missing");
            queries.add("SELECT missing FROM pg_attribute()");
            positions.add(7);
            messages.add("Invalid column: missing");
            queries.add("SELECT missing FROM pg_proc()");
            positions.add(7);
            messages.add("Invalid column: missing");
            queries.add("SELECT * FROM pg_class(1)");
            positions.add(14);
            messages.add("wrong number of arguments for function `pg_class`; expected: 0, provided: 1");
            queries.add("SELECT table_name FROM all_tables() ORDER BY missing");
            positions.add(45);
            messages.add("Invalid column: missing");
            queries.add("INSERT INTO lp_catalogue_dest(id) SELECT * FROM pg_database()");
            positions.add(12);
            messages.add("column count mismatch");
            queries.add("SELECT * FROM table_partitions('lp_missing')");
            positions.add(31);
            messages.add("table does not exist [table=lp_missing]");
            queries.add("SELECT * FROM table_partitions(NULL)");
            positions.add(31);
            messages.add("table name cannot be NULL");
            queries.add("SELECT * FROM table_columns(NULL)");
            positions.add(28);
            messages.add("table name cannot be NULL");
            queries.add("SELECT * FROM wal_transactions(NULL)");
            positions.add(31);
            messages.add("table name cannot be NULL");
            queries.add("SELECT * FROM table_partitions(NULL::char)");
            positions.add(35);
            messages.add("table name cannot be NULL");
            queries.add("SELECT * FROM table_columns(NULL::char)");
            positions.add(32);
            messages.add("table name cannot be NULL");
            queries.add("SELECT * FROM wal_transactions(NULL::char)");
            positions.add(35);
            messages.add("table name cannot be NULL");
            queries.add("SELECT * FROM table_partitions()");
            positions.add(14);
            messages.add("function `table_partitions` requires arguments: table_partitions(STRING constant)");
            queries.add("SELECT * FROM table_storage(1)");
            positions.add(14);
            messages.add("wrong number of arguments for function `table_storage`; expected: 0, provided: 1");
            queries.add("SELECT missing FROM table_partitions('lp_catalogue_dest')");
            positions.add(7);
            messages.add("Invalid column: missing");
            queries.add("SELECT missing FROM table_storage()");
            positions.add(7);
            messages.add("Invalid column: missing");
            queries.add("INSERT INTO lp_catalogue_dest(id) SELECT * FROM table_partitions('lp_catalogue_dest')");
            positions.add(12);
            messages.add("column count mismatch");
            queries.add("INSERT INTO lp_catalogue_dest(id) SELECT * FROM table_storage()");
            positions.add(12);
            messages.add("column count mismatch");
            queries.add("SELECT * FROM read_parquet('example.parquet')");
            positions.add(27);
            messages.add("failed to read parquet file: example.parquet: [27] parquet files can only be read from sql.copy.input.root, please add sql.copy.input.root=<path> to your configuration");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                for (int i = 0, n = queries.size(); i < n; i++) {
                    final String sql = queries.getQuick(i);
                    try (RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.fail(sql);
                    } catch (SqlException e) {
                        Assert.assertEquals(sql, positions.getQuick(i), e.getPosition());
                        TestUtils.assertContains(e.getFlyweightMessage(), messages.getQuick(i));
                    }
                    try (RecordCursorFactory factory = compiler.compile("SELECT 7 AS answer FROM pg_database()", sqlExecutionContext).getRecordCursorFactory()) {
                        assertRowsOnly(factory, "answer\n7\n");
                    }
                }
            }
            assertRowsOnly("SELECT * FROM information_schema._pg_expandarray(1)", """
                    x	n
                    """);
        });
    }

    @Test
    public void testPartitionSourceMetadataAndPruning() throws Exception {
        assertMemoryLeak(() -> {
            createPartitionTable("lp_meta_micro", "TIMESTAMP", "000001", "000009");
            createPartitionTable("lp_meta_nano", "TIMESTAMP_NS", "000000001", "000000009");
            execute("CREATE TABLE lp_meta_plain(id INT)");
            execute("INSERT INTO lp_meta_plain VALUES(1)");
            assertPartitionMetadata("lp_meta_micro", ColumnType.TIMESTAMP_MICRO);
            assertPartitionMetadata("lp_meta_nano", ColumnType.TIMESTAMP_NANO);
            assertPartitionMetadata("lp_meta_plain", ColumnType.TIMESTAMP_NANO);
            assertSourceHeader("SELECT * FROM table_partitions('lp_meta_micro')", PARTITION_COLUMNS, 21);
            assertSourceHeader("SELECT * FROM table_partitions('lp_meta_nano')", PARTITION_COLUMNS, 21);
            assertSourceHeader("SELECT * FROM table_partitions('lp_meta_plain')", PARTITION_COLUMNS, 21);
            assertSource("SELECT maxTimestamp AS hi,name,minTimestamp AS lo FROM table_partitions('lp_meta_micro') "
                    + "WHERE active ORDER BY minTimestamp DESC", """
                    hi	name	lo
                    2020-01-02T00:00:00.000009Z	2020-01-02	2020-01-02T00:00:00.000009Z
                    """, 21);
            assertSource("SELECT maxTimestamp AS hi,name,minTimestamp AS lo FROM table_partitions('lp_meta_nano') "
                    + "WHERE active ORDER BY minTimestamp DESC", """
                    hi	name	lo
                    2020-01-02T00:00:00.000000009Z	2020-01-02	2020-01-02T00:00:00.000000009Z
                    """, 21);
            assertSource("SELECT numRows FROM table_partitions('lp_meta_nano') ORDER BY maxTimestamp DESC LIMIT 1", """
                    numRows
                    1
                    """, 2);
            assertSource("SELECT count() FROM table_partitions('lp_meta_micro')", """
                    count
                    2
                    """, 0);
            assertSource("SELECT 7 AS answer FROM table_partitions('lp_meta_micro')", """
                    answer
                    7
                    7
                    """, 21);
            assertExplain("EXPLAIN SELECT * FROM table_partitions('lp_meta_nano')", """
                    QUERY PLAN
                    show_partitions of: lp_meta_nano
                    """, """
                    ---------------------------------------------------
                    | Id | Operation     | Table            | Workers |
                    ---------------------------------------------------
                    |  0 | Function Scan | table_partitions |       1 |
                    ---------------------------------------------------
                    
                      0 - of: lp_meta_nano
                    """);
        });
    }

    @Test
    public void testPartitionSourceReadsConvertedParquetMetadata() throws Exception {
        assertMemoryLeak(() -> {
            createPartitionTable("lp_meta_parquet", "TIMESTAMP_NS", "000000001", "000000009");
            execute("ALTER TABLE lp_meta_parquet CONVERT PARTITION TO PARQUET WHERE ts<'2020-01-02'");
            assertSource("SELECT name,minTimestamp,maxTimestamp,numRows,hasParquetGenerated,isParquet,parquetFileSize>0 AS has_file "
                    + "FROM table_partitions('lp_meta_parquet') ORDER BY name", """
                    name	minTimestamp	maxTimestamp	numRows	hasParquetGenerated	isParquet	has_file
                    2020-01-01	2020-01-01T00:00:00.000000001Z	2020-01-01T00:00:00.000000001Z	1	true	true	true
                    2020-01-02	2020-01-02T00:00:00.000000009Z	2020-01-02T00:00:00.000000009Z	1	false	false	false
                    """, 21);
            assertSource("SELECT name,minTimestamp FROM table_partitions('lp_meta_parquet') WHERE isParquet", """
                    name	minTimestamp
                    2020-01-01	2020-01-01T00:00:00.000000001Z
                    """, 21);
        });
    }

    @Test
    public void testPartitionSourceRetainsTableIdentityAfterRecreation() throws Exception {
        assertMemoryLeak(() -> {
            createPartitionTable("lp_meta_identity", "TIMESTAMP", "000001", "000009");
            final String sql = "SELECT name,minTimestamp FROM table_partitions('lp_meta_identity') ORDER BY name";
            try (RecordCursorFactory factory = compileRetained(sql)) {
                assertRowsOnly(factory, """
                        name	minTimestamp
                        2020-01-01	2020-01-01T00:00:00.000001Z
                        2020-01-02	2020-01-02T00:00:00.000009Z
                        """);
                execute("DROP TABLE lp_meta_identity");
                TestUtils.assertContains(cursorError(factory, CairoException.class), "table does not exist [table=lp_meta_identity]");

                createPartitionTable("lp_meta_identity", "TIMESTAMP_NS", "000000001", "000000009");
                TestUtils.assertContains(cursorError(factory, TableReferenceOutOfDateException.class), "cached query plan cannot be used");
                Assert.assertEquals(ColumnType.TIMESTAMP_MICRO, factory.getMetadata().getColumnType(1));
                assertPartitionMetadata("lp_meta_identity", ColumnType.TIMESTAMP_NANO);
                assertRowsOnly(sql, """
                        name	minTimestamp
                        2020-01-01	2020-01-01T00:00:00.000000001Z
                        2020-01-02	2020-01-02T00:00:00.000000009Z
                        """);
            }
        });
    }

    @Test
    public void testPgRelationCataloguesProjectFilterJoinAndExplain() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("ALTER TABLE lp_catalogue_a ADD COLUMN dropped STRING");
            execute("ALTER TABLE lp_catalogue_a DROP COLUMN dropped");
            {
                final String source = "pg_class";
                for (String suffix : new String[]{"", "()"}) {
                    final String sql = "SELECT * FROM " + source + suffix + " ORDER BY 1,2";
                    assertRowsOnly(sql, """
                            oid	relname	relnamespace	reltype	reloftype	relowner	relam	relfilenode	reltablespace	relpages	reltuples	relallvisible	reltoastrelid	relhasindex	relisshared	relpersistence	relkind	relnatts	relchecks	relhasrules	relhastriggers	relhassubclass	relrowsecurity	relforcerowsecurity	relispopulated	relreplident	relispartition	relrewrite	relfrozenxid	relminmxid	relacl	reloptions	relpartbound	relhasoids	xmin
                            1	lp_catalogue_a	2200	0	0	0	0	0	0	false	-1.0	0	0	false	false	p	r	0	0	false	false	false	false	false	true	d	false	0	0	0				false	0
                            2	lp_catalogue_b	2200	0	0	0	0	0	0	false	-1.0	0	0	false	false	p	r	0	0	false	false	false	false	false	true	d	false	0	0	0				false	0
                            1259	pg_class	11	0	0	0	0	0	0	false	-1.0	0	0	false	false	u	r	0	0	false	false	false	false	false	false	d	false	0	0	0				false	0
                            """);
                    assertExplain("EXPLAIN " + sql, """
                            QUERY PLAN
                            Encode sort
                              keys: [oid, relname]
                                pg_class
                            """, """
                            ---------------------------------------------
                            | Id | Operation       | Table    | Workers |
                            ---------------------------------------------
                            |  0 | Sort            |          |       1 |
                            |  1 | └─Function Scan | pg_class |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [oid, relname]
                            """);
                }
                assertRowsOnly("SELECT count() FROM " + source + "()", """
                        count
                        3
                        """);
            }
            {
                final String source = "pg_catalog.pg_class";
                for (String suffix : new String[]{"", "()"}) {
                    final String sql = "SELECT * FROM " + source + suffix + " ORDER BY 1,2";
                    assertRowsOnly(sql, """
                            oid	relname	relnamespace	reltype	reloftype	relowner	relam	relfilenode	reltablespace	relpages	reltuples	relallvisible	reltoastrelid	relhasindex	relisshared	relpersistence	relkind	relnatts	relchecks	relhasrules	relhastriggers	relhassubclass	relrowsecurity	relforcerowsecurity	relispopulated	relreplident	relispartition	relrewrite	relfrozenxid	relminmxid	relacl	reloptions	relpartbound	relhasoids	xmin
                            1	lp_catalogue_a	2200	0	0	0	0	0	0	false	-1.0	0	0	false	false	p	r	0	0	false	false	false	false	false	true	d	false	0	0	0				false	0
                            2	lp_catalogue_b	2200	0	0	0	0	0	0	false	-1.0	0	0	false	false	p	r	0	0	false	false	false	false	false	true	d	false	0	0	0				false	0
                            1259	pg_class	11	0	0	0	0	0	0	false	-1.0	0	0	false	false	u	r	0	0	false	false	false	false	false	false	d	false	0	0	0				false	0
                            """);
                    assertExplain("EXPLAIN " + sql, """
                            QUERY PLAN
                            Encode sort
                              keys: [oid, relname]
                                pg_class
                            """, """
                            ---------------------------------------------
                            | Id | Operation       | Table    | Workers |
                            ---------------------------------------------
                            |  0 | Sort            |          |       1 |
                            |  1 | └─Function Scan | pg_class |       1 |
                            ---------------------------------------------
                            
                              0 - keys: [oid, relname]
                            """);
                }
                assertRowsOnly("SELECT count() FROM " + source + "()", """
                        count
                        3
                        """);
            }
            {
                final String source = "pg_attribute";
                for (String suffix : new String[]{"", "()"}) {
                    final String sql = "SELECT * FROM " + source + suffix + " ORDER BY 1,2";
                    assertRowsOnly(sql, """
                            attrelid	attname	attnum	atttypid	attnotnull	atttypmod	attlen	attidentity	attisdropped	atthasdef
                            1	id	1	23	false	-1	4		false	true
                            1	label	2	1043	false	-1	-1		false	true
                            1	ts	3	1114	false	-1	8		false	true
                            2	id	1	20	false	-1	8		false	true
                            """);
                    assertExplain("EXPLAIN " + sql, """
                            QUERY PLAN
                            Encode sort
                              keys: [attrelid, attname]
                                pg_attribute()
                            """, """
                            -------------------------------------------------
                            | Id | Operation       | Table        | Workers |
                            -------------------------------------------------
                            |  0 | Sort            |              |       1 |
                            |  1 | └─Function Scan | pg_attribute |       1 |
                            -------------------------------------------------
                            
                              0 - keys: [attrelid, attname]
                            """);
                }
                assertRowsOnly("SELECT count() FROM " + source + "()", """
                        count
                        4
                        """);
            }
            {
                final String source = "pg_catalog.pg_attribute";
                for (String suffix : new String[]{"", "()"}) {
                    final String sql = "SELECT * FROM " + source + suffix + " ORDER BY 1,2";
                    assertRowsOnly(sql, """
                            attrelid	attname	attnum	atttypid	attnotnull	atttypmod	attlen	attidentity	attisdropped	atthasdef
                            1	id	1	23	false	-1	4		false	true
                            1	label	2	1043	false	-1	-1		false	true
                            1	ts	3	1114	false	-1	8		false	true
                            2	id	1	20	false	-1	8		false	true
                            """);
                    assertExplain("EXPLAIN " + sql, """
                            QUERY PLAN
                            Encode sort
                              keys: [attrelid, attname]
                                pg_attribute()
                            """, """
                            -------------------------------------------------
                            | Id | Operation       | Table        | Workers |
                            -------------------------------------------------
                            |  0 | Sort            |              |       1 |
                            |  1 | └─Function Scan | pg_attribute |       1 |
                            -------------------------------------------------
                            
                              0 - keys: [attrelid, attname]
                            """);
                }
                assertRowsOnly("SELECT count() FROM " + source + "()", """
                        count
                        4
                        """);
            }
            {
                final String source = "pg_attrdef";
                for (String suffix : new String[]{"", "()"}) {
                    final String sql = "SELECT * FROM " + source + suffix + " ORDER BY 1,2";
                    assertRowsOnly(sql, """
                            adrelid	adnum	adbin
                            1	1\t
                            1	2\t
                            1	3\t
                            1	4\t
                            2	1\t
                            """);
                    assertExplain("EXPLAIN " + sql, """
                            QUERY PLAN
                            Encode sort
                              keys: [adrelid, adnum]
                                pg_attrdef()
                            """, """
                            -----------------------------------------------
                            | Id | Operation       | Table      | Workers |
                            -----------------------------------------------
                            |  0 | Sort            |            |       1 |
                            |  1 | └─Function Scan | pg_attrdef |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [adrelid, adnum]
                            """);
                }
                assertRowsOnly("SELECT count() FROM " + source + "()", """
                        count
                        5
                        """);
            }
            {
                final String source = "pg_catalog.pg_attrdef";
                for (String suffix : new String[]{"", "()"}) {
                    final String sql = "SELECT * FROM " + source + suffix + " ORDER BY 1,2";
                    assertRowsOnly(sql, """
                            adrelid	adnum	adbin
                            1	1\t
                            1	2\t
                            1	3\t
                            1	4\t
                            2	1\t
                            """);
                    assertExplain("EXPLAIN " + sql, """
                            QUERY PLAN
                            Encode sort
                              keys: [adrelid, adnum]
                                pg_attrdef()
                            """, """
                            -----------------------------------------------
                            | Id | Operation       | Table      | Workers |
                            -----------------------------------------------
                            |  0 | Sort            |            |       1 |
                            |  1 | └─Function Scan | pg_attrdef |       1 |
                            -----------------------------------------------
                            
                              0 - keys: [adrelid, adnum]
                            """);
                }
                assertRowsOnly("SELECT count() FROM " + source + "()", """
                        count
                        5
                        """);
            }
            {
                final String source = "pg_proc";
                for (String suffix : new String[]{"", "()"}) {
                    final String sql = "SELECT * FROM " + source + suffix + " ORDER BY 1,2";
                    assertRowsOnly(sql, """
                            oid	proname	pronamespace	proowner	prolang	procost	prorows	provariadic	prosupport	prokind	prosecdef	proleakproof	proisstrict	proretset	provolatile	proparallel	pronargs	pronargdefaults	prorettype	prosrc	probin
                            0	internal_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	2281	internalrecv\t
                            2400	array_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	1022	array_recv\t
                            2400	array_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	1015	array_recv\t
                            2404	int2_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	21	int2recv\t
                            2406	int4_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	23	int4recv\t
                            2408	int8_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	20	int8recv\t
                            2412	binary_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	17	binaryrecv\t
                            2418	oid_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	26	oidrecv\t
                            2424	float4_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	700	float4recv\t
                            2426	float8_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	701	float8recv\t
                            2432	varchar_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	1043	varcharrecv\t
                            2434	bpchar_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	1042	bpcharrecv\t
                            2436	bool_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	16	boolrecv\t
                            2474	timestamp_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	1114	timestamprecv\t
                            2568	date_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	1082	daterecv\t
                            2961	uuid_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	2950	uuidrecv\t
                            3823	numeric_recv	2200	0	0	0.0	0.0	0	0	f	false	false	true	false	i	s	1	0	1700	numericrecv\t
                            """);
                    assertExplain("EXPLAIN " + sql, """
                            QUERY PLAN
                            Encode sort
                              keys: [oid, proname]
                                GenericRecord
                            """, """
                            --------------------------------------------
                            | Id | Operation       | Table   | Workers |
                            --------------------------------------------
                            |  0 | Sort            |         |       1 |
                            |  1 | └─Function Scan | pg_proc |       1 |
                            --------------------------------------------
                            
                              0 - keys: [oid, proname]
                            """);
                }
                assertRowsOnly("SELECT count() FROM " + source + "()", """
                        count
                        17
                        """);
            }
            {
                final String sql = "SELECT c.relname,a.attname,a.attnum FROM pg_class c JOIN pg_attribute a ON c.oid=a.attrelid "
                        + "WHERE c.relname='lp_catalogue_a' ORDER BY a.attnum";
                assertRowsOnly(sql, """
                        relname	attname	attnum
                        lp_catalogue_a	id	1
                        lp_catalogue_a	label	2
                        lp_catalogue_a	ts	3
                        """);
                assertExplain("EXPLAIN " + sql, """
                        QUERY PLAN
                        Encode sort
                          keys: [attnum]
                            SelectedRecord
                                Hash Join
                                  condition: a.attrelid=c.oid
                                    Filter filter: relname='lp_catalogue_a'
                                        pg_class
                                    Hash
                                        pg_attribute()
                        """, """
                        -------------------------------------------------------
                        | Id | Operation             | Table        | Workers |
                        -------------------------------------------------------
                        |  0 | Sort                  |              |       1 |
                        |  1 | └─Projection          |              |       1 |
                        |* 2 |   └─Hash Join         |              |       1 |
                        |* 3 |     ├─Filter          |              |       1 |
                        |  4 |     │ └─Function Scan | pg_class     |       1 |
                        |  5 |     └─Hash Build      |              |       1 |
                        |  6 |       └─Function Scan | pg_attribute |       1 |
                        -------------------------------------------------------
                        
                          0 - keys: [attnum]
                          1 - columns: [c.relname, a.attname, a.attnum]
                          2 - condition: c.oid = a.attrelid
                          3 - filter: c.relname = 'lp_catalogue_a'
                        """);
            }
            {
                final String sql = "SELECT d.adnum,d.adbin FROM pg_catalog.pg_attrdef d JOIN pg_catalog.pg_class c ON d.adrelid=c.oid "
                        + "WHERE c.relname='lp_catalogue_a' ORDER BY d.adnum";
                assertRowsOnly(sql, """
                        adnum	adbin
                        1\t
                        2\t
                        3\t
                        4\t
                        """);
                assertExplain("EXPLAIN " + sql, """
                        QUERY PLAN
                        Encode sort
                          keys: [adnum]
                            SelectedRecord
                                Hash Join
                                  condition: c.oid=d.adrelid
                                    pg_attrdef()
                                    Hash
                                        Filter filter: relname='lp_catalogue_a'
                                            pg_class
                        """, """
                        -----------------------------------------------------
                        | Id | Operation             | Table      | Workers |
                        -----------------------------------------------------
                        |  0 | Sort                  |            |       1 |
                        |  1 | └─Projection          |            |       1 |
                        |* 2 |   └─Hash Join         |            |       1 |
                        |  3 |     ├─Function Scan   | pg_attrdef |       1 |
                        |* 4 |     └─Filter          |            |       1 |
                        |  5 |       └─Function Scan | pg_class   |       1 |
                        -----------------------------------------------------
                        
                          0 - keys: [adnum]
                          1 - columns: [d.adnum, d.adbin]
                          2 - condition: d.adrelid = c.oid
                          4 - filter: c.relname = 'lp_catalogue_a'
                        
                        Note
                          - operation 2 builds the input that reports fewer rows when it executes and probes the other
                        """);
            }
            {
                final String sql = "SELECT proname,prosrc FROM pg_proc() WHERE proisstrict ORDER BY proname LIMIT 3";
                assertRowsOnly(sql, """
                        proname	prosrc
                        array_recv	array_recv
                        array_recv	array_recv
                        binary_recv	binaryrecv
                        """);
                assertExplain("EXPLAIN " + sql, """
                        QUERY PLAN
                        Encode sort lo: 3
                          keys: [proname]
                            SelectedRecord
                                Filter filter: proisstrict
                                    GenericRecord
                        """, """
                        ------------------------------------------------
                        | Id | Operation           | Table   | Workers |
                        ------------------------------------------------
                        |  0 | Top K               |         |       1 |
                        |  1 | └─Projection        |         |       1 |
                        |* 2 |   └─Filter          |         |       1 |
                        |  3 |     └─Function Scan | pg_proc |       1 |
                        ------------------------------------------------
                        
                          0 - keys: [proname]
                              limit: 3
                          1 - columns: [proname, prosrc]
                          2 - filter: proisstrict
                        """);
            }
            {
                final String sql = "SELECT a.relname,b.relname FROM pg_class a JOIN pg_class b ON a.oid=b.oid "
                        + "WHERE a.relname='lp_catalogue_a'";
                assertRowsOnly(sql, """
                        relname	relname1
                        lp_catalogue_a	lp_catalogue_a
                        """);
                assertExplain("EXPLAIN " + sql, """
                        QUERY PLAN
                        SelectedRecord
                            Hash Join
                              condition: b.oid=a.oid
                                Filter filter: relname='lp_catalogue_a'
                                    pg_class
                                Hash
                                    pg_class
                        """, """
                        -------------------------------------------------
                        | Id | Operation           | Table    | Workers |
                        -------------------------------------------------
                        |  0 | Projection          |          |       1 |
                        |* 1 | └─Hash Join         |          |       1 |
                        |* 2 |   ├─Filter          |          |       1 |
                        |  3 |   │ └─Function Scan | pg_class |       1 |
                        |  4 |   └─Hash Build      |          |       1 |
                        |  5 |     └─Function Scan | pg_class |       1 |
                        -------------------------------------------------
                        
                          0 - columns: [a.relname, b.relname AS relname1]
                          1 - condition: a.oid = b.oid
                          2 - filter: a.relname = 'lp_catalogue_a'
                        """);
            }
            try (RecordCursorFactory factory = compileRetained(
                    "SELECT c.relname,a.attname FROM pg_class c JOIN pg_attribute a ON c.oid=a.attrelid "
                            + "WHERE c.relname='lp_catalogue_a' ORDER BY a.attnum")) {
                assertRowsOnly(factory, "relname\tattname\nlp_catalogue_a\tid\nlp_catalogue_a\tlabel\nlp_catalogue_a\tts\n");
            }
        });
    }

    @Test
    public void testRetainedPgRelationCataloguesRefreshSchema() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_pg_refresh(id INT,label STRING)");
            final int tableId = engine.verifyTableName("lp_pg_refresh").getTableId();
            try (
                    RecordCursorFactory classes = compileRetained(
                            "SELECT relname FROM pg_class() WHERE relname='lp_pg_refresh' ORDER BY relname");
                    RecordCursorFactory attributes = compileRetained(
                            "SELECT attname FROM pg_attribute() WHERE attrelid=" + tableId + " ORDER BY attnum");
                    RecordCursorFactory defaults = compileRetained(
                            "SELECT adnum FROM pg_attrdef() WHERE adrelid=" + tableId + " ORDER BY adnum")
            ) {
                assertRowsOnly(classes, "relname\nlp_pg_refresh\n");
                assertRowsOnly(attributes, "attname\nid\nlabel\n");
                assertRowsOnly(defaults, "adnum\n1\n2\n");
                execute("ALTER TABLE lp_pg_refresh ADD COLUMN qty LONG");
                assertRowsOnly(attributes, "attname\nid\nlabel\nqty\n");
                assertRowsOnly(defaults, "adnum\n1\n2\n3\n");
                assertRowsOnly(attributes, "attname\nid\nlabel\nqty\n");
                execute("ALTER TABLE lp_pg_refresh DROP COLUMN qty");
                assertRowsOnly(attributes, "attname\nid\nlabel\n");
                assertRowsOnly(classes, "relname\nlp_pg_refresh\n");
            }
            execute("DROP TABLE lp_pg_refresh");
        });
    }

    @Test
    public void testRetainedStorageSourcesRefreshPartitionsAndTables() throws Exception {
        assertMemoryLeak(() -> {
            createPartitionTable("lp_meta_refresh", "TIMESTAMP", "000001", "000009");
            final String partitionSql = "SELECT name,numRows,detached,active FROM table_partitions('lp_meta_refresh') ORDER BY name";
            final String storageSql = "SELECT tableName,partitionCount,rowCount FROM table_storage() ORDER BY tableName";
            try (
                    RecordCursorFactory partitions = compileRetained(partitionSql);
                    RecordCursorFactory storage = compileRetained(storageSql)
            ) {
                assertRowsOnly(partitions, "name\tnumRows\tdetached\tactive\n2020-01-01\t1\tfalse\tfalse\n2020-01-02\t1\tfalse\ttrue\n");
                assertRowsOnly(storage, "tableName\tpartitionCount\trowCount\nlp_meta_refresh\t2\t2\n");

                execute("INSERT INTO lp_meta_refresh VALUES(3,'2020-01-02T00:00:01Z'),(4,'2020-01-03T00:00:00Z')");
                execute("CREATE TABLE lp_meta_extra(id INT)");
                execute("INSERT INTO lp_meta_extra VALUES(1)");
                engine.releaseAllWriters();
                assertRowsOnly(partitions, "name\tnumRows\tdetached\tactive\n2020-01-01\t1\tfalse\tfalse\n2020-01-02\t2\tfalse\tfalse\n2020-01-03\t1\tfalse\ttrue\n");
                assertRowsOnly(storage, "tableName\tpartitionCount\trowCount\nlp_meta_extra\t1\t1\nlp_meta_refresh\t3\t4\n");

                execute("ALTER TABLE lp_meta_refresh DETACH PARTITION LIST '2020-01-01'");
                execute("ALTER TABLE lp_meta_refresh DROP PARTITION LIST '2020-01-02'");
                execute("DROP TABLE lp_meta_extra");
                engine.releaseAllWriters();
                assertRowsOnly(partitions, "name\tnumRows\tdetached\tactive\n2020-01-01.detached\t1\ttrue\tfalse\n2020-01-03\t1\tfalse\ttrue\n");
                assertRowsOnly(storage, "tableName\tpartitionCount\trowCount\nlp_meta_refresh\t1\t1\n");
            }
        });
    }

    @Test
    public void testStorageSourceMetadataAndProjection() throws Exception {
        assertMemoryLeak(() -> {
            createPartitionTable("lp_storage_micro", "TIMESTAMP", "000001", "000009");
            execute("CREATE TABLE lp_storage_plain(id INT)");
            execute("INSERT INTO lp_storage_plain VALUES(1),(2),(3)");
            execute("CREATE TABLE lp_storage_wal(id INT,ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO lp_storage_wal VALUES(1,'2020-01-01T00:00:00.000000001Z')");
            drainWalQueue();
            engine.releaseAllWriters();
            assertSourceHeader("SELECT * FROM table_storage() ORDER BY tableName", "tableName\twalEnabled\tpartitionBy\tpartitionCount\trowCount\tdiskSize", 6);
            assertSource("SELECT rowCount,tableName FROM table_storage WHERE walEnabled ORDER BY tableName", """
                    rowCount	tableName
                    1	lp_storage_wal
                    """, 3);
            assertSource("SELECT tableName FROM table_storage() ORDER BY rowCount DESC,tableName LIMIT 2", """
                    tableName
                    lp_storage_plain
                    lp_storage_micro
                    """, 2);
            assertSource("SELECT count() FROM table_storage()", """
                    count
                    3
                    """, 0);
            assertSource("SELECT 7 AS answer FROM table_storage()", """
                    answer
                    7
                    7
                    7
                    """, 0);
            assertExplain("EXPLAIN SELECT * FROM table_storage()", """
                    QUERY PLAN
                    table_storage()
                    """, """
                    ------------------------------------------------
                    | Id | Operation     | Table         | Workers |
                    ------------------------------------------------
                    |  0 | Function Scan | table_storage |       1 |
                    ------------------------------------------------
                    """);
        });
    }

    @Test
    public void testRetainedCataloguesRefreshAfterCompilerClose() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_catalogue_a (id INT)");
            try (
                    RecordCursorFactory tables = compileRetained(
                            "SELECT table_name FROM all_tables() ORDER BY table_name");
                    RecordCursorFactory columns = compileRetained(
                            "SELECT column_name,data_type FROM information_schema.questdb_columns() "
                                    + "WHERE table_name='lp_catalogue_a' ORDER BY ordinal_position");
                    RecordCursorFactory views = compileRetained(
                            "SELECT view_name FROM views() ORDER BY view_name")
            ) {
                assertRowsOnly(tables, "table_name\nlp_catalogue_a\n");
                assertRowsOnly(columns, "column_name\tdata_type\nid\tINT\n");
                assertRowsOnly(views, "view_name\n");

                execute("CREATE TABLE lp_catalogue_b (id LONG)");
                execute("ALTER TABLE lp_catalogue_a ADD COLUMN label STRING");
                execute("CREATE VIEW lp_catalogue_view AS (SELECT id FROM lp_catalogue_a)");
                drainWalAndViewQueues();
                assertRowsOnly(tables, "table_name\nlp_catalogue_a\nlp_catalogue_b\nlp_catalogue_view\n");
                assertRowsOnly(columns, "column_name\tdata_type\nid\tINT\nlabel\tSTRING\n");
                assertRowsOnly(views, "view_name\nlp_catalogue_view\n");

                execute("DROP VIEW lp_catalogue_view");
                drainWalAndViewQueues();
                execute("DROP TABLE lp_catalogue_b");
                execute("ALTER TABLE lp_catalogue_a DROP COLUMN label");
                assertRowsOnly(tables, "table_name\nlp_catalogue_a\n");
                assertRowsOnly(columns, "column_name\tdata_type\nid\tINT\n");
                assertRowsOnly(views, "view_name\n");
            }
            execute("DROP TABLE lp_catalogue_a");
        });
    }

    @Test
    public void testStaticCataloguesAndIndependentOccurrences() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> names = new ObjList<>();
            names.add("pg_namespace");
            names.add("pg_catalog.pg_namespace");
            names.add("pg_database");
            names.add("pg_catalog.pg_database");
            names.add("pg_get_keywords");
            names.add("pg_catalog.pg_get_keywords");
            names.add("pg_extension");
            names.add("pg_catalog.pg_extension");
            names.add("keywords");
            names.add("information_schema.character_sets");
            {
                final int i = 0;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        nspname	oid	xmin	nspowner
                        pg_catalog	11	0	1
                        public	2200	0	1
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        nspname	oid	xmin	nspowner
                        pg_catalog	11	0	1
                        public	2200	0	1
                        """);
            }
            {
                final int i = 1;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        nspname	oid	xmin	nspowner
                        pg_catalog	11	0	1
                        public	2200	0	1
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        nspname	oid	xmin	nspowner
                        pg_catalog	11	0	1
                        public	2200	0	1
                        """);
            }
            {
                final int i = 2;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        oid	datname	datdba	encoding	datcollate	datctype	datistemplate	datallowconn	datconnlimit	datlastsysoid	datfrozenxid	datminmxid	dattablespace	datacl
                        1	qdb	2	0	en_US.UTF-8	en_US.UTF-8	false	true	-1	1	-1	0	3\t
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        oid	datname	datdba	encoding	datcollate	datctype	datistemplate	datallowconn	datconnlimit	datlastsysoid	datfrozenxid	datminmxid	dattablespace	datacl
                        1	qdb	2	0	en_US.UTF-8	en_US.UTF-8	false	true	-1	1	-1	0	3\t
                        """);
            }
            {
                final int i = 3;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        oid	datname	datdba	encoding	datcollate	datctype	datistemplate	datallowconn	datconnlimit	datlastsysoid	datfrozenxid	datminmxid	dattablespace	datacl
                        1	qdb	2	0	en_US.UTF-8	en_US.UTF-8	false	true	-1	1	-1	0	3\t
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        oid	datname	datdba	encoding	datcollate	datctype	datistemplate	datallowconn	datconnlimit	datlastsysoid	datfrozenxid	datminmxid	dattablespace	datacl
                        1	qdb	2	0	en_US.UTF-8	en_US.UTF-8	false	true	-1	1	-1	0	3\t
                        """);
            }
            {
                final int i = 4;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        word	catcode	barelabel	catdesc	baredesc
                        add		false	\t
                        all		false	\t
                        alter		false	\t
                        and		false	\t
                        as		false	\t
                        asc		false	\t
                        asof		false	\t
                        backup		false	\t
                        between		false	\t
                        by		false	\t
                        cache		false	\t
                        capacity		false	\t
                        case		false	\t
                        cast		false	\t
                        column		false	\t
                        columns		false	\t
                        copy		false	\t
                        create		false	\t
                        cross		false	\t
                        database		false	\t
                        default		false	\t
                        delete		false	\t
                        desc		false	\t
                        distinct		false	\t
                        drop		false	\t
                        else		false	\t
                        end		false	\t
                        except		false	\t
                        exists		false	\t
                        fill		false	\t
                        foreign		false	\t
                        from		false	\t
                        grant		false	\t
                        group		false	\t
                        having		false	\t
                        header		false	\t
                        if		false	\t
                        in		false	\t
                        index		false	\t
                        inner		false	\t
                        insert		false	\t
                        intersect		false	\t
                        into		false	\t
                        isolation		false	\t
                        join		false	\t
                        key		false	\t
                        latest		false	\t
                        left		false	\t
                        level		false	\t
                        limit		false	\t
                        lock		false	\t
                        lt		false	\t
                        nan		false	\t
                        natural		false	\t
                        nocache		false	\t
                        none		false	\t
                        not		false	\t
                        null		false	\t
                        on		false	\t
                        only		false	\t
                        or		false	\t
                        order		false	\t
                        outer		false	\t
                        over		false	\t
                        partition		false	\t
                        primary		false	\t
                        references		false	\t
                        rename		false	\t
                        repair		false	\t
                        right		false	\t
                        sample		false	\t
                        select		false	\t
                        show		false	\t
                        splice		false	\t
                        system		false	\t
                        table		false	\t
                        tables		false	\t
                        then		false	\t
                        to		false	\t
                        transaction		false	\t
                        truncate		false	\t
                        type		false	\t
                        union		false	\t
                        unlock		false	\t
                        update		false	\t
                        values		false	\t
                        when		false	\t
                        where		false	\t
                        window		false	\t
                        with		false	\t
                        writer		false	\t
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        word	catcode	barelabel	catdesc	baredesc
                        add		false	\t
                        all		false	\t
                        alter		false	\t
                        and		false	\t
                        as		false	\t
                        asc		false	\t
                        asof		false	\t
                        backup		false	\t
                        between		false	\t
                        by		false	\t
                        cache		false	\t
                        capacity		false	\t
                        case		false	\t
                        cast		false	\t
                        column		false	\t
                        columns		false	\t
                        copy		false	\t
                        create		false	\t
                        cross		false	\t
                        database		false	\t
                        default		false	\t
                        delete		false	\t
                        desc		false	\t
                        distinct		false	\t
                        drop		false	\t
                        else		false	\t
                        end		false	\t
                        except		false	\t
                        exists		false	\t
                        fill		false	\t
                        foreign		false	\t
                        from		false	\t
                        grant		false	\t
                        group		false	\t
                        having		false	\t
                        header		false	\t
                        if		false	\t
                        in		false	\t
                        index		false	\t
                        inner		false	\t
                        insert		false	\t
                        intersect		false	\t
                        into		false	\t
                        isolation		false	\t
                        join		false	\t
                        key		false	\t
                        latest		false	\t
                        left		false	\t
                        level		false	\t
                        limit		false	\t
                        lock		false	\t
                        lt		false	\t
                        nan		false	\t
                        natural		false	\t
                        nocache		false	\t
                        none		false	\t
                        not		false	\t
                        null		false	\t
                        on		false	\t
                        only		false	\t
                        or		false	\t
                        order		false	\t
                        outer		false	\t
                        over		false	\t
                        partition		false	\t
                        primary		false	\t
                        references		false	\t
                        rename		false	\t
                        repair		false	\t
                        right		false	\t
                        sample		false	\t
                        select		false	\t
                        show		false	\t
                        splice		false	\t
                        system		false	\t
                        table		false	\t
                        tables		false	\t
                        then		false	\t
                        to		false	\t
                        transaction		false	\t
                        truncate		false	\t
                        type		false	\t
                        union		false	\t
                        unlock		false	\t
                        update		false	\t
                        values		false	\t
                        when		false	\t
                        where		false	\t
                        window		false	\t
                        with		false	\t
                        writer		false	\t
                        """);
            }
            {
                final int i = 5;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        word	catcode	barelabel	catdesc	baredesc
                        add		false	\t
                        all		false	\t
                        alter		false	\t
                        and		false	\t
                        as		false	\t
                        asc		false	\t
                        asof		false	\t
                        backup		false	\t
                        between		false	\t
                        by		false	\t
                        cache		false	\t
                        capacity		false	\t
                        case		false	\t
                        cast		false	\t
                        column		false	\t
                        columns		false	\t
                        copy		false	\t
                        create		false	\t
                        cross		false	\t
                        database		false	\t
                        default		false	\t
                        delete		false	\t
                        desc		false	\t
                        distinct		false	\t
                        drop		false	\t
                        else		false	\t
                        end		false	\t
                        except		false	\t
                        exists		false	\t
                        fill		false	\t
                        foreign		false	\t
                        from		false	\t
                        grant		false	\t
                        group		false	\t
                        having		false	\t
                        header		false	\t
                        if		false	\t
                        in		false	\t
                        index		false	\t
                        inner		false	\t
                        insert		false	\t
                        intersect		false	\t
                        into		false	\t
                        isolation		false	\t
                        join		false	\t
                        key		false	\t
                        latest		false	\t
                        left		false	\t
                        level		false	\t
                        limit		false	\t
                        lock		false	\t
                        lt		false	\t
                        nan		false	\t
                        natural		false	\t
                        nocache		false	\t
                        none		false	\t
                        not		false	\t
                        null		false	\t
                        on		false	\t
                        only		false	\t
                        or		false	\t
                        order		false	\t
                        outer		false	\t
                        over		false	\t
                        partition		false	\t
                        primary		false	\t
                        references		false	\t
                        rename		false	\t
                        repair		false	\t
                        right		false	\t
                        sample		false	\t
                        select		false	\t
                        show		false	\t
                        splice		false	\t
                        system		false	\t
                        table		false	\t
                        tables		false	\t
                        then		false	\t
                        to		false	\t
                        transaction		false	\t
                        truncate		false	\t
                        type		false	\t
                        union		false	\t
                        unlock		false	\t
                        update		false	\t
                        values		false	\t
                        when		false	\t
                        where		false	\t
                        window		false	\t
                        with		false	\t
                        writer		false	\t
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        word	catcode	barelabel	catdesc	baredesc
                        add		false	\t
                        all		false	\t
                        alter		false	\t
                        and		false	\t
                        as		false	\t
                        asc		false	\t
                        asof		false	\t
                        backup		false	\t
                        between		false	\t
                        by		false	\t
                        cache		false	\t
                        capacity		false	\t
                        case		false	\t
                        cast		false	\t
                        column		false	\t
                        columns		false	\t
                        copy		false	\t
                        create		false	\t
                        cross		false	\t
                        database		false	\t
                        default		false	\t
                        delete		false	\t
                        desc		false	\t
                        distinct		false	\t
                        drop		false	\t
                        else		false	\t
                        end		false	\t
                        except		false	\t
                        exists		false	\t
                        fill		false	\t
                        foreign		false	\t
                        from		false	\t
                        grant		false	\t
                        group		false	\t
                        having		false	\t
                        header		false	\t
                        if		false	\t
                        in		false	\t
                        index		false	\t
                        inner		false	\t
                        insert		false	\t
                        intersect		false	\t
                        into		false	\t
                        isolation		false	\t
                        join		false	\t
                        key		false	\t
                        latest		false	\t
                        left		false	\t
                        level		false	\t
                        limit		false	\t
                        lock		false	\t
                        lt		false	\t
                        nan		false	\t
                        natural		false	\t
                        nocache		false	\t
                        none		false	\t
                        not		false	\t
                        null		false	\t
                        on		false	\t
                        only		false	\t
                        or		false	\t
                        order		false	\t
                        outer		false	\t
                        over		false	\t
                        partition		false	\t
                        primary		false	\t
                        references		false	\t
                        rename		false	\t
                        repair		false	\t
                        right		false	\t
                        sample		false	\t
                        select		false	\t
                        show		false	\t
                        splice		false	\t
                        system		false	\t
                        table		false	\t
                        tables		false	\t
                        then		false	\t
                        to		false	\t
                        transaction		false	\t
                        truncate		false	\t
                        type		false	\t
                        union		false	\t
                        unlock		false	\t
                        update		false	\t
                        values		false	\t
                        when		false	\t
                        where		false	\t
                        window		false	\t
                        with		false	\t
                        writer		false	\t
                        """);
            }
            {
                final int i = 6;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        oid	extname	extowner	extnamespace	extrelocatable	extversion	extconfig	extcondition
                        1	questdb	1	1	false	[DEVELOPMENT]	\t
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        oid	extname	extowner	extnamespace	extrelocatable	extversion	extconfig	extcondition
                        1	questdb	1	1	false	[DEVELOPMENT]	\t
                        """);
            }
            {
                final int i = 7;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        oid	extname	extowner	extnamespace	extrelocatable	extversion	extconfig	extcondition
                        1	questdb	1	1	false	[DEVELOPMENT]	\t
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        oid	extname	extowner	extnamespace	extrelocatable	extversion	extconfig	extcondition
                        1	questdb	1	1	false	[DEVELOPMENT]	\t
                        """);
            }
            {
                final int i = 8;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        keyword
                        add
                        all
                        alter
                        and
                        as
                        asc
                        asof
                        backup
                        between
                        by
                        cache
                        capacity
                        case
                        cast
                        column
                        columns
                        copy
                        create
                        cross
                        database
                        default
                        delete
                        desc
                        distinct
                        drop
                        else
                        end
                        except
                        exists
                        fill
                        foreign
                        from
                        grant
                        group
                        having
                        header
                        if
                        in
                        index
                        inner
                        insert
                        intersect
                        into
                        isolation
                        join
                        key
                        latest
                        left
                        level
                        limit
                        lock
                        lt
                        nan
                        natural
                        nocache
                        none
                        not
                        null
                        on
                        only
                        or
                        order
                        outer
                        over
                        partition
                        primary
                        references
                        rename
                        repair
                        right
                        sample
                        select
                        show
                        splice
                        system
                        table
                        tables
                        then
                        to
                        transaction
                        truncate
                        type
                        union
                        unlock
                        update
                        values
                        when
                        where
                        window
                        with
                        writer
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        keyword
                        add
                        all
                        alter
                        and
                        as
                        asc
                        asof
                        backup
                        between
                        by
                        cache
                        capacity
                        case
                        cast
                        column
                        columns
                        copy
                        create
                        cross
                        database
                        default
                        delete
                        desc
                        distinct
                        drop
                        else
                        end
                        except
                        exists
                        fill
                        foreign
                        from
                        grant
                        group
                        having
                        header
                        if
                        in
                        index
                        inner
                        insert
                        intersect
                        into
                        isolation
                        join
                        key
                        latest
                        left
                        level
                        limit
                        lock
                        lt
                        nan
                        natural
                        nocache
                        none
                        not
                        null
                        on
                        only
                        or
                        order
                        outer
                        over
                        partition
                        primary
                        references
                        rename
                        repair
                        right
                        sample
                        select
                        show
                        splice
                        system
                        table
                        tables
                        then
                        to
                        transaction
                        truncate
                        type
                        union
                        unlock
                        update
                        values
                        when
                        where
                        window
                        with
                        writer
                        """);
            }
            {
                final int i = 9;
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + "() ORDER BY 1", """
                        character_set_catalog	character_set_schema	character_set_name	character_repertoire	form_of_use	default_collate_catalog	default_collate_schema	default_collate_name\s
                        		UTF8	UCS	UTF8	public	public	en_US.utf8
                        """);
                assertRowsOnly("SELECT * FROM " + names.getQuick(i) + " ORDER BY 1", """
                        character_set_catalog	character_set_schema	character_set_name	character_repertoire	form_of_use	default_collate_catalog	default_collate_schema	default_collate_name\s
                        		UTF8	UCS	UTF8	public	public	en_US.utf8
                        """);
            }
            assertRowsOnly(
                    "SELECT p.nspname AS name,p.oid+1 AS next_id FROM pg_catalog.pg_namespace p WHERE p.oid>0 ORDER BY next_id DESC LIMIT 1",
                    """
                            name	next_id
                            public	2201
                            """
            );
            assertRowsOnly(
                    "SELECT a.nspname AS a,b.nspname AS b FROM pg_namespace() a CROSS JOIN pg_namespace() b ORDER BY a,b",
                    """
                            a	b
                            pg_catalog	pg_catalog
                            pg_catalog	public
                            public	pg_catalog
                            public	public
                            """
            );
            assertRowsOnly("SELECT count() FROM pg_database()", """
                    count
                    1
                    """);
            assertRowsOnly("SELECT 7 AS answer FROM pg_database()", """
                    answer
                    7
                    """);
        });
    }

    @Test
    public void testTableNamesStillTakePrecedence() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE pg_database (id INT)");
            execute("INSERT INTO pg_database VALUES (42)");
            assertRowsOnly("SELECT id FROM pg_database", """
                    id
                    42
                    """);
            assertRowsOnly("SELECT datname FROM pg_database()", """
                    datname
                    qdb
                    """);
            assertRowsOnly("SELECT datname FROM pg_catalog.pg_database", """
                    datname
                    qdb
                    """);
        });
    }

    private void assertSource(String sql, String expected, int sourceColumnCount) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            assertSourceColumnCount(sql, compiler, sourceColumnCount);
            assertRowsOnly(factory, expected);
        }
    }

    private void assertSourceColumnCount(String sql, SqlCompilerImpl compiler, int sourceColumnCount) {
        if (sourceColumnCount >= 0) {
            LogicalPlan source = compiler.getPlanForTesting();
            while (source.inputCount() > 0) {
                source = source.inputAt(0);
            }
            Assert.assertTrue(sql, source instanceof FunctionSourcePlan);
            Assert.assertEquals(sql, sourceColumnCount, source.getOutput().getColumnCount());
        }
    }

    private void assertExplain(String explainSql, String legacyPlan, String batchPlan) throws Exception {
        assertQuery(explainSql)
                .noLeakCheck()
                .inferRandomAccess()
                .inferTimestamp()
                .sizeMayVary()
                .withBatchPlan(batchPlan)
                .returns(sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? "QUERY PLAN\n" + batchPlan : legacyPlan);
    }

    private void assertSourceHeader(String sql, String expectedColumns, int sourceColumnCount) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            assertSourceColumnCount(sql, compiler, sourceColumnCount);
            final RecordMetadata metadata = factory.getMetadata();
            final StringSink columns = new StringSink();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (i > 0) {
                    columns.put('\t');
                }
                columns.put(metadata.getColumnName(i));
            }
            TestUtils.assertEquals(expectedColumns, columns);
            Assert.assertEquals(-1, metadata.getTimestampIndex());
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(sql, cursor.hasNext());
            }
        }
    }

    private void assertPartitionMetadata(String table, int timestampType) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            try (RecordCursorFactory factory = compiler.compile("SELECT * FROM table_partitions('" + table + "')", sqlExecutionContext).getRecordCursorFactory()) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(21, metadata.getColumnCount());
                Assert.assertEquals(-1, metadata.getTimestampIndex());
                Assert.assertEquals(timestampType, metadata.getColumnType(3));
                Assert.assertEquals(timestampType, metadata.getColumnType(4));
            }
        }
    }

    private RecordCursorFactory compileRetained(String sql) throws Exception {
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            final RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory();
            try {
                try (RecordCursorFactory ignored = compiler.compile("SELECT missing FROM pg_namespace()", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.fail("expected invalid column");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column");
                }
                try (RecordCursorFactory other = compiler.compile("SELECT 7 AS answer FROM pg_database()", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(other, "answer\n7\n");
                }
                compiler.clear();
                return factory;
            } catch (Throwable th) {
                Misc.free(factory, th);
                throw th;
            }
        }
    }

    private void createTables() throws Exception {
        execute("CREATE TABLE lp_catalogue_a (id INT,label STRING,ts TIMESTAMP) TIMESTAMP(ts)");
        execute("CREATE TABLE lp_catalogue_b (id LONG)");
    }

    private void createPartitionTable(String table, String timestampType, String firstFraction, String secondFraction) throws Exception {
        execute("CREATE TABLE " + table + "(id INT,ts " + timestampType + ") TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO " + table + " VALUES(1,'2020-01-01T00:00:00." + firstFraction
                + "Z'),(2,'2020-01-02T00:00:00." + secondFraction + "Z')");
        engine.releaseAllWriters();
    }

    private String cursorError(RecordCursorFactory factory, Class<? extends RuntimeException> type) throws Exception {
        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
            throw new AssertionError("expected " + type.getSimpleName());
        } catch (RuntimeException e) {
            Assert.assertEquals(type, e.getClass());
            return ((FlyweightMessageContainer) e).getFlyweightMessage().toString();
        }
    }
}
