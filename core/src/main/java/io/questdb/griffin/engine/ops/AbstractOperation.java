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

package io.questdb.griffin.engine.ops;

import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.AsyncWriterCommand;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.tasks.TableWriterTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public abstract class AbstractOperation implements AsyncWriterCommand, QuietCloseable {
    private static final long NO_CORRELATION_ID = -1L;
    @Nullable
    SecurityContext securityContext;
    @Nullable
    SqlExecutionContext sqlExecutionContext;
    @Nullable
    CharSequence sqlText;
    int tableNamePosition;
    @Nullable
    TableToken tableToken;
    private String cmdName;
    private int cmdType;
    private long correlationId;
    private boolean isAuthorized;
    private int tableId;
    private long tableVersion;

    /**
     * Rolls back side effects acquired by {@link #beforeApply()} when execution fails before the
     * operation commits. Runs outside table writer and role-switch locks. Does nothing by default.
     */
    public void abortApply() {
    }

    /**
     * Authorizes the operation against the current security context, at most once per
     * {@link #withContext(SqlExecutionContext)} / {@link #withSecurityContext(SecurityContext)}
     * binding. Cached operations must be re-authorized on every execution.
     */
    public final void authorize() {
        if (isAuthorized) {
            return;
        }
        authorize0();
        isAuthorized = true;
    }

    /**
     * Clears any cached authorization result and re-authorizes the operation against the current
     * security context. Used inside the role-switch fence for WAL-bypass operations whose initial
     * authorization ran before the fence, so a concurrent role switch is enforced against the live
     * security context.
     */
    public final void reauthorize() {
        isAuthorized = false;
        authorize0();
        isAuthorized = true;
    }

    /**
     * Performs the operation-specific authorization check against {@link #securityContext}.
     */
    protected abstract void authorize0();

    /**
     * Prepares one execution of the operation, on the thread that executes it, before the dispatcher takes
     * the table's writer and the role-switch fence: the place for work that must not hold them up, such as
     * I/O. Runs once per execution, so an operation compiled but never executed prepares nothing. Throws to
     * fail the execution. Does nothing by default.
     */
    public void beforeApply() {
    }

    public void clearCommandCorrelationId() {
        setCommandCorrelationId(NO_CORRELATION_ID);
    }

    public void clearSecurityContext() {
        isAuthorized = false;
        securityContext = Misc.clear(securityContext);
    }

    @Override
    public void close() {
        // todo: temporary fix, until a proper lifecycle around CompiledQuery
        // is implemented
//        this.tableToken = null;
    }

    @Override
    public int getCmdType() {
        return cmdType;
    }

    @Override
    public String getCommandName() {
        return cmdName;
    }

    @Override
    public long getCorrelationId() {
        return correlationId;
    }

    public @Nullable SqlExecutionContext getSqlExecutionContext() {
        return sqlExecutionContext;
    }

    public @Nullable CharSequence getSqlText() {
        return sqlText;
    }

    @Override
    public int getTableId() {
        return tableId;
    }

    @Override
    public int getTableNamePosition() {
        return tableNamePosition;
    }

    @Override
    public @NotNull TableToken getTableToken() {
        assert tableToken != null : "initialized operation";
        return tableToken;
    }

    @Override
    public long getTableVersion() {
        return tableVersion;
    }

    public boolean isForceWalBypass() {
        return false;
    }

    /**
     * Whether this operation may bypass the WAL and apply directly to the table (like
     * {@code FORCE DROP PARTITION}) when the table is hard-suspended. Lets maintenance run on a
     * frozen table that otherwise denies WAL writes. Data writes (e.g. UPDATE) return false.
     */
    public boolean isForceableWhenSuspended() {
        return false;
    }

    public boolean isSharedAsync() {
        return false;
    }

    @Override
    public void serialize(TableWriterTask task) {
        task.of(cmdType, tableId, tableToken);
        task.setInstance(correlationId);
    }

    @Override
    public void setCommandCorrelationId(long correlationId) {
        this.correlationId = correlationId;
    }

    public void withContext(@NotNull SqlExecutionContext sqlExecutionContext) {
        this.isAuthorized = false;
        this.sqlExecutionContext = sqlExecutionContext;
        this.securityContext = sqlExecutionContext.getSecurityContext();
    }

    public void withSecurityContext(@Nullable SecurityContext securityContext) {
        this.isAuthorized = false;
        this.securityContext = securityContext;
    }

    public void withSqlStatement(CharSequence sqlStatement) {
        this.sqlText = sqlStatement;
    }

    void init(
            int cmdType,
            String cmdName,
            TableToken tableToken,
            int tableId,
            long tableVersion,
            int tableNamePosition
    ) {
        this.isAuthorized = false;
        this.cmdType = cmdType;
        this.cmdName = cmdName;
        this.tableToken = tableToken;
        this.tableId = tableId;
        this.tableVersion = tableVersion;
        this.tableNamePosition = tableNamePosition;
        this.correlationId = NO_CORRELATION_ID;
    }
}
