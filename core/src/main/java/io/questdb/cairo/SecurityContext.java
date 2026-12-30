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

package io.questdb.cairo;

import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

@SuppressWarnings("unused")
public interface SecurityContext extends Mutable {
    // Implementations are free to define unique authentication types.
    // The user authenticated with credentials.
    byte AUTH_TYPE_CREDENTIALS = 1;
    // The user authenticated with a JWK token.
    byte AUTH_TYPE_JWK_TOKEN = 2;
    // The user is not authenticated.
    // Either tried to authenticate and failed, or did not try to authenticate at all.
    byte AUTH_TYPE_NONE = 0;

    /**
     * Returns the security context for work that goes on after the statement that started it has
     * answered, such as an export or import that {@code COPY} queues. The next statement on the
     * connection may assume or leave a service account, which changes this context while the work
     * still needs it. The returned context keeps the identity this one has now, and checks its
     * permissions whenever the work asks.
     * <p>
     * The default returns this context, which suits only a context whose identity never changes.
     * Implementations that support {@link #assumeServiceAccount(CharSequence)} must override it.
     */
    default SecurityContext asBackgroundContext() {
        return this;
    }

    /**
     * Returns the security context to use during SQL validation, i.e. syntax-only
     * compilation that must not enforce authorization. The default returns an
     * allow-all context, which is sufficient for open-source builds; implementations
     * that enforce permissions return a view that skips authorization while
     * preserving identity information.
     */
    default SecurityContext asValidationContext() {
        return AllowAllSecurityContext.INSTANCE;
    }

    /**
     * Runs as the service account from now on, as {@code ASSUME SERVICE ACCOUNT} does:
     * {@link #getPrincipal()} returns the account, and the context checks permissions against it,
     * until {@link #exitServiceAccount(CharSequence)}. Implementations check that the account exists
     * and is enabled, and that the session principal may assume it.
     * <p>
     * The default refuses: service accounts are part of access control, which only QuestDB Enterprise
     * has.
     *
     * @param serviceAccountName name of the service account to run as
     * @throws CairoException when the context cannot run as the account. An authorization error, or a
     *                        {@link CairoException#serviceAccountRefusal()}, answers for the account:
     *                        the principal may not run as it. Any other error means that the context
     *                        could not tell, and that the same call may pass later.
     */
    default void assumeServiceAccount(CharSequence serviceAccountName) {
        throw CairoException.authorization().put("service accounts are only available in QuestDB Enterprise");
    }

    /**
     * Checks the ALTER MATERIALIZED VIEW permission on the view, which ALTER MATERIALIZED VIEW ... AS requires to
     * replace the view's SQL and, with WITH BASE, its base table. The statement also compiles the new SQL under this
     * context, which checks SELECT on every table the SQL reads.
     */
    void authorizeAlterMatView(TableToken tableToken);

    void authorizeAlterMatViewSetRefreshLimit(TableToken tableToken);

    void authorizeAlterMatViewSetRefreshType(TableToken tableToken);

    void authorizeAlterTableAddColumn(TableToken tableToken);

    void authorizeAlterTableAddIndex(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeAlterTableAlterColumnCache(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeAlterTableAlterColumnType(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeAlterTableAlterSymbolCapacity(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeAlterTableAttachPartition(TableToken tableToken);

    void authorizeAlterTableConvertPartitionToNative(TableToken tableToken);

    void authorizeAlterTableConvertPartitionToParquet(TableToken tableToken);

    void authorizeAlterTableDedupDisable(TableToken tableToken);

    void authorizeAlterTableDedupEnable(TableToken tableToken);

    void authorizeAlterTableDetachPartition(TableToken tableToken);

    void authorizeAlterTableDropColumn(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeAlterTableDropIndex(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeAlterTableDropPartition(TableToken tableToken);

    // the names are pairs from-to
    void authorizeAlterTableRenameColumn(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeAlterTableSetFormat(TableToken tableToken);

    void authorizeAlterTableSetParam(TableToken tableToken);

    void authorizeAlterTableSetParquetSettings(TableToken tableToken);

    void authorizeAlterTableSetType(TableToken tableToken);

    void authorizeAlterView(TableToken tableToken);

    /**
     * Authorizes marking a view audited, or removing that marking. Audited views are an Enterprise
     * feature, so the default refuses rather than silently permitting a compliance control that
     * nothing downstream would enforce.
     */
    default void authorizeAuditView() {
        throw CairoException.authorization().put("audited views are only available in QuestDB Enterprise").setCacheable(true);
    }

    /**
     * Authorizes the owner of a table or a column that ingestion is about to auto-create, i.e. the entity
     * the {@link DdlListener} grants the new object to, see {@link #getAutoCreateOwner()}. QWP ingestion
     * calls it right before it auto-creates a table or adds a column, so that a refusal leaves nothing
     * behind: a new column commits before the listener grants it.
     * <p>
     * Implementations with access control re-check the owner named via
     * {@link #setAutoCreateOwner(CharSequence)}, since the ACL may have changed since the owner was named,
     * and refuse a principal that cannot own the objects itself and named no owner, such as an external
     * user. The default accepts, since a context without access control records no owner.
     *
     * @throws CairoException an authorization error when the owner is not allowed
     */
    default void authorizeAutoCreateOwner() {
    }

    void authorizeCopyCancel(SecurityContext cancellingSecurityContext);

    void authorizeDatabaseBackup();

    void authorizeDatabaseSnapshot();

    void authorizeHttp();

    void authorizeInsert(TableToken tableToken);

    void authorizeLineTcp();

    void authorizeLiveViewCreate();

    void authorizeLiveViewDrop(TableToken tableToken);

    void authorizeMatViewCreate();

    void authorizeMatViewDrop(TableToken tableToken);

    void authorizeMatViewRefresh(TableToken tableToken);

    void authorizePGWire();

    /**
     * Authorizes {@code ALTER TABLE ... REBASE WAL}. REBASE WAL is destructive: it discards pending WAL
     * (including queued structural changes), mints a fresh tableId and drops the old directory. It is
     * therefore gated behind system-admin privilege rather than the table-level RESUME WAL grant, so by
     * default it delegates to {@link #authorizeSystemAdmin()}.
     */
    default void authorizeRebaseWal(TableToken tableToken) {
        authorizeSystemAdmin();
    }

    void authorizeResumeWal(TableToken tableToken);

    void authorizeSelect(ViewDefinition viewDefinition);

    void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeSelectOnAnyColumn(TableToken tableToken);

    void authorizeSettings();

    void authorizeSqlEngineAdmin();

    default void authorizeSuspendWal(TableToken tableToken) {
        authorizeResumeWal(tableToken);
    }

    void authorizeSystemAdmin();

    void authorizeTableCreate();

    default void authorizeTableCreate(int tableKind) {
        switch (tableKind) {
            case TableUtils.TABLE_KIND_REGULAR_TABLE:
                authorizeTableCreate();
                break;
            case TableUtils.TABLE_KIND_TEMP_PARQUET_EXPORT:
                // Allowed even in read-only mode
                return;
            default:
                throw new UnsupportedOperationException("Unsupported table kind: " + tableKind);
        }
    }


    void authorizeTableDrop(TableToken tableToken);

    // columnNames - empty means all indexed columns
    void authorizeTableReindex(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeTableRename(TableToken tableToken);

    void authorizeTableTruncate(TableToken tableToken);

    void authorizeTableUpdate(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames);

    void authorizeTableVacuum(TableToken tableToken);

    void authorizeViewCompile(TableToken tableToken);

    void authorizeViewCreate();

    void authorizeViewDrop(TableToken tableToken);

    /**
     * Should throw an exception if:
     * - logged in as a user and the user has been disabled, or it has no permissions to connect via the endpoint used,
     * - logged in as a service account and the service account has been disabled, or it has no permissions to connect via the endpoint used,
     * - logged in as a user, then assumed a service account and either the user or the service account has been disabled,
     * or either the user or the service account has no permissions to connect via the endpoint used,
     * or access to the service account has been revoked from the user
     */
    void checkEntityEnabled();

    /**
     * Clears per-statement state stored in the security context, e.g. entity defined by OWNED BY clause.
     */
    @Override
    default void clear() {
        // no-op
    }

    /**
     * Stops running as the service account that {@link #assumeServiceAccount(CharSequence)} assumed, as
     * {@code EXIT SERVICE ACCOUNT} does: {@link #getPrincipal()} returns the session principal again.
     * <p>
     * The default refuses, since the context never assumes an account, see
     * {@link #assumeServiceAccount(CharSequence)}.
     *
     * @param serviceAccountName name of the assumed service account
     * @throws CairoException when the context does not run as that account
     */
    default void exitServiceAccount(CharSequence serviceAccountName) {
        throw CairoException.authorization().put("service accounts are only available in QuestDB Enterprise");
    }

    default CharSequence getAssumedServiceAccount() {
        final CharSequence principal = getPrincipal();
        final CharSequence sessionPrincipal = getSessionPrincipal();
        return sessionPrincipal == null || sessionPrincipal.equals(principal) ? null : principal;
    }

    /**
     * The principal to record as owner when this context auto-creates a database object during
     * ingestion (e.g. ILP auto-creates a table or column), or {@code null} when this context carries no
     * ACL identity that should receive an owner grant. Defaults to {@link #getPrincipal()}. Contexts that
     * support {@link #setAutoCreateOwner(CharSequence)} return the owner named there instead.
     * <p>
     * The identity-less allow-all / read-only contexts the ILP line-ACL bypass hands out still report a
     * default principal from {@link #getPrincipal()} (so {@code current_user()} stays coherent), but they
     * are not an ACL identity. Returning {@code null} here keeps anonymous ingestion from granting object
     * ownership to a real ACL user who merely shares that default name (e.g. after the built-in admin is
     * renamed). The full ACL contexts keep the default, so an authenticated ingesting user still owns what
     * it auto-creates. It exists as a separate accessor because it is carried across the ILP I/O-to-writer
     * thread hand-off, where only a serialized string survives and the originating context is gone.
     */
    default CharSequence getAutoCreateOwner() {
        return getPrincipal();
    }

    /**
     * User account used for permission checks, i.e. the session user account
     * or the service account defined by an executed ASSUME statement.
     */
    CharSequence getPrincipal();

    /**
     * Returns the scope within which the select caches may share a compiled statement, or
     * {@code null} when every context returning {@code null} may share it. Statements compile
     * against the objects the principal may see (see {@link #isTableVisible(TableToken)}), and a
     * compiled statement discloses metadata without executing (the PostgreSQL wire protocol
     * describes its result columns), so principals that may see different objects must not share
     * statements. The returned value must be immutable, since the caches keep it as part of the key.
     */
    default @Nullable CharSequence getSelectCacheScope() {
        return null;
    }

    /**
     * User account used in initial authentication, i.e. to start the session.
     */
    default CharSequence getSessionPrincipal() {
        return getPrincipal();
    }

    /**
     * User account is stored in an external system, e.g. OpenID Connect provider.
     */
    default boolean isExternal() {
        return false;
    }

    default boolean isQueryCancellationAllowed() {
        return true;
    }

    /**
     * Returns whether {@link #authorizeSelect(ViewDefinition)} passes for the view, without throwing. A read that sets
     * an OVERRIDABLE variable of a view through another view takes the columns the inner view lends every read only
     * when the principal may read the inner view, see {@link TableReadAuthorizer}, which asks only about an inner view
     * whose columns the read needs. The default asks
     * {@link #authorizeSelect(ViewDefinition)}, so a context that overrides that method answers in step, and it
     * answers false on any error that method throws.
     */
    default boolean isSelectAuthorized(ViewDefinition viewDefinition) {
        try {
            authorizeSelect(viewDefinition);
            return true;
        } catch (CairoException e) {
            return false;
        }
    }

    boolean isSystemAdmin();

    /**
     * Returns whether the principal may learn that the object exists and read its schema, i.e.
     * see it in catalogue queries (tables(), information_schema, pg_catalog, ...) and resolve it
     * by name in statements that disclose metadata (SHOW CREATE, SHOW COLUMNS, SELECT, ...).
     * Callers treat an invisible object exactly like a non-existent one, so it must not leak
     * through error messages either.
     * <p>
     * The token may denote a table, a view, a materialized view or a live view. Visibility grants
     * nothing by itself: operations on a visible object are still authorized as usual. Callers
     * must evaluate it with the security context of the current execution, never with the one a
     * compiled factory was built with, because compiled factories are cached and shared across
     * principals. Implementations must not throw to signal an ordinary "not visible" outcome.
     * <p>
     * The default makes every object visible, which is correct for contexts that have no
     * per-object permissions.
     */
    default boolean isTableVisible(TableToken tableToken) {
        return true;
    }

    /**
     * WAL diagnostics may expose protected tables to operators allowed to recover them without
     * making those tables visible in ordinary catalogues or SELECT statements.
     */
    default boolean isWalTableVisible(TableToken tableToken) {
        return isTableVisible(tableToken);
    }

    /**
     * Makes {@code ownerName} the owner of every table and column this context auto-creates during
     * ingestion, for the lifetime of the context, the way the OWNED BY clause does for a single SQL
     * statement: the {@link DdlListener} grants the new objects to the owner instead of the principal, see
     * {@link #getAutoCreateOwner()}. The owner is checked like OWNED BY, so the call throws when the
     * principal may not name it. Unlike the OWNED BY state, {@link #clear()} leaves it in place.
     * <p>
     * The default refuses: object ownership is part of access control, which only QuestDB Enterprise has.
     *
     * @param ownerName name of the entity to own the objects this context auto-creates
     * @throws CairoException when this context does not support an owner, or an authorization error when
     *                        the owner is not allowed
     */
    default void setAutoCreateOwner(@NotNull CharSequence ownerName) {
        throw CairoException.nonCritical().put("the owner of auto-created tables and columns can only be set in QuestDB Enterprise");
    }
}
