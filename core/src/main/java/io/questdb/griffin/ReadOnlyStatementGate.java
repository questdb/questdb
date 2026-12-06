/*******************************************************************************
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

package io.questdb.griffin;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.OperationCodes;
import io.questdb.griffin.engine.ops.GenericDropOperation;
import io.questdb.griffin.engine.ops.Operation;

/**
 * Single source of truth for the per-statement read-only boundary gate the pg-wire
 * ({@code PGPipelineEntry}) and HTTP /exec ({@code JsonQueryProcessor}) paths apply when the
 * engine reports {@code isReadOnlyMode()}.
 * <p>
 * The gate flips to true as the FIRST step of an in-place PRIMARY-to-REPLICA switch cascade,
 * before the security-context factory swaps to the replica side. A write or DDL submitted on a
 * connection authorized while the node was still PRIMARY would otherwise be executed and land on a
 * node that is already demoting (its WAL uploader may have closed), losing the write once the node
 * settles as a replica. Re-checking the live engine state per statement closes that window.
 * <p>
 * The set must cover EVERY state-mutating statement type, because nothing behind the gate refuses
 * writes: {@code isReadOnlyMode()} is not enforced at the engine/writer level, and a connection
 * authorized while the node was PRIMARY keeps a read-write security context across the demote, so
 * steady-state read-only security contexts do not apply to it. A type omitted here falls through to
 * the protocol's default execute path and mutates a demoting node (write-loss).
 * <p>
 * Keeping this predicate in one place removes the lockstep-by-comment maintenance burden the two
 * verbatim {@code ||}-chains in the pg-wire and HTTP gates previously carried -- the drift that
 * burden invited is precisely what let the pg-wire COMMIT path slip the fence.
 * <p>
 * CREATE_USER/ALTER_USER are intentionally NOT listed: they are ACL ops gated by the enterprise ACL
 * permission layer, not the table-write class this gate covers.
 * <p>
 * The local-maintenance verbs (REPAIR, VACUUM, and snapshot/checkpoint operations) are also
 * intentionally NOT listed: a read-only replica still runs them as a deliberate replica-admin
 * allow-list. They rebuild local on-disk artifacts (indexes, partition layout, checkpoints) that the
 * replica owns and that the downloader regenerates anyway -- they do not externalize a WAL transaction
 * or change replicated data, so they do not lose an acknowledged write across a demote. Their absence
 * here is by design, not an omission; do not "fix" it by adding them to the refused set.
 * <p>
 * One DROP shape is exempt: a DROP that targets the HTTP parquet exporter's temp table. A read-only
 * replica still runs parquet export (it materializes a temp table behind a SELECT), and when its own
 * cleanup fails the admin drops the leftover temp table. That drop is a purely local operation the
 * replica security context already permits, so the eager gate must let it pass and rely on the
 * downstream {@code authorizeTableDrop} check, which still refuses every genuine client DROP.
 * <p>
 * A second DROP shape is exempt when the engine says so: a {@code DROP TABLE} or {@code DROP MATERIALIZED VIEW}
 * of a table or materialized view whose drop removes only this node's copy ({@link CairoEngine#isLocalTableDrop}).
 * The open-source engine has no such table; the enterprise edition lets a replica drop its copy of a table or
 * materialized view that no longer replicates. Again the downstream {@code authorizeTableDrop} or
 * {@code authorizeMatViewDrop} check and the engine's drop path decide.
 */
public final class ReadOnlyStatementGate {

    // Bit set for every CompiledQuery type the gate refuses on a read-only node. Each type's
    // numeric value (all <= CREATE_LIVE_VIEW, comfortably under 64) selects one bit. DROP is
    // included here but carries the export-temp-table exemption applied in isRefusedOnReadOnly.
    // The ReadOnlyStatementGateMatrixTest reflection sweep over CompiledQuery is the single source
    // that proves this mask classifies every declared type the same way the old ||-chain did.
    private static final long REFUSED_TYPES_MASK =
            bit(CompiledQuery.INSERT)
                    | bit(CompiledQuery.INSERT_AS_SELECT)
                    | bit(CompiledQuery.UPDATE)
                    | bit(CompiledQuery.ALTER)
                    | bit(CompiledQuery.TRUNCATE)
                    | bit(CompiledQuery.RENAME_TABLE)
                    | bit(CompiledQuery.CREATE_TABLE)
                    | bit(CompiledQuery.CREATE_TABLE_AS_SELECT)
                    | bit(CompiledQuery.CREATE_MAT_VIEW)
                    | bit(CompiledQuery.REFRESH_MAT_VIEW)
                    | bit(CompiledQuery.CREATE_VIEW)
                    | bit(CompiledQuery.CREATE_LIVE_VIEW)
                    | bit(CompiledQuery.ALTER_VIEW)
                    | bit(CompiledQuery.ALTER_STORAGE_POLICY)
                    | bit(CompiledQuery.DROP);

    private ReadOnlyStatementGate() {
    }

    /**
     * Returns true when a statement of the given compiled-query {@code sqlType} must be refused on a
     * read-only (demoting/replica) node. The caller is expected to gate this behind a cheap
     * {@code engine.isReadOnlyMode()} read; this predicate answers only the type-classification half
     * of the gate so the pg-wire and HTTP callers cannot drift apart.
     *
     * @param sqlType       one of the {@link CompiledQuery} type constants
     * @param operation     the compiled native operation, or null; only inspected for the
     *                      export-temp-table DROP exemption
     * @param configuration provides the parquet-export temp-table name prefix used by the DROP
     *                      exemption
     * @return true if the statement type is a write/DDL refused on a read-only node (and is not the
     * exempt parquet-export temp-table DROP)
     */
    public static boolean isRefusedOnReadOnly(int sqlType, Operation operation, CairoConfiguration configuration) {
        if (sqlType < 0 || sqlType >= Long.SIZE || (REFUSED_TYPES_MASK & (1L << sqlType)) == 0) {
            return false;
        }
        // DROP is the one refused type with an exemption: the HTTP parquet exporter's temp-table
        // cleanup DROP is allowed on a read-only node. Every other refused type is unconditional.
        return sqlType != CompiledQuery.DROP || !isExportTempTableDrop(operation, configuration);
    }

    /**
     * {@link #isRefusedOnReadOnly(int, Operation, CairoConfiguration)}, but a {@code DROP TABLE} or
     * {@code DROP MATERIALIZED VIEW} the engine reports as local ({@link CairoEngine#isLocalTableDrop}) is not refused
     * either.
     */
    public static boolean isRefusedOnReadOnly(int sqlType, Operation operation, CairoEngine engine) {
        return isRefusedOnReadOnly(sqlType, operation, engine.getConfiguration()) && !isLocalTableDrop(sqlType, operation, engine);
    }

    private static long bit(int sqlType) {
        return 1L << sqlType;
    }

    private static boolean isExportTempTableDrop(Operation operation, CairoConfiguration configuration) {
        return operation instanceof GenericDropOperation drop
                && drop.isExportTempTableDrop(configuration.getParquetExportTableNamePrefix());
    }

    private static boolean isLocalTableDrop(int sqlType, Operation operation, CairoEngine engine) {
        if (sqlType != CompiledQuery.DROP
                || !(operation instanceof GenericDropOperation drop)
                || drop.getOperationCode() != OperationCodes.DROP_TABLE && drop.getOperationCode() != OperationCodes.DROP_MAT_VIEW) {
            return false;
        }
        return engine.isLocalTableDrop(drop.getEntityName());
    }
}
