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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.griffin.HintArguments;
import io.questdb.griffin.SqlHints;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * The plan hints of a statement, see {@link SqlHints#isPlanHint}, and why the statement ignores each hint it does not
 * follow, which EXPLAIN shows. Binding declares each hint of a SELECT and matches it with the joins whose inputs it
 * names; the pass that follows a hint says where it cannot. The optimiser reads what a hint asks for from the plan and
 * no decision from here.
 */
public final class PlanHints implements Mutable {
    public static final String BATCH_ONLY = "only the batch engine follows it";
    public static final String EVERY_INPUT = "it names every input of the join";
    public static final String FALLIBLE_CONDITION = "a condition may fail on rows that the order of the query drops first";
    public static final String FORBIDDEN = "the joins do not allow this order";
    public static final String OVERRIDDEN = "a SELECT around it has the same hint";
    public static final String QUERY_ENGINE_LIVE_VIEW = "a live view does not follow it";
    public static final String QUERY_ENGINE_MAT_VIEW = "a materialized view does not follow it";
    public static final String QUERY_ENGINE_NOT_OUTERMOST = "only the outermost SELECT sets the query engine of the statement";
    public static final String QUERY_ENGINE_VIEW = "a view definition does not follow it";
    public static final String READ_MODE_DUPLICATE_TARGET = "duplicate target in the hint";
    public static final String READ_MODE_NOT_OUTERMOST = "only the outermost SELECT sets the read mode of the statement";
    public static final String READ_MODE_NO_SCAN = "no scan in the statement";
    public static final String READ_MODE_OVERRIDDEN_DEFAULT = "the hint has another default mode after it";
    public static final String READ_MODE_OVERRIDDEN_TARGET = "the hint sets another mode for it after this one";
    public static final String READ_MODE_UNMATCHED_TABLE = "no scan matches this table";
    public static final String RF_BLOCKED_BY_BARRIER = "a barrier stops the runtime filter before it";
    public static final String RF_NO_ELIGIBLE_JOIN = "no hash join can push a runtime filter";
    public static final String RF_UNMATCHED_TARGET = "no hash join pushes a runtime filter to it";
    public static final String RF_WRONG_BUILD_SIDE = "the join does not build the first input to probe the second";
    public static final String TEMPORAL_GROUP = "a join with an ASOF, LT, SPLICE, UNNEST, RIGHT or FULL step joins no tables on their own";
    public static final String TEMPORAL_STEP = "an ASOF, LT, SPLICE or UNNEST join keeps the first input first";
    public static final String TIMESTAMP_READ = "the query needs the designated timestamp of the first input";
    public static final String VOLATILE_INPUT = "an input or a condition may give other values when the join reads it again";
    private final ObjList<CharSequence> arguments = new ObjList<>();
    /**
     * Per entry, the arguments of the hint that declared it, one object for the SELECTs that inherit the hint.
     */
    private final ObjList<CharSequence> declarations = new ObjList<>();
    private final ObjList<String> hints = new ObjList<>();
    private final ObjList<String> notes = new ObjList<>();
    private final HintArguments readModeArgs = new HintArguments();
    private final ObjectPool<ReadModeRule> readModeRulePool = new ObjectPool<>(ReadModeRule::new, 4);
    private final ObjList<ReadModeRule> readModeRules = new ObjList<>();
    private final StringSink readModeSink = new StringSink();
    private final StringSink tmpBlockSink = new StringSink();
    private final StringSink tmpTableSink = new StringSink();
    /**
     * Per entry, why the hint is ignored, null when the plan follows it.
     */
    private final ObjList<String> reasons = new ObjList<>();
    /**
     * Per entry, the plan the hint matches, null while it matches none.
     */
    private final ObjList<Object> targets = new ObjList<>();
    private @Nullable ScanReadMode defaultReadMode;
    private CharSequence parallelHint;
    private CharSequence queryEngineHint;
    private CharSequence readModeHint;
    private int workerLimit = Integer.MAX_VALUE;

    /**
     * Adds a note the parser left for a hint it dropped.
     */
    public void addNote(CharSequence note) {
        final String text = Chars.toString(note);
        if (notes.indexOf(text) < 0) {
            notes.add(text);
        }
    }

    /**
     * Renders a line for each ignored hint, and for each hint the plan follows in part, into {@code sink}.
     */
    public void addNotes(ObjList<String> sink) {
        for (int i = 0, n = notes.size(); i < n; i++) {
            addNote(sink, notes.getQuick(i));
        }
        for (int i = 0, n = hints.size(); i < n; i++) {
            final String reason = reasons.getQuick(i);
            if (reason != null) {
                addNote(sink, hints.getQuick(i) + '(' + arguments.getQuick(i) + ") ignored: " + reason);
            }
        }
        addReadModeNotes(sink);
    }

    @Override
    public void clear() {
        arguments.clear();
        declarations.clear();
        hints.clear();
        notes.clear();
        readModeRules.clear();
        readModeRulePool.clear();
        readModeSink.clear();
        tmpBlockSink.clear();
        tmpTableSink.clear();
        reasons.clear();
        targets.clear();
        defaultReadMode = null;
        parallelHint = null;
        queryEngineHint = null;
        readModeHint = null;
        workerLimit = Integer.MAX_VALUE;
    }

    /**
     * Matches the hints that {@code target} matches with a copy of it, or with a part of it that follows them too.
     */
    public void copyTarget(Object target, Object copy) {
        for (int i = 0, n = targets.size(); i < n; i++) {
            if (targets.getQuick(i) == target) {
                add(hints.getQuick(i), declarations.getQuick(i), arguments.getQuick(i), copy, reasons.getQuick(i));
            }
        }
    }

    /**
     * Declares a hint of a SELECT, which its joins and those of the SELECTs in it may follow. {@code declaration} holds
     * the arguments of the hint, null for a hint without arguments, and {@code argument} those of this entry, the same
     * object, or one of the names {@code declaration} lists; {@code override} is the hint of a SELECT around it that
     * replaces it, null for none. {@code unmatched} says why the hint is ignored until a plan matches it. Declaring the
     * same hint again changes nothing.
     */
    public void declare(String hint, @Nullable CharSequence declaration, @Nullable CharSequence argument, @Nullable CharSequence override, String unmatched) {
        final CharSequence declared = declaration == null ? "" : declaration;
        final CharSequence text = argument == null ? "" : argument;
        if (indexOf(hint, declared, text) < 0) {
            add(hint, declared, text, null, override == null || override == declaration ? unmatched : OVERRIDDEN);
        }
    }

    /**
     * Declares the parallel hint of a SELECT, whose argument the parser has checked: only that of the outermost SELECT
     * counts, see {@link #setParallelHint}.
     */
    public void declareParallel(CharSequence argument) {
        if (argument != parallelHint) {
            declare(SqlHints.PARALLEL_HINT, argument, argument, null, "only the outermost SELECT sets the threads of the statement");
        }
    }

    /**
     * Declares the query_engine hint of a SELECT, whose argument the parser has checked: only that of the outermost
     * SELECT counts, see {@link #setQueryEngineHint}.
     */
    public void declareQueryEngine(CharSequence argument) {
        if (argument != queryEngineHint) {
            declare(SqlHints.QUERY_ENGINE_HINT, argument, argument, null, QUERY_ENGINE_NOT_OUTERMOST);
        }
    }

    /**
     * Declares the read_mode hint of a SELECT, whose argument the parser has checked: only that of the outermost SELECT
     * counts, see {@link #setReadModeHint}.
     */
    public void declareReadMode(CharSequence argument) {
        if (argument != readModeHint) {
            declare(SqlHints.READ_MODE_HINT, argument, argument, null, READ_MODE_NOT_OUTERMOST);
        }
    }

    /**
     * Returns the current ignore reason for {@code (hint, declaration, argument)}, or null when matched or absent.
     */
    public @Nullable String getReason(String hint, CharSequence declaration, CharSequence argument) {
        final int index = indexOf(hint, declaration, argument);
        return index >= 0 ? reasons.getQuick(index) : null;
    }

    /**
     * The most workers that may help the statement, as its parallel hint says, see {@link SqlHints#PARALLEL_HINT}, or
     * {@link Integer#MAX_VALUE} without one.
     */
    public int getWorkerLimit() {
        return workerLimit;
    }

    /**
     * Records why {@code target} ignores the hint that matched it.
     */
    public void ignore(String hint, Object target, String reason) {
        for (int i = 0, n = targets.size(); i < n; i++) {
            if (targets.getQuick(i) == target && hints.getQuick(i).equals(hint)) {
                reasons.setQuick(i, reason);
            }
        }
    }

    /**
     * Records {@code reason} for every non-overridden declared entry of {@code hint}.
     */
    public void ignoreDeclared(String hint, String reason) {
        for (int i = 0, n = hints.size(); i < n; i++) {
            if (hints.getQuick(i).equals(hint) && !OVERRIDDEN.equals(reasons.getQuick(i))) {
                reasons.setQuick(i, reason);
            }
        }
    }

    /**
     * Updates the ignore reason of an unmatched, non-overridden entry identified by {@code (hint, declaration, argument)}.
     */
    public void ignoreEntry(String hint, CharSequence declaration, CharSequence argument, String reason) {
        final int index = indexOf(hint, declaration, argument);
        if (index >= 0 && targets.getQuick(index) == null && !OVERRIDDEN.equals(reasons.getQuick(index))) {
            reasons.setQuick(index, reason);
        }
    }

    /**
     * Whether a SELECT of the statement has the hint.
     */
    public boolean isDeclared(String hint) {
        if (SqlHints.PARALLEL_HINT.equals(hint) && parallelHint != null) {
            return true;
        }
        if (SqlHints.READ_MODE_HINT.equals(hint) && readModeHint != null) {
            return true;
        }
        if (SqlHints.QUERY_ENGINE_HINT.equals(hint) && queryEngineHint != null) {
            return true;
        }
        return hints.indexOf(hint) > -1;
    }

    /**
     * Whether the outermost SELECT has parsed {@code read_mode} rules.
     */
    public boolean hasReadModeRules() {
        return readModeRules.size() > 0;
    }

    /**
     * Ignores the query_engine hint of the outermost SELECT with {@code reason}, while still treating it as the
     * outermost declaration so binding does not report it again as an inner SELECT hint.
     */
    public void ignoreQueryEngine(@Nullable CharSequence argument, String reason) {
        queryEngineHint = argument;
        if (argument != null) {
            declare(SqlHints.QUERY_ENGINE_HINT, argument, argument, null, reason);
        }
    }

    /**
     * Marks every active outermost {@code read_mode} rule as ignored because the statement runs on the LEGACY engine.
     */
    public void ignoreReadModeForLegacy() {
        for (int i = 0, n = readModeRules.size(); i < n; i++) {
            final ReadModeRule rule = readModeRules.getQuick(i);
            if (rule.isActive) {
                rule.isLegacyIgnored = true;
            }
        }
    }

    /**
     * Returns the highest-priority active {@code read_mode} rule matching {@code (bindingAlias, qbName)}:
     * qualified {@code table@qb_name}, then unqualified {@code table}, then statement-level default, or null.
     */
    public @Nullable ReadModeRule matchReadModeRule(@Nullable CharSequence bindingAlias, @Nullable CharSequence qbName) {
        final int n = readModeRules.size();
        if (n == 0) {
            return null;
        }
        ReadModeRule unqualifiedMatch = null;
        ReadModeRule defaultMatch = null;
        for (int i = 0; i < n; i++) {
            final ReadModeRule rule = readModeRules.getQuick(i);
            if (!rule.isActive) {
                continue;
            }
            if (!rule.hasTargetTable) {
                defaultMatch = rule;
            } else if (bindingAlias != null && Chars.equalsIgnoreCase(rule.targetTable, bindingAlias)) {
                if (rule.hasTargetBlock) {
                    if (qbName != null && Chars.equalsIgnoreCase(rule.targetBlock, qbName)) {
                        return rule;
                    }
                } else {
                    unqualifiedMatch = rule;
                }
            }
        }
        return unqualifiedMatch != null ? unqualifiedMatch : defaultMatch;
    }

    /**
     * Resolves the query compilation's default {@link ScanReadMode} from {@code configuration} once and caches it
     * until {@link #clear()}, so optimizer passes and {@code ReadPathPolicy} observe the same mode for the query.
     */
    public ScanReadMode resolveDefaultReadMode(CairoConfiguration configuration) {
        ScanReadMode mode = defaultReadMode;
        if (mode == null) {
            mode = configuration.resolveBatchReadMode();
            defaultReadMode = mode;
        }
        return mode;
    }

    /**
     * Resolves the effective {@link ScanReadMode} for a scan with {@code (bindingAlias, qbName)}, falling back to
     * {@code configuration} when no active {@code read_mode} rule matches.
     */
    public ScanReadMode resolveReadMode(
            @Nullable CharSequence bindingAlias,
            @Nullable CharSequence qbName,
            CairoConfiguration configuration
    ) {
        final ReadModeRule rule = matchReadModeRule(bindingAlias, qbName);
        return rule != null ? rule.mode : resolveDefaultReadMode(configuration);
    }

    /**
     * Matches the declared hint with a plan it names.
     */
    public void match(String hint, CharSequence declaration, CharSequence argument, Object target) {
        final int index = indexOf(hint, declaration, argument);
        assert index >= 0 : "hint was not declared";
        if (targets.getQuick(index) == null) {
            targets.setQuick(index, target);
            reasons.setQuick(index, null);
        } else {
            add(hint, declaration, argument, target, null);
        }
    }

    /**
     * Matches every declared entry of {@code hint} naming {@code argument} (case-insensitively, unquoted) with {@code target}.
     */
    public void matchByArgument(String hint, CharSequence argument, Object target) {
        for (int i = 0, n = hints.size(); i < n; i++) {
            final CharSequence arg = arguments.getQuick(i);
            if (arg != null && hints.getQuick(i).equals(hint)
                    && Chars.equalsIgnoreCase(GenericLexer.unquote(arg), argument)) {
                if (targets.getQuick(i) == null) {
                    targets.setQuick(i, target);
                    reasons.setQuick(i, null);
                }
            }
        }
    }

    /**
     * Records what {@code target} does instead of a part of the hint it follows.
     */
    public void remark(String hint, Object target, String remark) {
        for (int i = 0, n = targets.size(); i < n; i++) {
            if (targets.getQuick(i) == target && hints.getQuick(i).equals(hint)) {
                notes.add(hint + '(' + arguments.getQuick(i) + "): " + remark);
            }
        }
    }

    /**
     * Sets the parallel hint of the outermost SELECT of the statement, whose argument the parser has checked, null for
     * none.
     */
    public void setParallelHint(@Nullable CharSequence argument) {
        parallelHint = argument;
        try {
            workerLimit = argument != null ? Numbers.parseInt(argument) : Integer.MAX_VALUE;
        } catch (NumericException e) {
            throw new IllegalStateException("parallel hint without a number");
        }
    }

    /**
     * Sets the query_engine hint of the outermost SELECT of the statement, whose argument the parser has checked, null
     * for none.
     */
    public void setQueryEngineHint(@Nullable CharSequence argument) {
        queryEngineHint = argument;
    }

    /**
     * Sets and parses the read_mode hint of the outermost SELECT of the statement, whose argument the parser has
     * checked, null for none.
     */
    public void setReadModeHint(@Nullable CharSequence argument) {
        readModeHint = argument;
        readModeRules.clear();
        readModeRulePool.clear();
        if (argument == null || argument.isEmpty()) {
            return;
        }
        final HintArguments args = readModeArgs.of(argument);
        HintArguments.Token token = args.next();
        if (token == HintArguments.Token.OPEN) {
            while (token == HintArguments.Token.OPEN) {
                final HintArguments.Token modeTok = args.next();
                if (modeTok != HintArguments.Token.NAME) {
                    throw new IllegalStateException("read_mode hint without a mode name");
                }
                parseReadModeEntries(args, true);
                token = args.next();
            }
            assert token == HintArguments.Token.END;
        } else if (token == HintArguments.Token.NAME) {
            parseReadModeEntries(args, false);
        }
    }

    private void addReadModeNotes(ObjList<String> sink) {
        for (int i = 0, n = readModeRules.size(); i < n; i++) {
            final ReadModeRule rule = readModeRules.getQuick(i);
            if (!rule.isActive) {
                continue;
            }
            if (rule.isLegacyIgnored) {
                addNote(sink, SqlHints.READ_MODE_HINT + '(' + rule.argumentText + ") ignored: " + BATCH_ONLY);
            } else if (rule.matchedScanCount == 0) {
                addNote(sink, SqlHints.READ_MODE_HINT + '(' + rule.argumentText + ") ignored: "
                        + (!rule.hasTargetTable ? READ_MODE_NO_SCAN : READ_MODE_UNMATCHED_TABLE));
            } else if (rule.succeededScanCount == 0 && rule.fallbackReasons.size() > 0) {
                final String firstReason = rule.fallbackReasons.getQuick(0);
                boolean isUniformReason = true;
                for (int j = 1, m = rule.fallbackReasons.size(); j < m; j++) {
                    if (!firstReason.equals(rule.fallbackReasons.getQuick(j))) {
                        isUniformReason = false;
                        break;
                    }
                }
                if (isUniformReason) {
                    addNote(sink, SqlHints.READ_MODE_HINT + '(' + rule.argumentText + ") ignored: " + firstReason);
                } else {
                    for (int j = 0, m = rule.fallbackReasons.size(); j < m; j++) {
                        final String scanName = rule.fallbackScanNames.getQuick(j);
                        final String reason = rule.fallbackReasons.getQuick(j);
                        addNote(sink, SqlHints.READ_MODE_HINT + '(' + rule.argumentText + ") ignored"
                                + (scanName != null ? " on " + scanName : "") + ": " + reason);
                    }
                }
            } else if (rule.fallbackReasons.size() > 0) {
                for (int j = 0, m = rule.fallbackReasons.size(); j < m; j++) {
                    final String scanName = rule.fallbackScanNames.getQuick(j);
                    final String reason = rule.fallbackReasons.getQuick(j);
                    addNote(sink, SqlHints.READ_MODE_HINT + '(' + rule.argumentText + "): "
                            + (scanName != null ? scanName : "scan") + " fell back to mmap (" + reason + ')');
                }
            }
        }
    }

    private void parseReadModeEntries(HintArguments args, boolean isGrouped) {
        final CharSequence modeText = args.getName();
        final ScanReadMode mode = ScanReadMode.of(modeText);
        if (mode == null) {
            throw new IllegalStateException("read_mode hint without a valid mode: " + modeText);
        }
        boolean hasTargets = false;
        while (true) {
            final HintArguments.Token next = args.next();
            if (next == HintArguments.Token.END || (isGrouped && next == HintArguments.Token.CLOSE)) {
                break;
            }
            if (next != HintArguments.Token.NAME) {
                throw new IllegalStateException("unexpected token in read_mode hint: " + next);
            }
            hasTargets = true;
            tmpTableSink.clear();
            tmpTableSink.put(args.getTableSource(), args.getTableLo(), args.getTableHi());
            final @Nullable CharSequence block;
            if (args.hasBlock()) {
                tmpBlockSink.clear();
                tmpBlockSink.put(args.getBlockSource(), args.getBlockLo(), args.getBlockHi());
                block = tmpBlockSink;
            } else {
                block = null;
            }
            readModeSink.clear();
            readModeSink.put(modeText).put(SqlHints.HINTS_PARAMS_DELIMITER).put(args.getName());
            registerReadModeRule(mode, tmpTableSink, block, readModeSink);
        }
        if (!hasTargets) {
            registerReadModeRule(mode, null, null, modeText);
        }
    }

    private void registerReadModeRule(ScanReadMode mode, @Nullable CharSequence table, @Nullable CharSequence block, CharSequence argumentText) {
        for (int i = 0, n = readModeRules.size(); i < n; i++) {
            final ReadModeRule existing = readModeRules.getQuick(i);
            if (!existing.isActive) {
                continue;
            }
            if (sameReadModeTarget(existing, table, block)) {
                existing.isActive = false;
                final String reason = table == null
                        ? READ_MODE_OVERRIDDEN_DEFAULT
                        : existing.mode == mode ? READ_MODE_DUPLICATE_TARGET : READ_MODE_OVERRIDDEN_TARGET;
                addNote(SqlHints.READ_MODE_HINT + '(' + existing.argumentText + ") ignored: " + reason);
                break;
            }
        }
        readModeRules.add(readModeRulePool.next().of(mode, table, block, argumentText));
    }

    private static boolean sameReadModeTarget(ReadModeRule rule, @Nullable CharSequence table, @Nullable CharSequence block) {
        if (table == null) {
            return !rule.hasTargetTable;
        }
        if (!rule.hasTargetTable || !Chars.equalsIgnoreCase(rule.targetTable, table)) {
            return false;
        }
        if (block == null) {
            return !rule.hasTargetBlock;
        }
        return rule.hasTargetBlock && Chars.equalsIgnoreCase(rule.targetBlock, block);
    }

    /**
     * One parsed entry of an outermost {@code read_mode(...)} hint: either a statement-wide default
     * ({@code !hasTargetTable}) or a per-table target ({@code table} or {@code table@qb_name}).
     */
    public static final class ReadModeRule implements Mutable {
        private final StringSink argumentText = new StringSink();
        private final ObjList<String> fallbackReasons = new ObjList<>();
        private final ObjList<String> fallbackScanNames = new ObjList<>();
        private final StringSink targetBlock = new StringSink();
        private final StringSink targetTable = new StringSink();
        private boolean hasTargetBlock;
        private boolean hasTargetTable;
        private boolean isActive;
        private boolean isLegacyIgnored;
        private int matchedScanCount;
        private ScanReadMode mode;
        private int succeededScanCount;

        private ReadModeRule() {
        }

        @Override
        public void clear() {
            argumentText.clear();
            fallbackReasons.clear();
            fallbackScanNames.clear();
            targetBlock.clear();
            targetTable.clear();
            hasTargetBlock = false;
            hasTargetTable = false;
            isActive = false;
            isLegacyIgnored = false;
            matchedScanCount = 0;
            mode = null;
            succeededScanCount = 0;
        }

        public ScanReadMode getMode() {
            return mode;
        }

        private ReadModeRule of(ScanReadMode mode, @Nullable CharSequence table, @Nullable CharSequence block, CharSequence argument) {
            clear();
            this.mode = mode;
            this.isActive = true;
            this.argumentText.put(argument);
            if (table != null) {
                this.hasTargetTable = true;
                this.targetTable.put(table);
            }
            if (block != null) {
                this.hasTargetBlock = true;
                this.targetBlock.put(block);
            }
            return this;
        }

        public void recordFallback(@Nullable String scanName, String reason) {
            for (int i = 0, n = fallbackReasons.size(); i < n; i++) {
                final String existingScan = fallbackScanNames.getQuick(i);
                final boolean sameScan = (existingScan == null && scanName == null)
                        || (existingScan != null && existingScan.equals(scanName));
                if (sameScan && fallbackReasons.getQuick(i).equals(reason)) {
                    return;
                }
            }
            fallbackScanNames.add(scanName);
            fallbackReasons.add(reason);
        }

        public void recordMatch() {
            matchedScanCount++;
        }

        public void recordSuccess() {
            succeededScanCount++;
        }
    }

    private static void addNote(ObjList<String> sink, String note) {
        // each reference to a CTE binds the CTE's SELECT
        if (sink.indexOf(note) < 0) {
            sink.add(note);
        }
    }

    private void add(String hint, CharSequence declaration, CharSequence argument, @Nullable Object target, @Nullable String reason) {
        hints.add(hint);
        declarations.add(declaration);
        arguments.add(argument);
        targets.add(target);
        reasons.add(reason);
    }

    /**
     * The first entry of the hint; -1 for none.
     */
    private int indexOf(String hint, CharSequence declaration, CharSequence argument) {
        for (int i = 0, n = hints.size(); i < n; i++) {
            if (declarations.getQuick(i) == declaration && hints.getQuick(i).equals(hint) && Chars.equals(arguments.getQuick(i), argument)) {
                return i;
            }
        }
        return -1;
    }
}
