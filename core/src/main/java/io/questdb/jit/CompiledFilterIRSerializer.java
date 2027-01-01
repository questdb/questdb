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
package io.questdb.jit;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.GeoHashUtil;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.engine.functions.bind.CompiledFilterSymbolBindVariable;
import io.questdb.griffin.engine.functions.bind.CompiledFilterTickBoundBindVariable;
import io.questdb.griffin.engine.functions.bind.CompiledFilterTickBounds;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bind.NamedParameterLinkFunction;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.eq.EqDoubleKeyFunctionFactory;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.DoubleList;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjStack;
import io.questdb.std.Trimmable;
import io.questdb.std.Uuid;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.Arrays;

/**
 * Intermediate representation (IR) serializer for filters (think, WHERE clause)
 * to be used in SQL JIT compiler.
 *
 * <pre>
 * IR instruction format:
 * | opcode | options | payload |
 * | int    | int     | long    |
 * </pre>
 */
public class CompiledFilterIRSerializer implements Mutable {
    public static final int ADD = 14; // a + b
    public static final int AND = 6; // a && b
    public static final int AND_SC = 18; // short-circuit AND: if false, jump to label[payload] (0 = next_row)
    public static final int BEGIN_SC = 20; // create label at index payload
    public static final int BINARY_HEADER_TYPE = 8;
    public static final int DIV = 17; // a / b
    public static final int END_SC = 21; // bind label at index payload
    public static final int EQ = 8; // a == b
    public static final int F4_TYPE = 3;
    public static final int F8_TYPE = 5;
    public static final int GE = 13; // a >= b
    public static final int GT = 12; // a >  b
    public static final int I16_TYPE = 6;
    // Options:
    // Data types
    public static final int I1_TYPE = 0;
    public static final int I2_TYPE = 1;
    public static final int I4_TYPE = 2;
    public static final int I8_TYPE = 4;
    // Constants
    public static final int IMM = 1;
    public static final int LE = 11; // a <= b
    public static final int LT = 10; // a <  b
    // Columns
    public static final int MEM = 2;
    public static final int MUL = 16; // a * b
    public static final int NE = 9; // a != b
    // Operator codes
    public static final int NEG = 4; // -a
    public static final int NOT = 5; // !a
    public static final int NOT_GE = 26; // !(a >= b)
    public static final int NOT_GT = 25; // !(a >  b)
    public static final int NOT_LE = 24; // !(a <= b)
    public static final int NOT_LT = 23; // !(a <  b)
    public static final int OR = 7; // a || b
    public static final int OR_SC = 19;  // short-circuit OR: if true, jump to label[payload] (0 = next_row)
    // Opcodes:
    // Return code. Breaks the loop
    public static final int RET = 0; // ret
    public static final int STRING_HEADER_TYPE = 7;
    public static final int SUB = 15; // a - b
    public static final int SX_I64 = 22; // sign-extend top of stack to i64
    // Bind variables and deferred symbols
    public static final int VAR = 3;
    public static final int VARCHAR_HEADER_TYPE = 9;
    // Stub value for opcodes and options
    static final int UNDEFINED_CODE = -1;
    // Operand kinds kind() reports for a bound node, named after the parser shapes they replace.
    private static final int BIND_VARIABLE = 1;
    private static final int CONSTANT = 2;
    private static final int BIND_VAR_SLOT_SIZE = 2 * Long.BYTES;
    private static final int EXEC_HINT_MIXED_SIZE_TYPE = 2;
    private static final int EXEC_HINT_SCALAR = 0;
    private static final int EXEC_HINT_SINGLE_SIZE_TYPE = 1;
    private static final int EXEC_HINT_WIDE_LANE = 3;
    // 2^24, the magnitude at which a 32-bit float stops holding every integer below it: 2^24 itself
    // is exact, but 2^24 + 1 rounds down onto it. A comparison bound of smaller magnitude therefore
    // cannot collide with the rounded image of an int column value, and one of this magnitude or
    // greater can. See isNarrowIntCmpWideningConst.
    private static final double FLOAT_EXACT_INT_LIMIT = 16777216.0;
    private static final int FUNCTION = 3;
    private static final int INSTRUCTION_SIZE = Integer.BYTES + Integer.BYTES + Long.BYTES + Long.BYTES;
    private static final int LITERAL = 4;
    // Maximum expression nesting depth accepted for JIT compilation, matching the default
    // cairo.sql.expression.max.depth limit. Deeper trees fall back to the Java filter so the
    // serializer's recursive typing and width-marking passes stay well within the thread stack
    // (and deeper predicates already exceed the default IR memory budget anyway).
    private static final int MAX_JIT_EXPRESSION_DEPTH = 1_000;
    // Maximum number of labels supported by the backend (must match LabelArray::MAX_LABELS in x86.h)
    private static final int MAX_LABELS = 8;
    // What hasUnharmonisedOperandWidths() adds to the type code of a narrow-int IMM before it
    // pushes it, so isWideLaneUnharmonisedPairing() can tell an immediate from a column read of the same
    // width. Type codes run 0 (I1_TYPE) to 9 (VARCHAR_HEADER_TYPE), so 16 collides with none of
    // them and stays clear of UNDEFINED_CODE (-1) as well. See isWideLaneUnharmonisedPairing.
    private static final int NARROW_IMM_WIDTH_OFFSET = 16;
    // Absent-key marker for the arithmetic type caches. UNDEFINED_CODE is a cacheable answer, so it
    // cannot double as the miss value.
    private static final int NOT_CACHED = Integer.MIN_VALUE;
    private static final int OPERATION = 5;
    // Predicate priority for short-circuit evaluation. Every priority getPredicatePriority() returns
    // falls in [0, PRIORITY_COUNT), which is what lets sortPredicates() order a chain by counting
    // occurrences per priority instead of comparing.
    private static final int PRIORITY_COUNT = 11;
    private static final int PRIORITY_I16_EQ = 0;  // highest priority
    private static final int PRIORITY_I16_NEQ = 10; // lowest priority
    private static final int PRIORITY_I4_EQ = 2;
    private static final int PRIORITY_I4_NEQ = 8;
    private static final int PRIORITY_I8_EQ = 1;
    private static final int PRIORITY_I8_NEQ = 9;
    private static final int PRIORITY_OTHER = 5;
    private static final int PRIORITY_OTHER_EQ = 4;
    private static final int PRIORITY_OTHER_NEQ = 6;
    private static final int PRIORITY_SYM_EQ = 3;
    private static final int PRIORITY_SYM_NEQ = 7;
    private static final int SET_OPERATION = 6;
    // Node kinds hasWideLaneConversionSource() looks for. See hasWideLaneSourceNode().
    private static final int WIDE_LANE_SOURCE_DOUBLE_CONST_ARITH = 4;
    private static final int WIDE_LANE_SOURCE_FLOAT_LEAF = 0;
    private static final int WIDE_LANE_SOURCE_FLOAT_WIDENING_CONST = 1;
    private static final int WIDE_LANE_SOURCE_I8_OPERAND = 3;
    private static final int WIDE_LANE_SOURCE_NARROW_INT_LEAF = 2;
    private static final int WIDTH_SEMANTICS_STACK_SHRINK_THRESHOLD = 64;
    // Memoizes arithExprType() for the current predicate, keyed by node identity. The classification
    // walks the whole subtree (and folds pure-constant arithmetic), and the marker passes ask for it
    // repeatedly at every level, so without the cache a deep chain costs O(depth^2) subtree walks and
    // re-parses the same constant tokens. The tree does not mutate during serialize(), so the answer
    // is stable, and the entry stays valid for every predicate of the same filter, so clear() is the
    // only reset point - onNodeDescended() deliberately does NOT clear it (see both).
    private final ObjIntHashMap<BoundExpression> arithExprTypeCache = new ObjIntHashMap<>(16, 0.5, NOT_CACHED);
    // Memoizes pure-constant long arithmetic folds for the current predicate. Zero records a failed
    // fold; positive values are one-based indexes into constantArithFoldValues.
    private final ObjIntHashMap<BoundExpression> constantArithFoldCache = new ObjIntHashMap<>(16, 0.5, NOT_CACHED);
    private final LongList constantArithFoldValues = new LongList();
    // Memoizes tryFoldConstantArithFloat() for the current predicate. 0 marks a subtree that is
    // not a pure-constant arithmetic one; positive values are one-based indexes into
    // constantFloatFoldValues. Without it descend() re-walks each subtree at every node it
    // contains, which is quadratic in the length of a constant chain. See arithExprTypeCache.
    private final ObjIntHashMap<BoundExpression> constantFloatFoldCache = new ObjIntHashMap<>(16, 0.5, NOT_CACHED);
    private final DoubleList constantFloatFoldValues = new DoubleList();
    // contains <memory_offset, constant_node> pairs for backfilling purposes
    private final LongObjHashMap<BoundExpression> backfillNodes = new LongObjHashMap<>();
    private final CharacterStore characterStore;
    // Borrowed from the generator for the doomed offsets of discardBackfillNodesFrom()
    // (LongObjHashMap offers no bulk removal, and removeAt() re-hashes the entries below the freed
    // slot, so the walk collects every offset before it removes any). The walk clears it first.
    private final LongList tmpLongs;
    // The bindVarFunctions slot each bind variable node already took, so that a re-traversal of the
    // SAME node reuses it rather than appending a duplicate. serializeCharOrdering() and
    // serializeIPv4Ordering() re-traverse each operand four and up to six times respectively, so
    // without this one textual bind variable claimed that many 16-byte vars slots, that many link
    // functions, and reached the backend as that many DISTINCT VAR indices - and the AVX2 backend's
    // ValueCacheYmm (jit/common.h) keys the bind-variable half of its cache on exactly that index,
    // so the broadcast it exists to fold could never be reused either.
    //
    // Compared by identity, like the mark sets below. rewindOrderingOperands() is the ONLY place
    // that truncates bindVarFunctions, and it clears this map alongside: a memoized slot above the
    // watermark would otherwise point past the end of the vars block the backend reads.
    private final ObjIntHashMap<BoundExpression> bindVarIndexes = new ObjIntHashMap<>(16, 0.5, NOT_CACHED);
    // The token each literal constant of the current filter reads as, rendered once by
    // hasJitShape() before serialization starts. Text rather than value because the token
    // classifiers below decide widths from the spelling (suffix, decimal point, magnitude).
    private final ObjObjHashMap<BoundExpression, CharSequence> constantTokens = new ObjObjHashMap<>();
    // List to collect predicates from AND chains for reordering
    private final ObjList<BoundExpression> collectedPredicates = new ObjList<>();
    private final ComparedInstant comparedInstant = new ComparedInstant();
    // Memoizes containsFloatExpression() for the current predicate. See arithExprTypeCache.
    private final ObjIntHashMap<BoundExpression> containsFloatCache = new ObjIntHashMap<>(16, 0.5, NOT_CACHED);
    // Memoizes containsNarrowIntegerValue() for the current predicate. See arithExprTypeCache.
    private final ObjIntHashMap<BoundExpression> containsNarrowIntCache = new ObjIntHashMap<>(16, 0.5, NOT_CACHED);
    private final TypesObserver detectorTypesObserver = new TypesObserver();
    // The constant the binder folded each arithmetic subtree of the current filter into, by the subtree, which the
    // serializer walks in place of the constant, recorded by hasJitShape(). A SYMBOL predicate compares by its text.
    private final ObjObjHashMap<BoundExpression, ConstantExpression> foldedConstants = new ObjObjHashMap<>();
    // Leaf nodes (column / bind variable / constant) a comparison or IN pairing must sign-extend
    // to i64 for the current predicate. Holds node references, compared by identity.
    // See markWidthSemantics.
    private final ObjHashSet<BoundExpression> i64WidenLeaves = new ObjHashSet<>();
    // Untyped NULL elements of an IN whose key reads at INT width. The type observer sees the
    // predicate's narrowest column, so a BYTE operand under an INT-width key (abyte + 1) would type
    // the NULL at I1 and serializeNull declines - BYTE has no sentinel - taking the whole filter
    // off the JIT. The key's own width is what the pairing compares at. Compared by identity.
    private final ObjHashSet<BoundExpression> intWidthNullElements = new ObjHashSet<>();
    // CONSTANTS that must reach the backend at 8 bytes rather than at the width the predicate-wide
    // type observer reports. Three kinds: an integer constant a 64-bit comparison, IN pairing or
    // arithmetic node reads at I8 because the peer is 8 bytes wide; an untyped NULL element of an
    // IN whose pairing settled at 64 bits, which the Java filter compares as LONG_NULL rather than
    // as the key's narrower sentinel; and a floating-point constant that an f64 arithmetic node -
    // or the bound such a subtree is compared against - reads at F8, which markDoubleWidthConst
    // marks because the observer sees columns only and so cannot see a DOUBLE literal's width.
    // backfillConstant is the only reader: it hands membership to serializeConstant, whose NULL,
    // integer and float arms each pick the 8-byte width the token calls for.
    // Separate from i64WidenLeaves on purpose: this only widens an IMM, it emits no SX_I64, so it
    // must not drag the predicate onto the scalar backend the way a leaf widening does - see
    // hasWidthChangingI64WidenConstant() for the one hazard it does carry, and
    // markCmpOperandWidenedToI64 for the three members that hazard is not asked about. Compared by
    // identity.
    private final ObjHashSet<BoundExpression> i64WidenConstants = new ObjHashSet<>();
    // PURE-CONSTANT narrow integer arithmetic subtrees that a 64-bit peer reads, which descend()
    // collapses into a single I8 IMM instead of emitting the operations at INT width. See
    // markFoldedI64ConstArith. Compared by identity.
    private final ObjHashSet<BoundExpression> i64FoldedArithRoots = new ObjHashSet<>();
    // NARROW integer arithmetic subtree ROOTS whose RESULT a comparison against a FLOAT operand
    // must sign-extend to i64. Distinct from i64WidenLeaves: the SX_I64 goes AFTER the subtree's
    // own operator, so the operations still run - and wrap - at their own narrow width and only
    // the wrapped result widens. See markIntCmpFloatOperand. Compared by identity.
    private final ObjHashSet<BoundExpression> i64WidenArithRoots = new ObjHashSet<>();
    // The subset of i64WidenArithRoots visit() actually emitted an SX_I64 for. descend() has
    // several routes that skip a node (a constant fold, an IN element the pairing can never
    // match), so a mark that never reaches visit() would silently leave the (i32, f32) pairing
    // this fix exists to remove. visit() compares the two sets when it leaves the predicate and
    // declines JIT compilation rather than emit an unwidened pairing. Compared by identity.
    private final ObjHashSet<BoundExpression> emittedI64WidenArithRoots = new ObjHashSet<>();
    // Integer CONSTANT operands of a NARROW arithmetic node. The predicate-wide type observer types
    // every constant at the widest column it saw, so a coexisting LONG operand elsewhere in the
    // predicate would emit the 2 in `i32 * 2` as an I8 immediate and promote the product to
    // int64_mul, which does not wrap where MulInt#getInt does. Compared by identity.
    private final ObjHashSet<BoundExpression> narrowKeptConstants = new ObjHashSet<>();
    private final NarrowI64WidenDetector narrowI64WidenDetector = new NarrowI64WidenDetector();
    // Rewind watermarks for the CHAR / IPv4 ordering expansions, kept as a stack: descend() pushes
    // the append offset and the bind variable count it sees at an ordering node, and visit() pops
    // them once that node is serialized. serializeCharOrdering() / serializeIPv4Ordering()
    // re-traverse their operands several times, so they first discard the single naive emission the
    // post-order visit already made for those operands - and that emission starts at the ORDERING
    // NODE's own watermark, not at the predicate root's. Rewinding to the root's erased sibling IR
    // that nothing re-emitted, and the root operator then popped an operand the backend never
    // pushed: "(achar < 'x') = (achar > 'y')" aborted the JVM inside avx2::emit_bin_op. A stack
    // rather than a single field keeps the two ordering nodes of that shape independent.
    //
    // orderingRewindNodes carries the node each watermark belongs to, and rewindOrderingOperands()
    // declines JIT compilation unless the top of the stack is the node it was called for. That
    // cross-check is what makes a mismatch between the push condition and serializeOperator's
    // dispatch fail CLOSED: rewinding to a stale (or absent) watermark would hand the native
    // compiler a truncated stream, and its value stack underflows rather than reporting an error.
    private final IntList orderingRewindBindVarSizes;
    private final ObjList<BoundExpression> orderingRewindNodes = new ObjList<>();
    private final LongList orderingRewindOffsets = new LongList();
    private final PredicateContext predicateContext = new PredicateContext();
    // Memoizes requiresWideLaneArithmetic() for the current predicate. See arithExprTypeCache.
    private final ObjIntHashMap<BoundExpression> requiresWideLaneArithCache = new ObjIntHashMap<>(16, 0.5, NOT_CACHED);
    private final ScalarModeDetector scalarModeDetector = new ScalarModeDetector();
    private final StringSink sink;
    private final ObjList<BoundExpression> traverseNodes = new ObjList<>();
    // Operand type codes of the IR walks in hasUnharmonisedOperandWidths() and
    // ensureOnlyVarSizeHeaderChecks(), mirroring the value stack the backend builds while it emits
    // the same stream. Deliberately NOT an IntStack: IntStack spells an absent entry as -1, which
    // is UNDEFINED_CODE itself, so it hands a pushed UNDEFINED back without removing it and the
    // walk's depth drifts from the backend's on every comparison mask. See popType().
    private final IntList typeStack;
    private final ObjStack<BoundExpression> widthSemanticsStack = new ObjStack<>();
    private ObjList<Function> bindVarFunctions;
    private final Visitor irEmitter = new Visitor() {
        @Override
        public boolean descend(BoundExpression node) throws SqlException {
            return CompiledFilterIRSerializer.this.descend(node);
        }

        @Override
        public void visit(BoundExpression node) throws SqlException {
            CompiledFilterIRSerializer.this.visit(node);
        }
    };
    private final LongObjHashMap.LongObjConsumer<BoundExpression> backfillNodeConsumer = this::backfillNode;
    private SqlExecutionContext executionContext;
    // internal flag used to forcefully enable scalar mode based on filter's contents
    private boolean forceScalarMode;
    private boolean hasEmittedWideLaneConversion;
    // Per-predicate: a marker widened a STANDALONE CONSTANT to a full 8-byte IMM - an
    // out-of-INT-range integer operand of an arithmetic node (markWidthSemanticsOperand), or a
    // DOUBLE literal the Java filter reads at f64 (markDoubleWidthConst). Not every member of
    // i64WidenConstants: the three sites that widen one half of a pairing whose other half is
    // widened beside it leave this flag alone on purpose - see markCmpOperandWidenedToI64. See
    // hasWidthChangingI64WidenConstant().
    private boolean hasI64WidenArithConstant;
    // Filter-wide: at least one predicate closed carrying a widened I8 IMM its own lanes are too
    // narrow to hold. Whether that matters depends on the four-lane loop, which the traversal only
    // settles at its end, so visit() accumulates the answer here and getExecHint() resolves it.
    private boolean hasPendingWidthChangingI64Constant;
    private boolean isWideLaneMode;
    // The __double_key_eq call whose two column operands the traversal is serializing, or null. Its operands
    // are leaves, so nothing else is serialized between its descend() and its visit(). See serializeColumn().
    private BoundExpression bitEqualityNode;
    // The comparison findColumnFreeComparison found in the current predicate, or null. Recorded
    // when the predicate is entered and judged when it is LEFT, because the verdict needs
    // predicateContext.columnType and that is only settled once every column has been visited -
    // traverse() descends the right operand first, so a comparison written on the left of
    // the predicate is descended before the column on its right has typed anything. See visit().
    private BoundExpression columnFreeComparisonNode;
    // The operand markIntCmpFloatOperand found on the INT side of a comparison against an F4
    // operand and could not sign-extend. descend() turns it into the SqlException that declines
    // JIT compilation for the whole filter. See markIntCmpFloatOperand.
    private BoundExpression unwidenableIntCmpFloatNode;
    private MemoryCARW memory;
    private OutputSchema input;
    private RecordMetadata metadata;

    /**
     * The temporary lists are borrowed from the generator: serialize() is a leaf window (it never
     * binds, optimises or generates), and every owner's own window has closed by the time a
     * filter is compiled.
     */
    public CompiledFilterIRSerializer(
            CharacterStore characterStore,
            StringSink sink,
            IntList typeStack,
            IntList orderingRewindBindVarSizes,
            LongList tmpLongs
    ) {
        this.characterStore = characterStore;
        this.sink = sink;
        this.typeStack = typeStack;
        this.orderingRewindBindVarSizes = orderingRewindBindVarSizes;
        this.tmpLongs = tmpLongs;
    }

    @TestOnly
    public CompiledFilterIRSerializer() {
        this(new CharacterStore(64, 16), new StringSink(), new IntList(), new IntList(), new LongList());
    }

    @Override
    public void clear() {
        memory = null;
        executionContext = null;
        input = null;
        metadata = null;
        bindVarFunctions = null;
        forceScalarMode = false;
        hasEmittedWideLaneConversion = false;
        hasI64WidenArithConstant = false;
        hasPendingWidthChangingI64Constant = false;
        isWideLaneMode = false;
        bitEqualityNode = null;
        columnFreeComparisonNode = null;
        unwidenableIntCmpFloatNode = null;
        predicateContext.clear();
        backfillNodes.clear();
        tmpLongs.clear();
        orderingRewindBindVarSizes.clear();
        orderingRewindNodes.clear();
        orderingRewindOffsets.clear();
        bindVarIndexes.clear();
        collectedPredicates.clear();
        constantTokens.clear();
        foldedConstants.clear();
        // The memo caches below are keyed by BoundExpression identity and live for a whole filter, so
        // this is their ONLY reset point - the plan pools can hand the same objects to the next
        // filter, where the cached answers would no longer describe the same subtree. The mark sets
        // after them are per-predicate state that onNodeDescended also resets before use.
        arithExprTypeCache.clear();
        constantArithFoldCache.clear();
        constantArithFoldValues.clear();
        constantFloatFoldCache.clear();
        constantFloatFoldValues.clear();
        containsFloatCache.clear();
        containsNarrowIntCache.clear();
        requiresWideLaneArithCache.clear();
        i64WidenConstants.clear();
        i64FoldedArithRoots.clear();
        i64WidenArithRoots.clear();
        emittedI64WidenArithRoots.clear();
        intWidthNullElements.clear();
        i64WidenLeaves.clear();
        narrowKeptConstants.clear();
        typeStack.clear();
        traverseNodes.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
    }

    @TestOnly
    public int getTraverseNodesCapacity() {
        return traverseNodes.capacity();
    }

    /**
     * Prepares the serializer for a filter of the rows of {@code input}, which the cursor of the factory of
     * {@code metadata} reads. A constant compared with a SYMBOL column the metadata reports no static symbol table for
     * declines the JIT: the filter has no key to compare.
     */
    public CompiledFilterIRSerializer of(
            MemoryCARW memory,
            SqlExecutionContext executionContext,
            RecordMetadata metadata,
            OutputSchema input,
            ObjList<Function> bindVarFunctions
    ) {
        this.memory = memory;
        this.executionContext = executionContext;
        this.metadata = metadata;
        this.input = input;
        this.bindVarFunctions = bindVarFunctions;
        typeStack.clear();
        return this;
    }

    /**
     * The arguments of a call of three or more, see {@link #argCount}, in the order {@link #traverse} visits them: the
     * conjuncts of an AND from the last to the first, as it visits nested ANDs of two, and the elements of an IN list
     * before its key.
     */
    private static BoundExpression argAt(BoundExpression node, int index) {
        final FunctionExpression call = (FunctionExpression) node;
        final int last = call.getArgumentCount() - 1;
        if (call.isAnd()) {
            return resolve(call.argumentAt(last - index));
        }
        return resolve(call.argumentAt(index < last ? index + 1 : 0));
    }

    private static int argCount(BoundExpression node) {
        return node instanceof FunctionExpression call && call.getArgumentCount() > 2 ? call.getArgumentCount() : 0;
    }

    private static byte bindVariableTypeCode(int columnTypeTag) {
        return switch (columnTypeTag) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.GEOBYTE -> I1_TYPE;
            case ColumnType.SHORT, ColumnType.GEOSHORT, ColumnType.CHAR -> I2_TYPE;
            case ColumnType.INT, ColumnType.IPv4, ColumnType.GEOINT,
                 ColumnType.STRING -> // symbol variables are represented with the string type
                    I4_TYPE;
            case ColumnType.FLOAT -> F4_TYPE;
            case ColumnType.LONG, ColumnType.GEOLONG, ColumnType.DATE, ColumnType.TIMESTAMP -> I8_TYPE;
            case ColumnType.DOUBLE -> F8_TYPE;
            case ColumnType.LONG128, ColumnType.UUID -> I16_TYPE;
            default -> UNDEFINED_CODE;
        };
    }

    /**
     * A timestamp constant is serialized at the precision of the operand it meets; text the binder
     * could not convert to that operand's type stays with the Java comparison.
     */
    private static boolean hasJitCompatibleTimestampConstants(FunctionExpression call) {
        int timestampType = ColumnType.UNDEFINED;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (!(argument instanceof ConstantExpression) && ColumnType.isTimestamp(argument.getDataType())) {
                timestampType = argument.getDataType();
                break;
            }
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (call.argumentAt(i) instanceof ConstantExpression constant) {
                // the Java filter searches the intervals of a list element, over a DATE key too; an interval IN does
                // not reach here
                if (constant.getIntervalSearch() != null) {
                    return false;
                }
                if (timestampType == ColumnType.UNDEFINED) {
                    if (ColumnType.isTimestamp(constant.getDataType())) {
                        return false;
                    }
                    continue;
                }
                final int type = constant.getDataType();
                if (ColumnType.isVarcharOrString(type)) {
                    assert !call.isMembershipTest() : "the binder reads every text element of an IN list into an instant or attaches its intervals";
                    return false;
                }
                if (ColumnType.isTimestamp(type) && type != timestampType && (constant.getTimestampText() == null
                        || ComparedInstant.getAdaptiveTimestampType(constant.getTimestampText(), timestampType) != timestampType
                        || !isTimestampConvertible(constant.getLongValue(), type, timestampType))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static BoundExpression inKey(BoundExpression node) {
        return argAt(node, argCount(node) - 1);
    }

    /**
     * The intervals the binder parsed for {@code ts IN '<interval>'} or {@code ts IN ('<interval>')} over a TIMESTAMP,
     * TIMESTAMP_NS or DATE key, which InTimestampTimestampFunctionFactory reads as an interval search, or null for any
     * other call: the binder attaches them to the STRING or VARCHAR text of a call that searches intervals, whether a
     * literal or folded text, see {@link io.questdb.griffin.FunctionFactory#isIntervalSearch()}, and the text is never
     * re-read through its folded source. A SYMBOL element that spells intervals carries them too, which the JIT leaves
     * to the Java filter.
     */
    private static @Nullable IntervalSearch intervalSearch(FunctionExpression call) {
        if (call.getArgumentCount() == 2 && call.argumentAt(1) instanceof ConstantExpression interval
                && IntervalSearch.isSingleIntervalText(2, interval.getDataType())) {
            final IntervalSearch search = interval.getIntervalSearch();
            assert search == null || search.getTimestampType() == ColumnType.getTimestampType(call.argumentAt(0).getDataType())
                    : "interval search parsed at another precision";
            return search;
        }
        return null;
    }

    private static boolean isEmptyIntervalIn(FunctionExpression call) {
        return call.getArgumentCount() == 2
                && call.getOverload() != null
                && call.getOverload().getFactory().isIntervalSearch()
                && call.argumentAt(1) instanceof ConstantExpression interval
                && IntervalSearch.isSingleIntervalText(2, interval.getDataType())
                && interval.getIntervalSearch() == null;
    }

    private static boolean isIntervalIn(FunctionExpression call) {
        return intervalSearch(call) != null || isEmptyIntervalIn(call);
    }

    private static boolean isJitOperator(String name) {
        return switch (name) {
            case "=", "!=", "<>", "<", "<=", ">", ">=", "+", "-", "*", "/", "%", "and", "or" -> true;
            default -> false;
        };
    }

    // TIMESTAMP, TIMESTAMP_NS or DATE: the key types of InTimestampTimestampFunctionFactory.
    private static boolean isTemporal(int columnType) {
        return ColumnType.isTimestamp(columnType) || ColumnType.tagOf(columnType) == ColumnType.DATE;
    }

    private static boolean isTimestampConvertible(long value, int fromType, int toType) {
        try {
            ColumnType.getTimestampDriver(toType).from(value, fromType);
            return true;
        } catch (ImplicitCastException e) {
            return false;
        }
    }

    private static boolean isWidthSemanticsNode(BoundExpression node) {
        return node != null && (kind(node) == OPERATION || kind(node) == FUNCTION && SqlKeywords.isInKeyword(operator(node)));
    }

    private static int kind(BoundExpression node) {
        if (node instanceof FunctionExpression call) {
            if (!SqlKeywords.isInKeyword(call.getName())) {
                return OPERATION;
            }
            return call.isSetOperation() || isIntervalIn(call) ? SET_OPERATION : FUNCTION;
        }
        if (node instanceof ColumnExpression) {
            return LITERAL;
        }
        return node instanceof BindVariableExpression ? BIND_VARIABLE : CONSTANT;
    }

    private static BoundExpression lhs(BoundExpression node) {
        return node instanceof FunctionExpression call && call.getArgumentCount() == 2 ? resolve(call.argumentAt(0)) : null;
    }

    private static BoundExpression operandAt(BoundExpression node, int index) {
        return resolve(((FunctionExpression) node).argumentAt(index));
    }

    /**
     * The operator a call node applies, or an empty name for any other node, so a column whose
     * name spells an operator never reads as one.
     */
    private static CharSequence operator(BoundExpression node) {
        if (node instanceof FunctionExpression call) {
            return "<>".equals(call.getName()) ? "!=" : call.getName();
        }
        return "";
    }

    private static int paramCount(BoundExpression node) {
        return node instanceof FunctionExpression call ? call.getArgumentCount() : 0;
    }

    private static BoundExpression resolve(BoundExpression node) {
        return node instanceof ConstantExpression constant && constant.getSource() != null ? constant.getSource() : node;
    }

    private static BoundExpression rhs(BoundExpression node) {
        if (!(node instanceof FunctionExpression call)) {
            return null;
        }
        return switch (call.getArgumentCount()) {
            case 1 -> resolve(call.argumentAt(0));
            case 2 -> isIntervalIn(call) ? call.argumentAt(1) : resolve(call.argumentAt(1));
            default -> null;
        };
    }

    /**
     * Post-order walk that visits the right operand before the left one, the order the IR
     * operands take on the backend's value stack.
     */
    private void traverse(BoundExpression node, Visitor visitor) throws SqlException {
        // Iterative: under -ea every NumericException the walk throws fills in the whole call
        // stack, so recursion made long AND chains quadratic. Re-entrant calls work above base.
        final IntList traverseIndexes = typeStack;
        final int base = traverseNodes.size();
        try {
            while (traverseNodes.size() > base || node != null) {
                if (node != null) {
                    if (!visitor.descend(node)) {
                        node = null;
                        continue;
                    }
                    traverseNodes.add(node);
                    traverseIndexes.add(0);
                    node = rhs(node);
                } else {
                    final int top = traverseNodes.size() - 1;
                    final BoundExpression peek = traverseNodes.getQuick(top);
                    final int paramCount = paramCount(peek);
                    final int index = traverseIndexes.getQuick(top);
                    if (paramCount < 3 ? index == 0 : index < paramCount) {
                        traverseIndexes.setQuick(top, index + 1);
                        node = paramCount < 3 ? lhs(peek) : argAt(peek, index);
                    } else {
                        traverseNodes.setPos(top);
                        traverseIndexes.setPos(top);
                        visitor.visit(peek);
                    }
                }
            }
        } finally {
            traverseNodes.setPos(base);
            traverseIndexes.setPos(base);
        }
    }

    private int columnIndex(BoundExpression node) {
        return node instanceof ColumnExpression column ? input.getColumnIndexById(column.getColumnId()) : -1;
    }

    private boolean descend(BoundExpression node) throws SqlException {
        if (predicateContext.inOperationNode != null && !predicateContext.currentInSerialization) {
            return false;
        }

        // Check if we're at the start of an arithmetic expression.
        predicateContext.onNodeDescended(node);

        // markIntCmpFloatOperand ran inside onNodeDescended and found a comparison operand it
        // cannot harmonise. Decline the whole filter here, where descend() can still throw, rather
        // than emit an (i32, f32) pairing whose comparison neither backend performs at f64.
        if (unwidenableIntCmpFloatNode != null) {
            final BoundExpression declined = unwidenableIntCmpFloatNode;
            unwidenableIntCmpFloatNode = null;
            throw SqlException.position(declined.getPosition())
                    .put("unsupported int-width expression vs float operand: ").put(token(declined));
        }

        // The bit equality stands as a predicate of its own, or as the operand of a NOT that does. A comparison
        // of its result, such as `__double_key_eq(a, b) = c`, runs on the Java filter.
        if (Chars.equals(operator(node), EqDoubleKeyFunctionFactory.NAME)) {
            final BoundExpression root = predicateContext.rootNode;
            if (root != node && !(SqlKeywords.isNotKeyword(operator(root)) && rhs(root) == node)) {
                throw SqlException.position(node.getPosition())
                        .put("key equality outside of a predicate: ").put(token(node));
            }
            bitEqualityNode = node;
            return true;
        }

        // A SYMBOL predicate compares symbol keys, so no arithmetic may run on them. The Java filter
        // compares the symbol with the text of the constant the binder folded an arithmetic subtree
        // into, so such a subtree stubs that constant for the backfill, and any other declines the JIT.
        if (predicateContext.isActive() && predicateContext.hasSymbolColumn && kind(node) == OPERATION
                && (isArithmeticOperation(node) || paramCount(node) == 1 && Chars.equals(operator(node), '-'))) {
            final ConstantExpression folded = foldedConstants.get(node);
            if (folded == null || !SymbolKeyExtractor.isKeyConstant(folded)) {
                throw SqlException.position(node.getPosition())
                        .put("operator: ").put(token(node)).put(" is not supported for SYMBOL type");
            }
            serializeConstantStub(node);
            return false;
        }

        // A pure-constant NARROW integer arithmetic subtree that a 64-bit peer reads. The Java
        // filter folds it to one IntConstant and the comparison reads that through getLong(), so
        // the whole subtree is a single 8-byte immediate to the backend. Emitting the operations at
        // INT width instead put i32 operands against i64 lanes, which markFoldedI64ConstArith's
        // caller had to answer by forcing the scalar backend - four rows per YMM iteration down to
        // one for every `long_col > <int literal chain>`. See markFoldedI64ConstArith for which
        // subtrees qualify; this runs before the block below so a fold root that also overflows INT
        // emits at 8 bytes rather than at 4.
        if (predicateContext.isActive() && kind(node) == OPERATION
                && i64FoldedArithRoots.contains(node)) {
            try {
                final long i8Imm = foldConstantArithWidthAware(node);
                predicateContext.markFoldedI8Imm();
                putOperand(IMM, I8_TYPE, i8Imm);
                return false;
            } catch (NumericException impossible) {
                // markFoldedI64ConstArith adds a node only after this same fold succeeded, and the
                // fold is a pure function of the subtree. Fail closed rather than emit narrow IR
                // into a 64-bit pairing.
                forceScalarMode = true;
            }
        }

        // Constant integer arithmetic subtree whose long-width fold does not fit INT. Its width
        // follows its DECLARED type, exactly as FunctionResolver#functionToConstant0 folds it: a
        // pure-INT subtree is an IntConstant holding the wrap, and only a genuine LONG operand
        // (arithExprType == I8) makes the subtree LONG and keeps the full value.
        if (predicateContext.isActive() && kind(node) == OPERATION) {
            try {
                long longVal = tryFoldConstantArith(node);
                if ((int) longVal != longVal) {
                    // Children are skipped, so flag the fold root as arithmetic
                    // and observe the emitted IMM (markFoldedI4Imm/I8Imm) for the
                    // scalar-mode forcer and getExecHint() mixed-size detection.
                    if (arithExprType(node) == I8_TYPE) {
                        // longVal is the unwrapped 64-bit fold, used above only to DETECT the
                        // out-of-INT-range root. The emitted immediate must instead mirror the
                        // Java filter's getLong() recursion, wrapping any narrow (INT-width)
                        // sub-subtree - e.g. (2e9 + 2e9) + 5e9 emits 4_705_032_704, not the
                        // unwrapped 9e9. Compute it before markFoldedI8Imm() so a fallback throw
                        // leaves no state set - the width-aware evaluator has its own reasons to
                        // decline, e.g. 5_000_000_000 + 7 / (65_536 * 65_536), whose divisor is a
                        // genuine 2^32 at long width but wraps to a zero divisor at INT width.
                        final long i8Imm = foldConstantArithWidthAware(node);
                        predicateContext.markFoldedI8Imm();
                        putOperand(IMM, I8_TYPE, i8Imm);
                    } else {
                        // Replicate the Java filter's per-op INT wrapping (getInt() recurses
                        // getInt()), which differs from (int) longVal for a non-modular operator
                        // such as division, e.g. (1000000 * 1000000) / 7.
                        int intVal = tryFoldConstantArithI4(node);
                        predicateContext.markFoldedI4Imm();
                        putOperand(IMM, I4_TYPE, intVal);
                    }
                    return false;
                }
            } catch (NumericException ignored) {
                // Not a pure-constant integer arithmetic subtree; descend normally.
            }
        }

        // Constant FLOAT/DOUBLE arithmetic subtree that is not finite. FunctionParser folds
        // every constant subtree bottom-up through functionToConstant0, whose FLOAT/DOUBLE
        // arms call FloatConstant#newInstance / DoubleConstant#newInstance - and both map
        // +/-Infinity and NaN onto the NULL sentinel. So the Java filter compares against
        // NULL. The IR carries the operations instead and the backend computes them, which
        // leaves the JIT comparing against a real infinity. The equality opcodes agree
        // either way (double_cmp_epsilon in jit/impl/x86.h calls any two non-finite values
        // equal, exactly as Numbers#equals does), but double_lt/le/gt/ge order an infinity
        // like an ordinary number while the Java filter orders NULL against nothing - so
        // every ordering operator selects a different row set. Decline and let the Java
        // filter evaluate the predicate.
        //
        // An INTEGER-typed subtree is left alone: the block above already mirrors the Java
        // filter's getInt()/getLong() recursion exactly, including its deliberate refusal to
        // fold a zero divisor (tryFoldConstantArith0) so that the native int32_div/int64_div
        // produces the same NULL sentinel DivInt/DivLong do. Judging "10 / 0" by float rules
        // would read it as an infinity and needlessly decline a filter that already agrees.
        //
        // Anything else is judged by the fold, and the fold is fail-CLOSED, because whether a
        // subtree even classifies as floating point depends on three token classifiers agreeing
        // - floatConstantTypeCode/longConstantTypeCode inside arithExprType, the numeric parsers
        // inside the fold, and createConstant inside the parser - and they do not: parseInt
        // takes the underscore separator CLAUDE.md mandates while parseDouble rejects it, and
        // floatConstantTypeCode does not know the 'd' suffix createConstant accepts. A leaf no
        // classifier recognises leaves the node UNDEFINED rather than F4/F8, so UNDEFINED has to
        // decline too: there is no evidence the backend would land on the value the parser folds.
        if (predicateContext.isActive() && kind(node) == OPERATION && isArithmeticOperation(node)) {
            final int arithType = arithExprType(node);
            if (arithType != I1_TYPE && arithType != I2_TYPE && arithType != I4_TYPE && arithType != I8_TYPE) {
                try {
                    if (!Numbers.isFinite(tryFoldConstantArithFloat(node))) {
                        throw SqlException.position(node.getPosition())
                                .put("non-finite constant arithmetic: ").put(token(node));
                    }
                } catch (NumericException notConstant) {
                    // Not a pure-constant arithmetic subtree at all; descend normally.
                }
            }
        }

        // Look ahead for negative const
        if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), "-")
                && kind(rhs(node)) == CONSTANT) {
            // Store negation node for later backfilling. The stub skips visit(), so the
            // predicate records the operator here: a CHAR or IPv4 predicate declines it at
            // exit, ahead of the backfill (see visit()).
            predicateContext.markUnaryMinus(node);
            serializeConstantStub(node);
            return false;
        }

        // Record where this ordering node's own IR begins. serializeCharOrdering() /
        // serializeIPv4Ordering() rewind to it before they re-traverse the operands. This sits
        // AFTER every route above that returns false, so a node that is never visited never pushes
        // a watermark and the stack stays paired with visit(). See orderingRewindOffsets.
        if (isOrderingComparison(node)) {
            orderingRewindNodes.add(node);
            orderingRewindOffsets.add(memory.getAppendOffset());
            orderingRewindBindVarSizes.add(bindVarFunctions.size());
        }

        return true;
    }

    private @Nullable CharSequence constantToken(ConstantExpression constant) {
        final int type = constant.getDataType();
        final long longValue = constant.getLongValue();
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.NULL -> "null";
            case ColumnType.BOOLEAN -> Boolean.toString(longValue != 0);
            case ColumnType.INT -> longValue == Numbers.INT_NULL ? "null" : numberToken((int) longValue, (char) 0);
            case ColumnType.LONG -> longValue == Numbers.LONG_NULL ? "null" : numberToken(longValue, 'L');
            case ColumnType.DOUBLE -> {
                final double value = constant.getDoubleValue();
                if (!Double.isFinite(value)) {
                    yield null;
                }
                final CharacterStoreEntry token = characterStore.newEntry();
                token.put(value);
                yield token.toImmutable();
            }
            case ColumnType.FLOAT -> {
                final float value = constant.getFloatValue();
                if (!Float.isFinite(value)) {
                    yield null;
                }
                final CharacterStoreEntry token = characterStore.newEntry();
                token.put(value).put('f');
                yield token.toImmutable();
            }
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> {
                if (longValue == GeoHashes.NULL) {
                    yield "null";
                }
                final CharacterStoreEntry token = characterStore.newEntry();
                token.put("##");
                for (int i = ColumnType.getGeoHashBits(type) - 1; i >= 0; i--) {
                    token.put((longValue >>> i & 1) == 0 ? '0' : '1');
                }
                yield token.toImmutable();
            }
            case ColumnType.CHAR -> quoted(constant.getChars());
            case ColumnType.STRING, ColumnType.VARCHAR -> {
                final CharSequence text = constant.getText();
                yield text == null ? "null" : quoted(text);
            }
            case ColumnType.DATE -> {
                if (longValue == Numbers.LONG_NULL) {
                    yield "null";
                }
                sink.clear();
                DateFormatUtils.appendDateTime(sink, longValue);
                yield quoted(sink);
            }
            case ColumnType.TIMESTAMP -> constant.getTimestampText() != null ? quoted(constant.getTimestampText())
                    : longValue == Numbers.LONG_NULL ? "null" : numberToken(longValue, 'L');
            default -> null;
        };
    }

    /**
     * Mirrors the shapes a plain SQL literal expresses and renders the token of every literal
     * constant on the way; the backend has no opcode for anything else. Walks iteratively and
     * rejects trees deeper than {@link #MAX_JIT_EXPRESSION_DEPTH} so downstream recursive passes
     * never overflow the thread stack.
     */
    private boolean hasJitShape(BoundExpression expression) {
        final int nodeBase = traverseNodes.size();
        final int indexBase = typeStack.size();
        BoundExpression cur = expression;
        try {
            while (true) {
                while (true) {
                    if (cur instanceof ColumnExpression column) {
                        if (!isDirectJitColumn(column)) {
                            return false;
                        }
                        cur = null;
                        break;
                    }
                    if (cur instanceof BindVariableExpression parameter) {
                        if (!parameter.isDirectReference()) {
                            return false;
                        }
                        cur = null;
                        break;
                    }
                    if (cur instanceof ConstantExpression constant) {
                        final FunctionExpression source = constant.getSource();
                        if (source == null) {
                            final CharSequence token = constant.isLiteral() ? constantToken(constant) : null;
                            if (token == null) {
                                return false;
                            }
                            constantTokens.put(constant, token);
                            cur = null;
                            break;
                        }
                        foldedConstants.put(source, constant);
                        cur = source;
                    }
                    if (!(cur instanceof FunctionExpression call)) {
                        return false;
                    }
                    if (traverseNodes.size() - nodeBase >= MAX_JIT_EXPRESSION_DEPTH) {
                        return false;
                    }
                    final String name = call.getName();
                    final int count = call.getArgumentCount();
                    if (isIntervalIn(call)) {
                        // The Java filter types an expression key and may search intervals over it; the JIT has no type for it
                        // before it visits the key's leaves, so it takes a column or a bind variable alone. The walks that read
                        // every constant's token read the interval's too; the range checks read the parsed intervals.
                        final BoundExpression key = call.argumentAt(0);
                        if (!(key instanceof ColumnExpression || key instanceof BindVariableExpression)) {
                            return false;
                        }
                        final ConstantExpression interval = (ConstantExpression) call.argumentAt(1);
                        constantTokens.put(interval, constantToken(interval));
                        if (isEmptyIntervalIn(call)) {
                            // An empty-interval IN emits a constant-false pairing and never reads the key,
                            // which column pruning may have dropped from the scan output.
                            if (!(key instanceof ColumnExpression column
                                    ? column.isDirectReference()
                                    : ((BindVariableExpression) key).isDirectReference())) {
                                return false;
                            }
                            cur = null;
                            break;
                        }
                        if (!(key instanceof ColumnExpression column
                                ? isDirectJitColumn(column)
                                : ((BindVariableExpression) key).isDirectReference())) {
                            return false;
                        }
                        cur = null;
                        break;
                    }
                    if (EqDoubleKeyFunctionFactory.NAME.equals(name)) {
                        // The backends compare the bits of two FLOAT or two DOUBLE columns as integers of their width, and
                        // no IR reads the bits of any other operand.
                        assert count == 2 : "the signature of " + name + " takes two arguments";
                        final BoundExpression left = call.argumentAt(0);
                        final BoundExpression right = call.argumentAt(1);
                        if (!(left instanceof ColumnExpression leftCol) || !(right instanceof ColumnExpression rightCol)
                                || !isDirectJitColumn(leftCol) || !isDirectJitColumn(rightCol)
                                || !isBitComparableColumnPair(leftCol, rightCol)) {
                            return false;
                        }
                        cur = null;
                        break;
                    }
                    if (count >= 2 && !hasJitCompatibleTimestampConstants(call)) {
                        return false;
                    }
                    final boolean isUnary = count == 1 && ("-".equals(name) || SqlKeywords.isNotKeyword(name));
                    if (!isUnary && (count != 2 || !isJitOperator(name)) && (count < 2 || !call.isAnd() && !SqlKeywords.isInKeyword(name))) {
                        return false;
                    }
                    traverseNodes.add(call);
                    typeStack.add(1);
                    cur = call.argumentAt(0);
                }
                while (traverseNodes.size() > nodeBase) {
                    final int top = traverseNodes.size() - 1;
                    final int indexTop = typeStack.size() - 1;
                    final FunctionExpression parent = (FunctionExpression) traverseNodes.getQuick(top);
                    final int nextIndex = typeStack.getQuick(indexTop);
                    if (nextIndex < parent.getArgumentCount()) {
                        typeStack.setQuick(indexTop, nextIndex + 1);
                        cur = parent.argumentAt(nextIndex);
                        break;
                    }
                    traverseNodes.setPos(top);
                    typeStack.setPos(indexTop);
                }
                if (cur == null) {
                    return true;
                }
            }
        } finally {
            traverseNodes.setPos(nodeBase);
            typeStack.setPos(indexBase);
        }
    }

    private boolean isBitComparableColumnPair(BoundExpression left, BoundExpression right) {
        if (!(left instanceof ColumnExpression) || !(right instanceof ColumnExpression)) {
            return false;
        }
        final int typeTag = ColumnType.tagOf(metadata.getColumnType(columnIndex(left)));
        return (typeTag == ColumnType.FLOAT || typeTag == ColumnType.DOUBLE)
                && typeTag == ColumnType.tagOf(metadata.getColumnType(columnIndex(right)));
    }

    private boolean isDirectJitColumn(ColumnExpression column) {
        final int index = input.getColumnIndexById(column.getColumnId());
        return column.isDirectReference() && index >= 0
                && metadata.getColumnIndexQuiet(metadata.getColumnName(index)) == index;
    }

    private boolean isWideLaneEligible(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == OPERATION
                && (SqlKeywords.isAndKeyword(operator(node)) || SqlKeywords.isOrKeyword(operator(node)))) {
            for (int i = 0, n = paramCount(node); i < n; i++) {
                if (!isWideLaneEligible(operandAt(node, i))) {
                    return false;
                }
            }
            return true;
        }
        if (kind(node) == OPERATION && SqlKeywords.isNotKeyword(operator(node))) {
            return isWideLaneEligible(rhs(node));
        }
        if (kind(node) == FUNCTION && SqlKeywords.isInKeyword(operator(node))) {
            return isWideLaneInEligible(node);
        }
        if (kind(node) == OPERATION && paramCount(node) == 2 && isComparisonToken(token(node))) {
            if (isWideLaneIntegerExpression(lhs(node)) && isWideLaneIntegerExpression(rhs(node))) {
                return true;
            }
            if (isWideLaneIntCmpFloatConstPair(lhs(node), rhs(node))
                    || isWideLaneIntCmpFloatConstPair(rhs(node), lhs(node))) {
                return true;
            }
            if (isWideLaneIntCmpFloatLeafPair(lhs(node), rhs(node))
                    || isWideLaneIntCmpFloatLeafPair(rhs(node), lhs(node))) {
                return true;
            }
            if (isWideLaneFloatComparisonOperand(lhs(node))
                    && isWideLaneFloatComparisonOperand(rhs(node))
                    && (containsFloatExpression(lhs(node)) || containsFloatExpression(rhs(node)))) {
                return true;
            }
            if (Chars.equals(operator(node), '=') || Chars.equals(operator(node), "!=")) {
                return isWideLaneEligible(lhs(node)) && isWideLaneEligible(rhs(node));
            }
            return false;
        }
        return false;
    }

    private CharSequence numberToken(long value, char suffix) {
        final CharacterStoreEntry token = characterStore.newEntry();
        token.put(value);
        if (suffix != 0) {
            token.put(suffix);
        }
        return token.toImmutable();
    }

    private CharSequence quoted(CharSequence value) {
        final CharacterStoreEntry token = characterStore.newEntry();
        ConstantExpression.putSqlLiteral(token, value);
        return token.toImmutable();
    }

    private CharSequence token(BoundExpression node) {
        if (node instanceof FunctionExpression) {
            return operator(node);
        }
        if (node instanceof ColumnExpression) {
            return metadata.getColumnName(columnIndex(node));
        }
        if (node instanceof BindVariableExpression parameter) {
            return parameter.getName();
        }
        return constantTokens.get(node);
    }

    /**
     * An INT leaf against a floating-point bound that {@link #markNarrowIntCmpFloatConst} widens.
     * Without this the shape matched neither branch above - the leaf is not a float expression and
     * the bound is not an integer constant - so it fell out of wide-lane mode, and the SX_I64 the
     * widening emits then forced the whole filter down to the SCALAR loop. Admitted here it runs
     * the four-lane loop instead: SX_I64 sign-extends the leaf into the low 128 bits and the bound
     * is already a double, which is the ungated (i64, f64) arm of the backend's {@code convert()}.
     * <p>
     * Restricted to INT. {@code avx2::sx_i64} widens an i32 lane and declines anything else, so a
     * BYTE or SHORT leaf has to keep the scalar fallback, where the backend sign-extends i8 and i16
     * explicitly. An arithmetic subtree is excluded too: it is not sign-extended at all (it has to
     * keep wrapping at i32), so only its constant widens and the pairing stays (i32, f64).
     */
    private boolean isWideLaneIntCmpFloatConstPair(BoundExpression leaf, BoundExpression constNode) {
        return leaf != null
                && (kind(leaf) == LITERAL || kind(leaf) == BIND_VARIABLE)
                && arithExprType(leaf) == I4_TYPE
                && isNarrowIntCmpWideningConst(constNode);
    }

    /**
     * A genuine INT leaf against an F4 operand: the pairing whose INT side
     * {@link #markIntCmpFloatOperand} hands to {@link #addI64WidenLeaf}. Serializing that leaf runs
     * {@link #maybeEmitI64Widening}, which emits the SX_I64 and sets
     * {@link #hasEmittedWideLaneConversion} - the flag {@link #getExecHint} needs before it can
     * answer {@link #EXEC_HINT_WIDE_LANE}.
     * <p>
     * The conjuncts are that marker's leaf-branch accept condition, so a pair this admits is a pair
     * the marker widens, rather than one the emission rules might yet decline the way
     * {@link #requiresWideLane} deliberately over-accepts.
     * <p>
     * Unadmitted, the shape matched no arm above - the INT leaf is neither a float expression nor a
     * numeric constant, and the F4 operand is neither an integer expression nor a widening constant
     * - so the emitted SX_I64 met the {@code !(isWideLaneMode && hasEmittedWideLaneConversion)}
     * term in {@code visit()} and forced the filter onto the SCALAR loop at one row per iteration,
     * where {@code avx2::convert}'s four-lane {@code (i64, f32)} arm ({@code jit/avx2.h:698-704}) runs
     * four.
     * <p>
     * I1 / I2 stay out: {@code avx2::sx_i64} widens an i32 lane and declines other widths
     * ({@code jit/avx2.h:534-539}), and the marker returns ahead of {@link #addI64WidenLeaf} for them
     * because a BYTE or SHORT value has an exact 32-bit float already.
     * {@link #isGenuineIntegerLeaf} keeps SYMBOL / IPv4 / GEOINT out, matching the fail-closed
     * backstop the marker applies to the same leaf.
     * <p>
     * Pinned by {@code CompiledFilterIRSerializerTest#testIntCmpFloatColumnWidensIntToI64} and
     * {@code CompiledFilterRegressionTest#testIntCmpFloatColumnWideLaneMatchesJavaFilter}.
     */
    private boolean isWideLaneIntCmpFloatLeafPair(BoundExpression intSide, BoundExpression floatSide) {
        return isFloatLeaf(floatSide)
                && isNarrowIntLeaf(intSide)
                && arithExprType(intSide) == I4_TYPE
                && isGenuineIntegerLeaf(intSide);
    }

    private boolean isWideLaneFloatComparisonOperand(BoundExpression node) {
        return isWideLaneFloatExpression(node) || isWideLaneNumericConstant(node);
    }

    private boolean isWideLaneFloatExpression(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == LITERAL || kind(node) == BIND_VARIABLE) {
            final int type = arithExprType(node);
            return type == F4_TYPE || type == F8_TYPE;
        }
        if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            return isWideLaneFloatExpression(rhs(node));
        }
        if (kind(node) == OPERATION && isArithmeticOperation(node)) {
            return isWideLaneFloatArithmeticOperand(lhs(node))
                    && isWideLaneFloatArithmeticOperand(rhs(node))
                    && (containsFloatExpression(lhs(node)) || containsFloatExpression(rhs(node)));
        }
        return false;
    }

    private boolean isWideLaneFloatArithmeticOperand(BoundExpression node) {
        return isWideLaneFloatExpression(node) || isWideLaneNumericConstant(node);
    }

    private boolean isWideLaneInEligible(BoundExpression node) {
        final BoundExpression key = argCount(node) > 0 ? inKey(node) : lhs(node);
        if (isWideLaneIntegerExpression(key)) {
            if (argCount(node) > 0) {
                for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                    if (!isWideLaneIntegerInElement(argAt(node, i))) {
                        return false;
                    }
                }
                return true;
            }
            return isWideLaneIntegerInElement(rhs(node));
        }
        if (isWideLaneFloatExpression(key)) {
            if (argCount(node) > 0) {
                for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                    if (!isWideLaneFloatInElement(argAt(node, i))) {
                        return false;
                    }
                }
                return true;
            }
            return isWideLaneFloatInElement(rhs(node));
        }
        return false;
    }

    private boolean isWideLaneIntegerExpression(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == LITERAL || kind(node) == BIND_VARIABLE) {
            final int type = arithExprType(node);
            return (type == I4_TYPE || type == I8_TYPE) && isGenuineIntegerLeaf(node);
        }
        if (kind(node) == CONSTANT) {
            return isIntegerConstant(node);
        }
        if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            return isWideLaneIntegerExpression(rhs(node));
        }
        if (kind(node) == OPERATION && isArithmeticOperation(node)) {
            return isWideLaneIntegerExpression(lhs(node)) && isWideLaneIntegerExpression(rhs(node));
        }
        return false;
    }

    // A genuine fixed-width integer column / bind-variable leaf (INT / LONG / DATE / TIMESTAMP).
    // SYMBOL, IPv4 and the GEO types share an I4 / I8 arithmetic code but do not compare as plain
    // integer lanes; SQL type checking already rejects such comparisons, so this only backstops
    // the wide-lane eligibility check defensively, mirroring isWidthSensitiveInKey.
    private boolean isGenuineIntegerLeaf(BoundExpression node) {
        final int typeTag;
        if (kind(node) == LITERAL) {
            final int index = columnIndex(node);
            if (index == -1) {
                return false;
            }
            typeTag = ColumnType.tagOf(metadata.getColumnType(index));
        } else if (kind(node) == BIND_VARIABLE) {
            final Function fn = lookupBindVariable(token(node));
            if (fn == null) {
                return false;
            }
            typeTag = ColumnType.tagOf(fn.getType());
        } else {
            return false;
        }
        return typeTag == ColumnType.INT
                || typeTag == ColumnType.LONG
                || typeTag == ColumnType.DATE
                || typeTag == ColumnType.TIMESTAMP;
    }

    private boolean isWideLaneIntegerInElement(BoundExpression node) {
        return isWideLaneIntegerExpression(node) || isNullConstant(node);
    }

    private boolean isWideLaneFloatInElement(BoundExpression node) {
        return isWideLaneNumericConstant(node) || isNullConstant(node);
    }

    private boolean isWideLaneNumericConstant(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            return isWideLaneNumericConstant(rhs(node));
        }
        final int type = arithExprType(node);
        return kind(node) == CONSTANT
                && (type == I4_TYPE || type == I8_TYPE || type == F4_TYPE || type == F8_TYPE);
    }

    private boolean isIntegerConstant(BoundExpression node) {
        if (node != null && kind(node) == OPERATION
                && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            return isIntegerConstant(rhs(node));
        }
        return node != null
                && kind(node) == CONSTANT
                && (arithExprType(node) == I4_TYPE || arithExprType(node) == I8_TYPE);
    }

    private boolean containsFloatExpression(BoundExpression node) {
        if (node == null) {
            return false;
        }
        final int cached = containsFloatCache.get(node);
        if (cached != NOT_CACHED) {
            return cached != 0;
        }
        final boolean hasFloatExpression = containsFloatExpression0(node);
        containsFloatCache.put(node, hasFloatExpression ? 1 : 0);
        return hasFloatExpression;
    }

    private boolean containsFloatExpression0(BoundExpression node) {
        if (kind(node) == LITERAL || kind(node) == BIND_VARIABLE) {
            final int type = arithExprType(node);
            return type == F4_TYPE || type == F8_TYPE;
        }
        return containsFloatExpression(lhs(node)) || containsFloatExpression(rhs(node));
    }

    private boolean requiresWideLane(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (SqlKeywords.isAndKeyword(operator(node)) || SqlKeywords.isOrKeyword(operator(node))) {
            for (int i = 0, n = paramCount(node); i < n; i++) {
                if (requiresWideLane(operandAt(node, i))) {
                    return true;
                }
            }
            return false;
        }
        if (SqlKeywords.isNotKeyword(operator(node))) {
            return requiresWideLane(rhs(node));
        }
        if (kind(node) == FUNCTION && SqlKeywords.isInKeyword(operator(node))) {
            final BoundExpression key = argCount(node) > 0 ? inKey(node) : lhs(node);
            if (argCount(node) > 0) {
                for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                    if (requiresWideLanePair(key, argAt(node, i))) {
                        return true;
                    }
                }
                return false;
            }
            return requiresWideLanePair(key, rhs(node));
        }
        if (kind(node) == OPERATION && paramCount(node) == 2
                && (Chars.equals(operator(node), '=') || Chars.equals(operator(node), "!="))
                && lhs(node).getDataType() == ColumnType.BOOLEAN
                && rhs(node).getDataType() == ColumnType.BOOLEAN) {
            return requiresWideLane(lhs(node)) || requiresWideLane(rhs(node));
        }
        return requiresWideLanePair(lhs(node), rhs(node))
                || requiresWideLaneArithmetic(lhs(node))
                || requiresWideLaneArithmetic(rhs(node));
    }

    private boolean requiresWideLaneArithmetic(BoundExpression node) {
        if (node == null) {
            return false;
        }
        final int cached = requiresWideLaneArithCache.get(node);
        if (cached != NOT_CACHED) {
            return cached != 0;
        }
        final boolean isWideLaneArithmeticRequired = requiresWideLaneArithmetic0(node);
        requiresWideLaneArithCache.put(node, isWideLaneArithmeticRequired ? 1 : 0);
        return isWideLaneArithmeticRequired;
    }

    private boolean requiresWideLaneArithmetic0(BoundExpression node) {
        if (kind(node) == OPERATION && isArithmeticOperation(node)) {
            if (arithExprType(node) == I8_TYPE && containsNarrowIntegerValue(node)) {
                return true;
            }
            if (isNarrowLaneDoubleConstArith(node)) {
                return true;
            }
            return requiresWideLaneArithmetic(lhs(node)) || requiresWideLaneArithmetic(rhs(node));
        }
        if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            return requiresWideLaneArithmetic(rhs(node));
        }
        return false;
    }

    private boolean requiresWideLanePair(BoundExpression lhs, BoundExpression rhs) {
        // NOTE: this accepts F8 as well as F4, while the widening is only ever EMITTED for F4
        // (isFloatLeaf). The asymmetry used to cost two separate things, and only the first of them
        // is settled here. It no longer costs AND_SC / OR_SC short-circuiting or predicate
        // reordering: serialize() runs the mixed-size detector whenever hasWideLaneConversionSource()
        // proves no conversion can be emitted, and that predicate reads the F4 rule this method
        // deliberately does not. It DOES still demote a filter such as
        // "adouble > 1.1 AND along > (2000000000 + 2000000000)" out of SINGLE_SIZE, which is the
        // cost the rest of this comment is about and which needs the visit() terms fixed first.
        //
        // Do NOT "fix" this by narrowing the clause to isFloatLeaf. Measured, that turns
        // "adouble > 1.1 AND along > (2000000000 + 2000000000)" from SINGLE_SIZE into SCALAR with
        // byte-identical IR, and the third case below from WIDE_LANE into SCALAR. Dropping the F8
        // trigger un-suppresses the two "!isWideLaneMode &&" terms in visit(), and those fire on
        // predicates where no widening is emitted at all. Tying those terms to an actually-emitted
        // widening is the real fix; until then the F8 trigger is load-bearing.
        if ((containsFloatExpression(lhs) && isFloatWideningConst(rhs))
                || (containsFloatExpression(rhs) && isFloatWideningConst(lhs))) {
            return true;
        }
        // An INT leaf against a widening floating-point bound emits SX_I64, and the four-lane loop
        // is the only vectorized one that implements it. Without this the pair was eligible but not
        // required, so isWideLaneMode stayed false and the emitted SX_I64 forced the filter all the
        // way down to SCALAR. See isWideLaneIntCmpFloatConstPair.
        if (isWideLaneIntCmpFloatConstPair(lhs, rhs) || isWideLaneIntCmpFloatConstPair(rhs, lhs)) {
            return true;
        }
        // An INT leaf against an F4 operand emits the same SX_I64, and the four-lane loop is again
        // the only vectorized one that implements it. Eligibility on its own leaves isWideLaneMode
        // false - serialize() ANDs isWideLaneEligible() with requiresWideLane() - and the emitted
        // SX_I64 would then force the filter to SCALAR. See isWideLaneIntCmpFloatLeafPair.
        if (isWideLaneIntCmpFloatLeafPair(lhs, rhs) || isWideLaneIntCmpFloatLeafPair(rhs, lhs)) {
            return true;
        }
        final int lhsType = arithExprType(lhs);
        final int rhsType = arithExprType(rhs);
        return (lhsType == I8_TYPE && rhsType == I4_TYPE && containsNarrowIntegerValue(rhs))
                || (rhsType == I8_TYPE && lhsType == I4_TYPE && containsNarrowIntegerValue(lhs))
                || requiresWideLaneArithmetic(lhs)
                || requiresWideLaneArithmetic(rhs);
    }

    private boolean containsNarrowIntegerValue(BoundExpression node) {
        if (node == null) {
            return false;
        }
        final int cached = containsNarrowIntCache.get(node);
        if (cached != NOT_CACHED) {
            return cached != 0;
        }
        final boolean hasNarrowIntegerValue = containsNarrowIntegerValue0(node);
        containsNarrowIntCache.put(node, hasNarrowIntegerValue ? 1 : 0);
        return hasNarrowIntegerValue;
    }

    private boolean containsNarrowIntegerValue0(BoundExpression node) {
        if (kind(node) == LITERAL || kind(node) == BIND_VARIABLE) {
            return arithExprType(node) == I4_TYPE;
        }
        return containsNarrowIntegerValue(lhs(node)) || containsNarrowIntegerValue(rhs(node));
    }

    /**
     * Writes IR of the filter described by the given expression tree to memory.
     *
     * @param predicate   bound filter predicate.
     * @param forceScalar set use only scalar instruction set execution hint in the returned options.
     * @param debug       set enable the debug flag in the returned options.
     * @param nullChecks  a flag for JIT, allowing or disallowing generation of null check
     * @return JIT compiler options stored in a single int in the following way:
     * <ul>
     * <li>1 LSB - debug flag</li>
     * <li>2-4 LSBs - filter's arithmetic type size (widest type size): 0 - 1B, 1 - 2B, 2 - 4B, 3 - 8B, 4 - 16B</li>
     * <li>5-6 LSBs - execution hint: 0 - scalar, 1 - single size (SIMD-friendly),
     * 2 - mixed sizes, 3 - four-lane SIMD</li>
     * <li>7 LSB - flag to include null checks for column values in compiled filter</li>
     * </ul>
     * <p>
     * Examples:
     * <ul>
     * <li>00000000 00000000 00000000 00100100 - 4B, mixed types, debug off, null checks disabled</li>
     * <li>00000000 00000000 00000000 01000111 - 8B, scalar, debug on, null checks enabled</li>
     * </ul>
     * @throws SqlException thrown when IR serialization failed.
     */
    public int serialize(BoundExpression predicate, boolean forceScalar, boolean debug, boolean nullChecks) throws SqlException {
        final int options = serializeFilter(predicate, forceScalar, debug, nullChecks);
        final CairoConfiguration configuration = executionContext.getCairoEngine().getConfiguration();
        final long capacity = (long) configuration.getSqlJitBindVarsMemoryPageSize() * configuration.getSqlJitBindVarsMemoryMaxPages();
        final long required = (long) bindVarFunctions.size() * BIND_VAR_SLOT_SIZE;
        if (required > capacity) {
            throw SqlException.position(predicate.getPosition())
                    .put("bind variables exceed JIT bind variable memory [required=").put(required)
                    .put(", capacity=").put(capacity).put(']');
        }
        return options;
    }

    private int serializeFilter(BoundExpression predicate, boolean forceScalar, boolean debug, boolean nullChecks) throws SqlException {
        if (!hasJitShape(predicate)) {
            throw SqlException.position(predicate.getPosition()).put("unsupported JIT filter expression");
        }
        final BoundExpression node = resolve(predicate);
        isWideLaneMode = !forceScalar && isWideLaneEligible(node) && requiresWideLane(node);
        // Detect if scalar mode is guaranteed by checking for mixed column sizes.
        // Short-circuit optimizations (including IN() short-circuit) only work correctly
        // in scalar mode, so we only enable them when scalar mode is certain.
        boolean scalarModeDetected = forceScalar;
        // Wide-lane mode suppresses the short-circuit path because AND_SC / OR_SC cannot branch per
        // SIMD lane. Entering the mode is not the same as emitting a conversion, though, and
        // requiresWideLane() deliberately over-accepts: when the prediction misses, getExecHint()
        // cannot answer EXEC_HINT_WIDE_LANE - its sole return of that hint sits behind
        // hasEmittedWideLaneConversion - so the wide-lane loop the suppression exists for is not
        // what runs. Suppressing the short-circuit there buys nothing and costs an evaluation of
        // every conjunct on every row, so only suppress it once a conversion is actually possible.
        //
        // Once a conversion IS possible the suppression covers the whole predicate, co-conjuncts
        // included: the gate below asks hasWideLaneConversionSource() about the ROOT node. That is
        // a choice rather than an oversight. A filter runs ONE backend loop - compiler.cpp:376-385
        // picks avx2_loop or scalar_loop once per istream, and jit/avx2.h's emit_code declines a
        // stream carrying And_Sc / Or_Sc - so a chain cannot short-circuit one conjunct and
        // vectorize another, and scoping the suppression to the conjunct that owns the source
        // changes which of the two loops the WHOLE filter runs rather than splitting the
        // difference. Measured on 20M rows over "f32 * 2.0 > B and l64 > 5" plus N-2 non-selective
        // conjuncts, four-lane against scalar-with-AND_SC, at 2 / 5 / 13 conjuncts:
        //   count(),   25% leading selectivity: 9 / 19 / 43 ms against 79 / 79 / 92;
        //              0.05%:                   8 / 19 / 43 ms against 20 / 25 / 22;
        //   sum(l1),   25%:                     51 / 62 / 91 ms against 101 / 101 / 114;
        //              0.05%:                   9 / 21 / 48 ms against 24 / 21 / 25.
        // The short circuit is ahead in two of those twelve cells, both the last cell of a 0.05%
        // row: a very selective leading conjunct in front of a 13-conjunct chain. serialize() is
        // handed the tree and the table metadata, not the data distribution, so it cannot tell
        // that case from the identically shaped filter over different data. Within the SCALAR loop
        // the short circuit does earn its keep: scalar with AND_SC against scalar without, same
        // shapes, reads 20 / 25 / 22 ms against 35 / 67 / 153 at 0.05% selectivity. Keeping that
        // path open where the mode is set but the tree owns no conversion source is what the
        // !hasWideLaneConversionSource() term below is for.
        //
        // That term reads a PREDICTION of its own, though: the gate runs before anything is
        // serialized, and hasEmittedWideLaneConversion is set - if it is set at all - by that
        // serialization. So a filter can enter the mode, own a source, lose its short circuit here
        // and still land on the scalar loop. "adouble * 1.0 > 1.00000003 and
        // afloat + 5_000_000_000 > 1.5" does exactly that today, pinned IR-for-IR - a plain (&&) at
        // OptionsHint.SCALAR - by
        // CompiledFilterIRSerializerTest#testFloatArithI64ConstantForcesScalarNotWideLane. Trading
        // the prediction for the fact means serializing, reading the hint back and retrying on the
        // short-circuit path, which this gate does not attempt.
        // CompiledFilterIRSerializerTest#testWideLaneSourceSuppressesShortCircuitFilterWide and
        // CompiledFilterRegressionTest#testDoubleConstArithChainWithLongConjunctVectorizes pin both
        // halves of the trade.
        if (!scalarModeDetected && (!isWideLaneMode || !hasWideLaneConversionSource(node))) {
            scalarModeDetector.clear();
            traverse(node, scalarModeDetector);
            scalarModeDetected = scalarModeDetector.hasMixedSizes();
        }

        // Check if we can apply predicate reordering for short-circuit evaluation
        if (scalarModeDetected) {
            if (isPureAndChain(node)) {
                collectedPredicates.clear();
                collectAndPredicates(node, collectedPredicates);
                if (collectedPredicates.size() > 1) {
                    sortPredicates(collectedPredicates, false);
                    return serializePredicatesAndSc(collectedPredicates, forceScalar, debug, nullChecks);
                }
            } else if (isPureOrChain(node)) {
                collectedPredicates.clear();
                collectOrPredicates(node, collectedPredicates);
                if (collectedPredicates.size() > 1) {
                    sortPredicates(collectedPredicates, true);
                    return serializePredicatesOrSc(collectedPredicates, forceScalar, debug, nullChecks);
                }
            }
        }

        // Not a pure AND/OR chain or SIMD mode possible, use normal serialization
        traverse(node, irEmitter);
        putOperator(RET);

        ensureOnlyVarSizeHeaderChecks();
        final int options = getOptions(forceScalar, debug, nullChecks);
        assert areWideLaneWidthsHarmonised(options);
        return options;
    }

    private void visit(BoundExpression node) throws SqlException {
        int argCount = paramCount(node);
        if (argCount == 0) {
            switch (kind(node)) {
                case LITERAL -> serializeColumn(node, node.getPosition(), token(node));
                case BIND_VARIABLE -> serializeBindVariable(node);
                // Write stub values to be backfilled later
                default -> serializeConstantStub(node);
            }
        } else {
            serializeOperator(node, argCount, kind(node));
            maybeEmitI64ArithRootWidening(node);
            // Pairs with the push at the end of descend(). serializeCharOrdering() /
            // serializeIPv4Ordering() only READ the top of the stack, so the pop belongs here,
            // where it runs under the very same condition the push did.
            if (isOrderingComparison(node)) {
                orderingRewindNodes.setPos(orderingRewindNodes.size() - 1);
                orderingRewindOffsets.setPos(orderingRewindOffsets.size() - 1);
                orderingRewindBindVarSizes.setPos(orderingRewindBindVarSizes.size() - 1);
            }
        }

        boolean predicateLeft = predicateContext.onNodeVisited(node);

        if (predicateLeft) {
            // We're out of a predicate

            // Arithmetic in an IPv4 or CHAR predicate. The Java filter answers `ip - ip2` and
            // `ip - '1.1.1.1'` with a signed LONG (IPv4MinusIPv4FunctionFactory), LONG_NULL for a
            // NULL operand, and `ip + 1` / `ip - 1` with an IPv4 that is NULL for a NULL operand or
            // for a carry out of 32 bits. The backends run i32 arithmetic on the raw lane instead:
            // IPv4 NULL is zero there, the difference wraps, and every constant and comparison in
            // the predicate keeps the COLUMN's typing - the NULL constant is the IPv4 zero
            // sentinel, and the ordering operators take the unsigned IPv4 expansion, which reads a
            // negative difference as a huge address. `(ip - ip2) < (ip2 - ip)` answered NO rows
            // over a table where every row has ip = 1.1.1.1 and ip2 = 1.1.1.2, and
            // `(ip - '1.1.1.1') = NULL` selected the row whose difference is ZERO instead of the
            // row whose ip is NULL.
            //
            // CHAR takes the same route one lane narrower. The Java filter answers `c - d` with a
            // signed INT: SubIntFunction reads each operand through CharFunction#getInt, which
            // maps a digit CHAR to its numeric value and throws ImplicitCastException for any other
            // CHAR, NULL included. The backends subtract the raw i16 lanes, read a NULL lane as
            // zero rather than failing, and the ordering operators take the unsigned CHAR
            // expansion, which reads a zero difference as CHAR NULL and a negative one as a code
            // point above every positive one. `(c - d) < (d - c)` answered NO rows over a table
            // where every row has c = '1' and d = '2', and so did `(c - c) <= (d - d)`.
            //
            // A unary minus takes the same route. isArithmeticOperation() does not report it
            // (paramCount < 2), so the predicate tracks it apart from hasArithmeticOperations,
            // which forceScalarMode below derives from: a numeric `-abyte > afloat` keeps its
            // vectorised path. The Java filter answers `-c` with a SHORT (NegShortFunction over
            // CharFunction#getShort: the digit value negated, ImplicitCastException for any other
            // CHAR) and reads that SHORT as a CHAR again at the comparison, so -'0' is CHAR NULL;
            // the backends negated the raw i16 code point, and `-c > d` answered EVERY row over a
            // table where c = '0'. A negated CHAR literal never reaches visit() at all: descend()
            // stubs `-<constant>` for the backfill, and serializeConstant() emitted the code point
            // with the sign dropped, so `c < -'5'` compiled as `c < '5'`.
            //
            // A SYMBOL predicate never gets here with arithmetic: descend() stubs or declines it.
            //
            // Until the serializer types an arithmetic node by its own result, decline the
            // predicate; the Java filter is always correct. This runs ahead of the constant
            // backfill so that the decline names the operator rather than a constant the backfill
            // would have refused for its own reasons.
            final int predicateColumnTypeTag = ColumnType.tagOf(predicateContext.columnType);
            if ((predicateColumnTypeTag == ColumnType.IPv4 || predicateColumnTypeTag == ColumnType.CHAR)
                    && (predicateContext.hasArithmeticOperations || predicateContext.unaryMinusNode != null)) {
                final BoundExpression operatorNode = predicateContext.arithmeticNode != null
                        ? predicateContext.arithmeticNode
                        : predicateContext.unaryMinusNode;
                if (operatorNode != null) {
                    throw SqlException.position(operatorNode.getPosition())
                            .put("operator: ").put(token(operatorNode))
                            .put(" is not supported for ").put(ColumnType.nameOf(predicateColumnTypeTag))
                            .put(" type");
                }
                throw SqlException.position(node.getPosition())
                        .put("arithmetic is not supported for ").put(ColumnType.nameOf(predicateColumnTypeTag))
                        .put(" type");
            }

            // A comparison - or an IN pairing - inside this predicate that reads NO column, under a
            // predicate whose columns are not numeric. Every constant the serializer emits takes
            // its type from predicateContext.columnType, which the columns of the WHOLE predicate
            // set, and a STRING bind variable takes its symbol table from
            // predicateContext.symbolColumnIndex the same way. That is sound only while the
            // comparison itself reads one of those columns, because the Java filter types a
            // comparison from its OWN operands - for a column-free one those are the literals'
            // own types, and for a non-numeric predicate the two are different TYPES rather than
            // two widths of one:
            //   ('60.108.156.35' >= '249.79.14.15') = (ip > '128.0.0.0')
            // orders two STRINGs in the Java filter ('6' > '2', so true) and two IPv4 addresses
            // here (0x3C6C9C23 >= 0xF94F0E0F, so false), and the compiled filter answered with the
            // COMPLEMENT of the Java row set. Both backends were wrong the same way, so parity
            // between them never flagged it. SYMBOL reaches the same mis-typing through plain
            // equality - two constants absent from the table both resolve to VALUE_NOT_FOUND, so
            // they compare EQUAL - and so do UUID (one uuid, two hex spellings), TIMESTAMP and
            // DATE (one instant, two spellings, or a zone offset that reverses the string order).
            // CHAR happens to agree, because a one-character literal orders the same either way,
            // but on the values rather than on the typing.
            //
            // A NUMERIC predicate is exempt: there the constant is a number to both engines and
            // only its WIDTH is in question, which the whole i64WidenConstants /
            // narrowKeptConstants machinery already settles for a column-free comparison as much as
            // for any other - `((a * b) = -727_379_968) = (nl > 0)` over a LONG column, or
            // `:bv > 16777216.0`, which an INT bind variable types on its own.
            //
            // So is a predicate that types NOTHING, which an AND / OR conjunct holding only
            // constants is: isTopLevelOperation does not admit AND or OR, so each conjunct is its
            // own predicate. There, an un-folded constant has no width to be emitted at and
            // serializeConstant declines with "all constants expression" already; what survives is
            // exactly the pure-constant ARITHMETIC subtree descend() folds to one immediate ahead
            // of the observer, mirroring the fold the Java filter performs -
            // `NOT ((2_097_152 * 2_097_152 * 2_097_152) = (65_536 * 32_768))`.
            //
            // `column op literal` is untouched - the shape the IPv4 and CHAR quoted-literal support
            // exists for carries a column and keeps compiling, nested in another comparison as well
            // as at the predicate root.
            //
            // Three families of shape lose JIT here that the mis-typing never made WRONG, because
            // their operands answer the same under either typing. The CHAR pair above is one; the
            // other two are a comparison of the reserved BOOLEAN keywords - `(true = false) = b0` -
            // and a comparison the bind variable service types rather than the predicate, as in
            // `(:tv > '2020-01-01') = (t2 > '2020-06-01')` or `(:tv > :tv2) = (t2 > '2020-06-01')`.
            // Every operand of those is a constant or a bind variable, so the comparison holds one
            // value for the whole scan. The predicate it sits in still reaches a column through its
            // OTHER comparison, though, and the decline takes the whole filter to the Java one, so
            // that column's scan pays the Java-filter cost for a comparison that was never wrong.
            // For the bind variable family the typing is sound on its own terms rather than by
            // luck of the values: serializeBindVariable types a non-STRING bind variable from the
            // bind variable service, which is where the Java filter types it too. The verdict
            // declines it all the same rather than carving it out: the CHAR and BOOLEAN pairs agree
            // on the VALUES only, every type the ordering, symbol and bind variable paths gain
            // would have to re-establish a carve-out, and the bind variable pair has a spelling
            // that compiles already - the AND conjunct the single-comparison exemption in
            // onNodeDescended admits.
            if (columnFreeComparisonNode != null
                    && predicateContext.columnType != ColumnType.UNDEFINED
                    && !isNumeric(ColumnType.tagOf(predicateContext.columnType))) {
                throw SqlException.position(columnFreeComparisonNode.getPosition())
                        .put("comparison without a column operand: ")
                        .put(token(columnFreeComparisonNode));
            }

            // Fail closed on a widening mark that never reached maybeEmitI64ArithRootWidening.
            // markIntCmpFloatOperand marks the subtree while descending the predicate, and every
            // route that emits it runs before this point, so a mark still outstanding here means
            // descend() skipped the node (a constant fold, an IN element the pairing can never
            // match) and the comparison would reach the backend as the (i32, f32) pairing this
            // fix removes. Decline the filter instead - the Java filter is always correct.
            if (emittedI64WidenArithRoots.size() < i64WidenArithRoots.size()) {
                throw SqlException.position(node.getPosition())
                        .put("unwidened int-width expression vs float operand: ").put(token(node));
            }

            // Force scalar mode if the predicate has byte or short arithmetic operations.
            // SIMD mode operates at byte/short width and overflows on intermediate values
            // (e.g. SHORT * SHORT for c1=200 yields -25536, not 40000); scalar mode upcasts
            // to int. This applies whether the predicate is all-narrow (maxSize <= 2) or
            // mixes narrow with wider operands -- both are unsafe under SIMD.
            // Also force scalar when leaf promotion emits an i64-widen leaf but the filter will
            // NOT run the four-lane WIDE_LANE loop, which is the only one that implements SX_I64.
            // getExecHint() emits WIDE_LANE only when isWideLaneMode AND hasEmittedWideLaneConversion;
            // gating on isWideLaneMode alone left a hole where a wide-lane filter (e.g. a float
            // comparison) suppressed the scalar force yet emitted no conversion, so the i64 leaf
            // rode a SINGLE_SIZE (4-byte-lane) loop as an 8-byte immediate. Gate on the same
            // condition as the hint so the IR and the hint stay consistent.
            // A widened integer CONSTANT emits no SX_I64 and carries only that lane-width hazard,
            // so it answers hasWidthChangingI64WidenConstant() rather than joining the leaf set -
            // a predicate the observer already reports at 8 bytes keeps its vectorized loop.
            //
            // Its suppression cannot be decided HERE, though. "The filter will not run the
            // four-lane loop" is only knowable once the whole tree has been traversed, and
            // traverse() descends the right operand first, so the conjunct written LAST is
            // serialized FIRST: reading hasEmittedWideLaneConversion mid-traversal made the chosen
            // execution mode depend on the order the conjuncts were written in, a four-rows-per-
            // iteration swing from reordering a WHERE clause. Accumulate the answer per filter and
            // let getExecHint() resolve it against the settled flag.
            //
            // The leaf term below does not need the same treatment, but for three separate reasons
            // rather than one blanket rule. Six of the ten addI64WidenLeaf call sites mark a
            // narrow-int LEAF - markNarrowIntCmpFloatConst, markIntCmpFloatOperand,
            // markCmpOperandWidenedToI64, markWidthSemanticsOperand, markNarrowConstCmpWidenNode's
            // IN key and markNarrowConstCmpWidenPair - and serializing that leaf runs
            // maybeEmitI64Widening (from serializeColumn / serializeBindVariable), which emits the
            // SX_I64 and sets hasEmittedWideLaneConversion in the same predicate, ahead of this
            // gate. Three mark a bare CONSTANT, for which no SX_I64 is ever emitted:
            // markFloatCmpConst sets hasEmittedWideLaneConversion itself at mark time when
            // isWideLaneMode is set, and when it is not, the isWideLaneMode factor of this term is
            // already false, so the force fires whatever the flag holds; markNarrowConstCmpWidenNode
            // reaches its element loop only after marking the IN key above; and
            // markNarrowConstCmpWidenPair marks its constant beside the leaf it marks in the same
            // call.
            // maybeWidenCmpConstOperand is the tenth, and the only one that leaves a CONSTANT in
            // the set with no leaf behind it. The first term above does NOT cover it either: it
            // fires against an INT (I4) arithmetic operand, which hasArithmeticOperations reports
            // but hasNarrowInt() - I1 / I2 only - does not, and maxSize() is 4. Its two arms are
            // settled outside this gate instead. The integer arm (anint * 2 > 5_000_000_000) folds
            // the comparison to I8, so markCmpOperandWidenedToI64 has already handed the arithmetic
            // operand to forceScalarOnUnharmonisedNarrowArith, which sets forceScalarMode at mark
            // time for every such subtree holding a column or bind variable. The float arm
            // (anint + 0 > 16777216.0) leaves the filter wide-lane INELIGIBLE:
            // isWideLaneIntCmpFloatConstPair admits only a bare LITERAL / BIND_VARIABLE, the
            // integer arm of isWideLaneEligible needs both operands to be integer expressions and a
            // floating constant is not one, and its float arm needs containsFloatExpression on an
            // operand, which a subtree of narrow arithExprType cannot have. The IN spellings that
            // reach maybeWidenCmpConstOperand are ineligible on the same footing:
            // isWideLaneInEligible admits an element only when it is an integer expression or NULL,
            // which a floating constant is not. isWideLaneEligible is conjunctive over the tree, so
            // isWideLaneMode is false for the whole filter, the first factor of this term is
            // unconditionally true, and the force fires in every conjunct order.
            hasPendingWidthChangingI64Constant |= hasWidthChangingI64WidenConstant();
            forceScalarMode |= (predicateContext.hasArithmeticOperations
                    && (predicateContext.localTypesObserver.maxSize() <= 2
                    || predicateContext.localTypesObserver.hasNarrowInt()))
                    || (!(isWideLaneMode && hasEmittedWideLaneConversion) && i64WidenLeaves.size() > 0);

            // Then backfill constants and symbol bind variables and clean up
            try {
                backfillNodes.forEach(backfillNodeConsumer);
                backfillNodes.clear();
            } catch (SqlWrapperException e) {
                throw e.wrappedException;
            }
        }
    }

    private static int columnTypeCode(int columnTypeTag) {
        return switch (columnTypeTag) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.GEOBYTE -> I1_TYPE;
            case ColumnType.SHORT, ColumnType.GEOSHORT, ColumnType.CHAR -> I2_TYPE;
            case ColumnType.INT, ColumnType.IPv4, ColumnType.GEOINT, ColumnType.SYMBOL -> I4_TYPE;
            case ColumnType.FLOAT -> F4_TYPE;
            case ColumnType.LONG, ColumnType.GEOLONG, ColumnType.DATE, ColumnType.TIMESTAMP -> I8_TYPE;
            case ColumnType.DOUBLE -> F8_TYPE;
            case ColumnType.LONG128, ColumnType.UUID -> I16_TYPE;
            case ColumnType.STRING -> STRING_HEADER_TYPE;
            case ColumnType.BINARY -> BINARY_HEADER_TYPE;
            case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> VARCHAR_HEADER_TYPE;
            default -> UNDEFINED_CODE;
        };
    }

    /**
     * Returns {@link #F4_TYPE} or {@link #F8_TYPE} when {@code token} is the
     * lexical form of a FLOAT or DOUBLE constant, {@link #UNDEFINED_CODE}
     * otherwise. Recognises a trailing {@code 'f'/'F'} suffix as FLOAT, and
     * a {@code '.'}, {@code 'e'} or {@code 'E'} character anywhere in the
     * token as DOUBLE; quoted, prefixed and bind-variable-shaped tokens
     * return {@code UNDEFINED_CODE} so {@link NarrowI64WidenDetector}
     * doesn't mistake a date string or geo-hash literal for a numeric
     * constant.
     */
    private static int floatConstantTypeCode(CharSequence token) {
        int len = token.length();
        if (len == 0) {
            return UNDEFINED_CODE;
        }
        // Reserved literal keywords (true / false) embed an 'e' that would
        // otherwise trip the float scan below. Bail out before the numeric
        // shape checks; null is rejected here too for symmetry with
        // longConstantTypeCode, even though its shape would not match this
        // detector.
        if (isReservedConstantKeyword(token)) {
            return UNDEFINED_CODE;
        }
        char first = token.charAt(0);
        if (first == '\'' || first == '"' || first == '`' || first == '#' || first == ':') {
            return UNDEFINED_CODE;
        }
        char last = token.charAt(len - 1);
        if ((last == 'f' || last == 'F') && len > 1) {
            return F4_TYPE;
        }
        for (int i = 0; i < len; i++) {
            char c = token.charAt(i);
            if (c == '.' || c == 'e' || c == 'E') {
                return F8_TYPE;
            }
        }
        return UNDEFINED_CODE;
    }

    /**
     * Reports whether the subtree reads a COLUMN. Constants and bind variables deliberately do not
     * count: a constant takes its type from {@link PredicateContext#columnType} and a STRING bind
     * variable takes its symbol table from {@link PredicateContext#symbolColumnIndex}, both of
     * which the columns of the WHOLE predicate set, so neither is evidence about the node it sits
     * under.
     */
    private static boolean hasColumnOperand(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == LITERAL) {
            return true;
        }
        if (hasColumnOperand(lhs(node)) || hasColumnOperand(rhs(node))) {
            return true;
        }
        for (int i = 0, n = argCount(node); i < n; i++) {
            if (hasColumnOperand(argAt(node, i))) {
                return true;
            }
        }
        return false;
    }

    // A binary numeric comparison operator: the shapes where a narrow-int leaf and
    // an out-of-INT-range constant read at long width in the Java filter.
    private static boolean isComparisonToken(CharSequence token) {
        return Chars.equals(token, "=")
                || Chars.equals(token, "<>") || Chars.equals(token, "!=")
                || Chars.equals(token, "<") || Chars.equals(token, "<=")
                || Chars.equals(token, ">") || Chars.equals(token, ">=");
    }

    private static boolean isGeoHash(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> true;
            default -> false;
        };
    }

    // Stands for PredicateType.NUMERIC
    private static boolean isNumeric(int columnTypeTag) {
        return switch (columnTypeTag) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                 ColumnType.DOUBLE, ColumnType.LONG128 -> true;
            default -> false;
        };
    }

    private static boolean isReservedConstantKeyword(CharSequence token) {
        return SqlKeywords.isNullKeyword(token)
                || SqlKeywords.isTrueKeyword(token)
                || SqlKeywords.isFalseKeyword(token);
    }

    private static boolean isVarSizeType(int type) {
        return type == STRING_HEADER_TYPE || type == BINARY_HEADER_TYPE || type == VARCHAR_HEADER_TYPE;
    }

    /**
     * Returns {@link #I8_TYPE} when {@code token} is the lexical form of a
     * LONG integer constant, {@link #UNDEFINED_CODE} otherwise. Recognises a
     * trailing {@code 'L'/'l'} suffix or a magnitude that overflows
     * {@code int}; non-numeric and float-shaped tokens return
     * {@code UNDEFINED_CODE}. {@link #arithExprType} reads it so a literal LONG operand
     * (e.g. {@code c4 * c8 >= -432577L}) types its enclosing arithmetic node I8.
     */
    private static int longConstantTypeCode(CharSequence token) {
        int len = token.length();
        if (len == 0) {
            return UNDEFINED_CODE;
        }
        // Reserved literal keywords (null / NULL, true, false) end in
        // 'l' / 'e' and would otherwise be folded into a bogus I8
        // observation by the suffix check below. They have their own
        // dedicated emission paths in serializeConstant.
        if (isReservedConstantKeyword(token)) {
            return UNDEFINED_CODE;
        }
        char first = token.charAt(0);
        if (first == '\'' || first == '"' || first == '`' || first == '#' || first == ':') {
            return UNDEFINED_CODE;
        }
        // Floats are detected separately; do not classify them as LONG.
        if (floatConstantTypeCode(token) != UNDEFINED_CODE) {
            return UNDEFINED_CODE;
        }
        char last = token.charAt(len - 1);
        if (last == 'L' || last == 'l') {
            return I8_TYPE;
        }
        // No suffix: classify by magnitude. A parseInt success means the
        // value fits in i32; a parseLong success after parseInt failure means
        // it doesn't and the constant is effectively LONG.
        try {
            Numbers.parseInt(token);
            return UNDEFINED_CODE;
        } catch (NumericException ignored) {
        }
        try {
            Numbers.parseLong(token);
            return I8_TYPE;
        } catch (NumericException ignored) {
        }
        return UNDEFINED_CODE;
    }

    /**
     * Narrows a folded intermediate to the width the Java filter folds it at and maps a
     * non-finite result onto NaN, mirroring {@code FloatConstant#newInstance} /
     * {@code DoubleConstant#newInstance}, which both hand back the NULL constant for
     * anything {@link Numbers#isFinite(double)} rejects.
     */
    private static double normalizeConstantFold(double value, boolean isFloat) {
        final double v = isFloat ? (float) value : value;
        return Numbers.isFinite(v) ? v : Double.NaN;
    }

    /**
     * Reads a constant leaf of a folded arithmetic subtree as a double, mirroring the ladder
     * {@code FunctionResolver#createConstant} walks: {@code null}/{@code nan} give the NULL
     * constant, then {@code parseInt}, {@code parseLong}, {@code parseDouble}, {@code parseFloat}
     * in that order. Going through the same ladder rather than {@code parseDouble} alone is what
     * lets the fold read the shapes the type classifiers admit but a single parser does not -
     * {@code parseInt} takes the underscore thousands separator that {@code parseDouble} rejects,
     * and {@code parseDouble} takes the {@code 'd'} suffix. Throws {@link NumericException} for
     * every remaining shape (quoted literals, {@code true}/{@code false}, geo hashes, type
     * constants), which the caller turns into a declined filter.
     */
    private static double parseFoldLeaf(CharSequence token) throws NumericException {
        if (SqlKeywords.isNullKeyword(token) || SqlKeywords.isNanKeyword(token)) {
            return Double.NaN;
        }
        // Skip the integer rungs for a token that is lexically floating point. They could only
        // throw, and NumericException#instance() allocates and fills in a stack trace under -ea,
        // which the surefire argLine enables - so two doomed parses per FLOAT/DOUBLE leaf are not
        // free on the compile path.
        if (floatConstantTypeCode(token) == UNDEFINED_CODE) {
            try {
                return Numbers.parseInt(token);
            } catch (NumericException notInt) {
                // fall through to the next width, as createConstant does
            }
            try {
                return Numbers.parseLong(token);
            } catch (NumericException notLong) {
                // fall through
            }
        }
        try {
            return Numbers.parseDouble(token);
        } catch (NumericException notDouble) {
            // fall through
        }
        return Numbers.parseFloat(token);
    }

    /**
     * Promotes two arithmetic operand type codes to the result type code of a
     * binary arithmetic operation, following QuestDB's widening rules: a
     * DOUBLE / FLOAT operand makes the result floating point, otherwise the
     * result is the wider of the two integer widths. Returns
     * {@link #UNDEFINED_CODE} when either operand is not a recognised numeric
     * type.
     */
    private static int promoteArithType(int a, int b) {
        if (a == UNDEFINED_CODE || b == UNDEFINED_CODE) {
            return UNDEFINED_CODE;
        }
        if (a == F8_TYPE || b == F8_TYPE) {
            return F8_TYPE;
        }
        if (a == F4_TYPE || b == F4_TYPE) {
            return F4_TYPE;
        }
        // Integer widths order as I1=0 < I2=1 < I4=2 < I8=4, so the wider type
        // is the larger code.
        return Math.max(a, b);
    }

    // Adds a leaf / constant node to the i64-widen set. The set dedups by node identity: the same
    // node can be reached by more than one marker pass.
    private void addI64WidenLeaf(BoundExpression node) {
        i64WidenLeaves.add(node);
    }

    /**
     * Classifies the arithmetic result type code of a numeric expression
     * subtree (column / bind variable / numeric constant / + - * / over them),
     * or {@link #UNDEFINED_CODE} for anything that is not pure numeric
     * arithmetic. Mirrors the implicit-promotion rules the Java filter applies,
     * so {@link #markWidthSemantics} can find the LONG-width subtrees whose
     * narrow operands the Java filter reads at 64 bits.
     */
    private int arithExprType(BoundExpression node) {
        if (node == null) {
            return UNDEFINED_CODE;
        }
        final int cached = arithExprTypeCache.get(node);
        if (cached != NOT_CACHED) {
            return cached;
        }
        final int typeCode = arithExprType0(node);
        arithExprTypeCache.put(node, typeCode);
        return typeCode;
    }

    private int arithExprType0(BoundExpression node) {
        switch (kind(node)) {
            case LITERAL: {
                int index = columnIndex(node);
                if (index == -1) {
                    return UNDEFINED_CODE;
                }
                return columnTypeCode(ColumnType.tagOf(metadata.getColumnType(index)));
            }
            case BIND_VARIABLE: {
                Function bindFunction = lookupBindVariable(token(node));
                return bindFunction != null
                        ? bindVariableTypeCode(ColumnType.tagOf(bindFunction.getType()))
                        : UNDEFINED_CODE;
            }
            case CONSTANT: {
                int typeCode = floatConstantTypeCode(token(node));
                if (typeCode != UNDEFINED_CODE) {
                    return typeCode;
                }
                typeCode = longConstantTypeCode(token(node));
                if (typeCode != UNDEFINED_CODE) {
                    return typeCode;
                }
                // Plain int literal stays I4; non-numeric tokens are not arithmetic.
                try {
                    Numbers.parseInt(token(node));
                    return I4_TYPE;
                } catch (NumericException notInt) {
                    return UNDEFINED_CODE;
                }
            }
            case OPERATION: {
                if (paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
                    return arithExprType(rhs(node));
                }
                if (!isArithmeticOperation(node)) {
                    return UNDEFINED_CODE;
                }
                // Promotion only: an INT arithmetic subtree stays I4 however large its
                // mathematical result, because it wraps mod 2^32 at runtime and its constant fold
                // is an IntConstant. Only a genuine 64-bit operand promotes it to I8.
                return promoteArithType(arithExprType(lhs(node)), arithExprType(rhs(node)));
            }
            default:
                return UNDEFINED_CODE;
        }
    }

    /**
     * Asserts that no binary operator in a finished wide-lane IR stream leaves an integer operand
     * pairing that the four-lane loop neither receives already harmonised nor harmonises itself.
     * <p>
     * The four-lane backend loads a 4-byte column as four packed i32 in the low half of the
     * register while an 8-byte column spans all four 64-bit lanes, so an operand pairing nothing
     * harmonises compares against adjacent rows. Two pairings reach that state, for opposite
     * reasons:
     * <ul>
     * <li>an i8 or i16 operand beside an i64 one. {@code avx2::convert()} carries no arm for
     * either width, so the pairing falls through to the terminal
     * {@code lhs.dtype() != rhs.dtype()} decline at {@code jit/avx2.h:786-788} and the filter
     * loses its compiled backend to the Java one.</li>
     * <li>a narrow-int IMMEDIATE beside an i64 operand. {@code convert()} does sign-extend the i32
     * side here, but only the frontend knows which width the JAVA filter reads at, and an
     * immediate has no width of its own - the frontend picks it. A narrow immediate beside an i64
     * is therefore the frontend disagreeing with itself rather than a conversion for the backend
     * to make, and this assert is what turned {@code QueryFuzzTest}'s
     * {@code (i64 114763L)(i32 446488L)(-)} into a test failure instead of a silent reliance on
     * the backstop. See {@code CompiledFilterRegressionTest#testNarrowConstOperandOfLongArithWidensAndMatchesJava}.</li>
     * </ul>
     * A narrow COLUMN or bind-variable read beside an i64 is neither. {@code avx2::read_mem} loads
     * an i32 column into the low 128 bits ({@code jit/avx2.h:362}, {@code :398}) precisely so
     * {@code convert()}'s i32-with-i64 arm can {@code sx_i64} it ({@code jit/avx2.h:675-679},
     * {@code :693-697}), and {@code compiler.cpp:378} runs WIDE_LANE at four lanes unconditionally,
     * which is the lane count those arms gate on. A column also carries the same value at either
     * width, so the Java filter and the backend agree without the frontend choosing anything.
     * {@code serializeUntypedNumber} emits exactly that shape - an INT-range constant at I8
     * against a 4-byte MEM - for a predicate whose local {@link TypesObserver} is mixed-size, which
     * {@code testWideLaneNarrowColumnAgainstWidenedImmIsHarmonised} drives straight through
     * {@link #serialize}. Integer-to-float pairings stay excluded: {@code convert()} handles them
     * outright.
     * <p>
     * Runs under {@code -ea} only, so it costs nothing in production.
     */
    private boolean areWideLaneWidthsHarmonised(int options) {
        return ((options >> 4) & 3) != EXEC_HINT_WIDE_LANE || !hasUnharmonisedOperandWidths();
    }

    /**
     * Walks the finished IR stream and reports whether any binary operator pairs two operands the
     * four-lane loop will not harmonise.
     * <p>
     * {@code avx2::emit_bin_op} types the instruction it emits from the LEFT operand alone, after
     * {@code avx2::convert()} has had its chance to promote one side. Every conversion
     * {@code convert()} performs that changes a lane width - {@code sx_i64}, {@code cvt_itod},
     * {@code cvt_ftod}, {@code cvt_ltod} - produces exactly four results, so each is correct at
     * four lanes and only at four lanes. Two narrow-with-i64 pairings still count there: an i8 or
     * i16 operand, which {@code convert()} has no arm for at any lane count, and a narrow-int
     * IMMEDIATE, which counts because the FRONTEND owns which width the Java filter reads at and an
     * immediate has no width of its own. A narrow COLUMN read does not count - the backend's
     * {@code sx_i64} is the designed load path for it, and it carries the same value at either
     * width. See {@link #isWideLaneUnharmonisedPairing}.
     * <p>
     * A var-size header needs no exclusion here. {@code ensureOnlyVarSizeHeaderChecks} lets it
     * reach a binary operator only as an {@code IS [NOT] NULL} check, {@code serializeNull} spells
     * that sentinel as an I8 immediate for STRING, BINARY and VARCHAR alike, and every var-size
     * header type observes as eight bytes, so the pairing is same-width and the walk does not
     * report it.
     */
    private boolean hasUnharmonisedOperandWidths() {
        // Operator instructions pad their options field with zero, and I1_TYPE is zero, so the
        // stack has to carry widths derived from the opcode rather than the encoded field.
        // UNDEFINED_CODE marks a value whose width is not a lane width (a comparison mask, or a
        // type this check does not reason about); pairings involving one are skipped.
        //
        // The walk stops at the append offset rather than at the mapped size: everything past
        // the append offset is uninitialised or a previous filter's IR.
        typeStack.clear();
        for (long offset = 0, n = memory.getAppendOffset(); offset < n; offset += INSTRUCTION_SIZE) {
            final int opCode = memory.getInt(offset);
            switch (opCode) {
                case RET:
                    return false;
                case VAR:
                case MEM:
                    pushType(memory.getInt(offset + Integer.BYTES));
                    break;
                case IMM: {
                    // A narrow-int immediate rides with NARROW_IMM_WIDTH_OFFSET added to its type
                    // code, so isWideLaneUnharmonisedPairing() can separate it from a column read
                    // of the same width. laneTypeCode() strips it everywhere a width is what the
                    // walk needs.
                    final int typeCode = memory.getInt(offset + Integer.BYTES);
                    pushType(isNarrowIntTypeCode(typeCode) ? typeCode + NARROW_IMM_WIDTH_OFFSET : typeCode);
                    break;
                }
                case SX_I64:
                    popType();
                    pushType(I8_TYPE);
                    break;
                case NEG:
                    // Value-preserving: keeps its operand's width.
                    break;
                case NOT:
                    popType();
                    pushType(UNDEFINED_CODE);
                    break;
                case AND:
                case OR:
                    popType();
                    popType();
                    pushType(UNDEFINED_CODE);
                    break;
                case EQ:
                case NE:
                case LT:
                case LE:
                case GT:
                case GE:
                case NOT_LT:
                case NOT_LE:
                case NOT_GT:
                case NOT_GE:
                case ADD:
                case SUB:
                case MUL:
                case DIV: {
                    final int lhsType = popType();
                    final int rhsType = popType();
                    if (isWideLaneUnharmonisedPairing(lhsType, rhsType)
                            || isWideLaneUnharmonisedPairing(rhsType, lhsType)) {
                        return true;
                    }
                    final boolean isComparison = opCode != ADD && opCode != SUB && opCode != MUL && opCode != DIV;
                    // A comparison yields a lane mask, not a value of either operand's width. An
                    // arithmetic result keeps a width but drops the immediate marker: whatever the
                    // frontend chose for the operands, what the operator leaves behind is a value
                    // the BACKEND computed, and convert() widens it exactly as it widens a column
                    // read. Dropping the marker can only remove a report, never invent one.
                    // arithResultTypeCode() owns which type the result carries - the widths order
                    // the codes, but an (i64, f32) pairing lands on f64 rather than on either.
                    pushType(isComparison ? UNDEFINED_CODE : arithResultTypeCode(lhsType, rhsType));
                    break;
                }
                default:
                    // An opcode this check does not model: drop the width information rather
                    // than guess at its arity.
                    typeStack.clear();
            }
        }
        return false;
    }

    /**
     * Returns the type code the backend leaves on its value stack for an ADD, SUB, MUL or DIV over
     * this pairing, mirroring {@code avx2::convert()}'s promotion table.
     * <p>
     * The type codes are ordered by width with one exception - {@code F4_TYPE} (3) sorts BELOW
     * {@code I8_TYPE} (4) - so {@code Math.max} over them answers convert()'s result for every
     * pairing but one. For {@code (i64, f32)} convert() sends BOTH sides through {@code cvt_ltod} /
     * {@code cvt_ftod} and the operator lands on f64 ({@code jit/avx2.h}, the i64-with-f32 and
     * f32-with-i64 arms), while {@code Math.max} answers i64 - the integer code - because 4 &gt; 3.
     * <p>
     * That one cell is not cosmetic: {@link #isWideLaneUnharmonisedPairing} keys its narrow-int
     * IMMEDIATE arm on {@code laneTypeCode(wideEntry) == I8_TYPE} to mean "an i64 operand", so a
     * float-producing subtree that reports itself as i64 makes an enclosing i32 immediate look
     * unharmonised and trips the {@link #areWideLaneWidthsHarmonised} assert. The pairing it
     * reports is really {@code (i32 imm, f64)}, which convert()'s {@code cvt_itod} arm harmonises
     * at four lanes, so the filter it declined was correct all along -
     * {@code CompiledFilterRegressionTest#testIntColumnVsNarrowConstPlusLongFloatArithMatchesJava}
     * pins the rows against the Java filter and
     * {@code CompiledFilterIRSerializerTest#testLongFloatArithUnderNarrowIntImmediateStaysWideLane}
     * pins the IR and the hint.
     * <p>
     * An i8 or i16 operand needs no arm here. convert() carries no case for either width, so such a
     * pairing declines and the filter falls back to the Java one whatever this returns.
     */
    private static int arithResultTypeCode(int lhsEntry, int rhsEntry) {
        final int lhs = laneTypeCode(lhsEntry);
        final int rhs = laneTypeCode(rhsEntry);
        if ((lhs == I8_TYPE && rhs == F4_TYPE) || (lhs == F4_TYPE && rhs == I8_TYPE)) {
            return F8_TYPE;
        }
        return Math.max(lhs, rhs);
    }

    /**
     * Reports whether {@code narrowEntry} is a narrow operand the FOUR-LANE loop leaves
     * unharmonised beside the i64 operand {@code wideEntry}. Callers ask it both ways round, so
     * this arm handles one direction only.
     * <p>
     * An i8 or i16 operand qualifies whatever produced it: {@code avx2::convert()} has no arm for
     * either width, so the pairing reaches the terminal {@code lhs.dtype() != rhs.dtype()} decline
     * at {@code jit/avx2.h:786-788} and the filter falls back to the Java one.
     * <p>
     * An i32 operand qualifies only when it is an IMMEDIATE. {@code convert()}'s i32-with-i64 arm
     * sign-extends the i32 side ({@code jit/avx2.h:675-679}, {@code :693-697}) and
     * {@code compiler.cpp:378} runs WIDE_LANE at the four lanes those arms gate on, so the backend
     * closes the gap either way - but an immediate carries no width of its own, and the frontend
     * that picked one for it is the only party that knows which width the Java filter reads at. A
     * column or bind-variable read has a width the Java filter reads at too, and sign extension
     * preserves its value, so the two agree with nothing for the frontend to decide.
     */
    private static boolean isWideLaneUnharmonisedPairing(int narrowEntry, int wideEntry) {
        if (laneTypeCode(wideEntry) != I8_TYPE) {
            return false;
        }
        final int narrowType = laneTypeCode(narrowEntry);
        if (narrowType == I1_TYPE || narrowType == I2_TYPE) {
            return true;
        }
        return narrowType == I4_TYPE && narrowEntry >= NARROW_IMM_WIDTH_OFFSET;
    }

    /**
     * Strips the {@link #NARROW_IMM_WIDTH_OFFSET} marker a narrow-int IMM rides with, leaving the
     * plain type code every width comparison needs. Every other entry - {@link #UNDEFINED_CODE}
     * included - passes through untouched, because {@link #hasUnharmonisedOperandWidths} adds the
     * offset only to I1_TYPE, I2_TYPE and I4_TYPE, and {@link #ensureOnlyVarSizeHeaderChecks}
     * pushes every operand unmarked.
     */
    private static int laneTypeCode(int stackEntry) {
        return stackEntry >= NARROW_IMM_WIDTH_OFFSET ? stackEntry - NARROW_IMM_WIDTH_OFFSET : stackEntry;
    }

    /**
     * Removes and returns the top of {@link #typeStack}, or {@link #UNDEFINED_CODE} when the walk
     * asks for a value the stream never pushed.
     * <p>
     * The IR walks push {@code UNDEFINED_CODE} for every value whose width is not a lane width, so
     * the stack has to carry -1 as an ordinary entry. {@link io.questdb.std.IntStack} cannot: it
     * spells an absent entry as -1 too and returns that from {@code pop()} WITHOUT removing the
     * element, so a pushed UNDEFINED stays on the stack for good and the walk's depth drifts from
     * the backend's by one on every comparison mask. A drifted stack pairs a live operand against
     * a stale mask, and {@link #isWideLaneUnharmonisedPairing} skips a mask, so the drift can only hide a
     * mixed-width pairing - never invent one.
     */
    private int popType() {
        final int n = typeStack.size();
        if (n == 0) {
            return UNDEFINED_CODE;
        }
        final int typeCode = typeStack.getQuick(n - 1);
        typeStack.setPos(n - 1);
        return typeCode;
    }

    private void pushType(int typeCode) {
        typeStack.add(typeCode);
    }

    private void backfillConstant(long offset, final BoundExpression node) throws SqlException {
        int position = node.getPosition();
        CharSequence token = token(node);
        boolean isNegated = false;
        // Check for the negation case
        if (kind(node) == OPERATION) {
            final BoundExpression operand = rhs(node);
            position = operand.getPosition();
            token = token(operand);
            isNegated = true;
        }

        serializeConstant(offset, position, token, isNegated,
                isI64WidenLeaf(node) || i64WidenConstants.contains(node),
                narrowKeptConstants.contains(node), intWidthNullElements.contains(node));
    }

    private void backfillNode(long key, BoundExpression value) {
        try {
            switch (kind(value)) {
                case CONSTANT:
                    backfillConstant(key, value);
                    break;
                case OPERATION:
                    if (predicateContext.hasSymbolColumn) {
                        backfillSymbolFoldedConstant(key, value);
                    } else {
                        // constant negation case
                        backfillConstant(key, value);
                    }
                    break;
                case BIND_VARIABLE:
                    backfillSymbolBindVariable(key, value);
                    break;
                default:
                    throw SqlException.position(value.getPosition())
                            .put("unexpected backfill token: ")
                            .put(token(value));
            }
        } catch (SqlException e) {
            throw new SqlWrapperException(e);
        }
    }

    private void backfillSymbolBindVariable(long offset, final BoundExpression node) throws SqlException {
        if (predicateContext.symbolColumnIndex == -1) {
            throw SqlException.position(node.getPosition())
                    .put("symbol column index is missing for bind variable: ")
                    .put(token(node));
        }

        Function varFunction = getBindVariableFunction(node.getPosition(), token(node));

        final int columnType = varFunction.getType();
        // Treat string bind variable to be of the symbol type
        if (columnType != ColumnType.STRING) {
            throw SqlException.position(node.getPosition())
                    .put("unexpected symbol bind variable type: ")
                    .put(ColumnType.nameOf(columnType));
        }

        int typeCode = bindVariableTypeCode(ColumnType.tagOf(columnType));
        if (typeCode == UNDEFINED_CODE) {
            throw SqlException.position(node.getPosition())
                    .put("unsupported bind variable type: ")
                    .put(ColumnType.nameOf(columnType));
        }

        bindVarFunctions.add(new CompiledFilterSymbolBindVariable(varFunction, predicateContext.symbolColumnIndex));
        int index = bindVarFunctions.size() - 1;

        putOperand(offset, VAR, typeCode, index);
    }

    private void backfillSymbolFoldedConstant(long offset, final BoundExpression node) throws SqlException {
        serializeSymbol(offset, node.getPosition(), token(node), foldedConstants.get(node).getSymbolKeyText());
    }

    /**
     * The value of {@code operand} when it is a quoted CHAR literal the literal-specialised
     * ordering forms can pick a shape from, and {@link Numbers#CHAR_NULL} otherwise: for a column,
     * a bind variable, an arithmetic subtree, an unquoted number, and for the NULL literal itself,
     * whose zero is neither positive nor negative and so has no shape of its own. The value only
     * selects the form; the literal still reaches the stream through the ordinary stub-and-backfill
     * route of {@link #serializeConstant}, so it is typed exactly as the general expansion types it.
     */
    private char charOrderingLiteral(BoundExpression operand) {
        if (kind(operand) != CONSTANT) {
            return Numbers.CHAR_NULL;
        }
        final CharSequence token = token(operand);
        if (token.length() != 3 || !Chars.isQuoted(token)) {
            return Numbers.CHAR_NULL;
        }
        return token.charAt(1);
    }

    /**
     * Collects all predicates from an AND chain into the provided list.
     */
    private void collectAndPredicates(BoundExpression node, ObjList<BoundExpression> predicates) {
        if (node == null) {
            return;
        }
        if (kind(node) == OPERATION && SqlKeywords.isAndKeyword(operator(node))) {
            for (int i = 0, n = paramCount(node); i < n; i++) {
                collectAndPredicates(operandAt(node, i), predicates);
            }
        } else {
            predicates.add(node);
        }
    }

    /**
     * Collects all predicates from an OR chain into the provided list.
     */
    private void collectOrPredicates(BoundExpression node, ObjList<BoundExpression> predicates) {
        if (node == null) {
            return;
        }
        if (kind(node) == OPERATION && SqlKeywords.isOrKeyword(operator(node))) {
            collectOrPredicates(lhs(node), predicates);
            collectOrPredicates(rhs(node), predicates);
        } else {
            predicates.add(node);
        }
    }

    /**
     * Computes the priority of each predicate once, into {@code predicatePriorities}, so that
     * {@link #sortPredicates(ObjList, boolean)} reads a pre-computed int per predicate instead of
     * re-walking its subtree.
     */
    private void computePredicatePriorities(ObjList<BoundExpression> predicates, IntList predicatePriorities) {
        predicatePriorities.clear();
        for (int i = 0, n = predicates.size(); i < n; i++) {
            final int priority = getPredicatePriority(predicates.getQuick(i));
            // The counting sort indexes its buckets by priority, so a new PRIORITY_* constant outside
            // the range has to raise PRIORITY_COUNT with it.
            assert priority >= 0 && priority < PRIORITY_COUNT;
            predicatePriorities.add(priority);
        }
    }

    /**
     * Drops every {@link #backfillNodes} entry a rewind to {@code offset} invalidates, keeping the
     * ones below it. The map is keyed by the memory offset the stub occupies, so an entry at or
     * above the rewind point names bytes the expansion is about to overwrite with something else -
     * {@link #backfillNode} would then write a constant over an unrelated instruction. Entries
     * below the rewind point belong to siblings the ordering node has no business discarding, which
     * is what a blanket {@code clear()} got wrong: for {@code (achar < 'x') = true} it threw away
     * the deferred {@code true} stub whose backfill is what declines JIT for the shape.
     */
    private void discardBackfillNodesFrom(long offset) {
        final LongList doomedOffsets = tmpLongs;
        doomedOffsets.clear();
        final long[] offsets = backfillNodes.keys();
        for (int i = 0, n = offsets.length; i < n; i++) {
            // An empty slot holds the map's -1 no-entry key, which is below any append offset.
            if (offsets[i] >= offset) {
                doomedOffsets.add(offsets[i]);
            }
        }
        for (int i = 0, n = doomedOffsets.size(); i < n; i++) {
            backfillNodes.remove(doomedOffsets.getQuick(i));
        }
    }

    /**
     * Rejects a filter that reaches a var-size column outside an {@code IS [NOT] NULL} check, and
     * an opcode the serializer left as a stub. Every caller runs it over a finished stream, so a
     * rejection here loses the filter its compiled backend and {@code SqlCodeGenerator} falls back
     * to the Java one.
     * <p>
     * The walk stops at the append offset rather than at the mapped size: {@code SqlCodeGenerator}
     * serializes every JIT filter of a session into ONE buffer and hands it back with
     * {@code truncate()}, which resets the append offset without zeroing, so everything past that
     * offset is the PREVIOUS filter's IR and a buffer nothing has written yet holds whatever
     * {@code malloc()} left there. All three callers run this immediately after
     * {@code putOperator(RET)} and the walk returns at that {@code RET} - which sits one
     * instruction inside the append offset - before it can reach a stale byte, so the two bounds
     * answer alike. The append offset is what keeps that a property of the METHOD rather than of
     * its callers: a caller that asked the question before emitting its {@code RET} would
     * otherwise read the previous filter's tail and reject the current filter for a pairing it
     * never emitted, or for a stub it never wrote.
     */
    private void ensureOnlyVarSizeHeaderChecks() throws SqlException {
        typeStack.clear();
        for (long offset = 0, n = memory.getAppendOffset(); offset < n; offset += INSTRUCTION_SIZE) {
            int opCode = memory.getInt(offset);
            int typeCode = memory.getInt(offset + Integer.BYTES);
            switch (opCode) {
                case -1:
                    throw SqlException.$(0, "invalid opcode");
                case RET:
                    return;
                case VAR:
                case MEM:
                case IMM:
                    pushType(typeCode);
                    break;
                case NEG:
                case NOT:
                case SX_I64:
                    popType();
                    pushType(typeCode);
                    break;
                default:
                    // If none of the above, assume it's a binary operator
                    int lhsType = popType();
                    int rhsType = popType();
                    if ((lhsType != rhsType && isVarSizeType(lhsType) && isVarSizeType(rhsType))
                            || (lhsType == rhsType && isVarSizeType(lhsType))) {
                        throw SqlException.$(0, "var-size columns can only be used in NULL checks");
                    }
                    // serializeNull() spells every var-size header NULL sentinel
                    // as an I8_TYPE IMM - STRING, BINARY and VARCHAR alike - so
                    // that IMM pushes a fixed-size type code and the rule above
                    // does not catch <varsize> >= null and similar. Only
                    // IS [NOT] NULL, which lowers to EQ/NE against the NULL header
                    // IMM, is meaningful for var-size operands; every other
                    // operator must fall back to the Java filter.
                    if ((isVarSizeType(lhsType) || isVarSizeType(rhsType))
                            && opCode != EQ && opCode != NE) {
                        throw SqlException.$(0, "var-size columns can only be used in NULL checks");
                    }
                    pushType(typeCode);
            }
        }
    }

    /**
     * Returns the first comparison - or {@code IN} pairing - in the subtree that reads no column at
     * all, or {@code null} when every one of them reads at least one. See {@link #visit} for what
     * that decides and why.
     */
    private BoundExpression findColumnFreeComparison(BoundExpression node) {
        if (node == null) {
            return null;
        }
        if (paramCount(node) > 0
                && ((paramCount(node) == 2 && isComparisonToken(token(node)))
                || SqlKeywords.isInKeyword(operator(node)))
                && !hasColumnOperand(node)) {
            return node;
        }
        BoundExpression found = findColumnFreeComparison(lhs(node));
        if (found != null) {
            return found;
        }
        found = findColumnFreeComparison(rhs(node));
        if (found != null) {
            return found;
        }
        for (int i = 0, n = argCount(node); i < n; i++) {
            found = findColumnFreeComparison(argAt(node, i));
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /**
     * Finds the column type involved in an operation.
     * Returns UNDEFINED if no column is found.
     */
    private int findOperandColumnType(BoundExpression node) {
        if (node == null) {
            return ColumnType.UNDEFINED;
        }
        if (kind(node) == LITERAL) {
            int index = columnIndex(node);
            if (index != -1) {
                return ColumnType.tagOf(metadata.getColumnType(index));
            }
        }
        // Recursively search children
        int leftType = findOperandColumnType(lhs(node));
        if (leftType != ColumnType.UNDEFINED) {
            return leftType;
        }
        return findOperandColumnType(rhs(node));
    }

    /**
     * The exact value of a numeric constant - bare, or under a unary minus - as the double the Java
     * filter compares against a FLOAT leaf, or {@link Double#NaN} when {@code node} is not one.
     * parseLong runs first: it accepts the underscore thousands separator (1_000_000) and
     * parseDouble does not, so a separated integer literal would otherwise read as non-numeric.
     * parseFloat runs last, for the {@code f}-suffixed spelling (16777216.0f) that parseDouble
     * rejects: the Java filter reads such a literal as a FLOAT constant and still promotes it to
     * double, so it needs the same widening analysis as its unsuffixed twin.
     */
    private double floatCmpConstValue(BoundExpression node) {
        final BoundExpression constNode;
        final boolean isNegated;
        if (kind(node) == CONSTANT) {
            constNode = node;
            isNegated = false;
        } else if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            constNode = rhs(node);
            isNegated = true;
        } else {
            return Double.NaN;
        }
        if (constNode == null || kind(constNode) != CONSTANT
                || token(constNode) == null || isReservedConstantKeyword(token(constNode))) {
            return Double.NaN;
        }
        double d;
        try {
            d = Numbers.parseLong(token(constNode));
        } catch (NumericException notLong) {
            try {
                d = Numbers.parseDouble(token(constNode));
            } catch (NumericException notDouble) {
                try {
                    d = Numbers.parseFloat(token(constNode));
                } catch (NumericException notNumeric) {
                    return Double.NaN;
                }
            }
        }
        return isNegated ? -d : d;
    }

    /**
     * Folds one operand's {@link #arithExprType} into a running
     * comparison-width accumulator. Unlike {@link #promoteArithType}, a
     * non-numeric ({@link #UNDEFINED_CODE}) operand is treated as identity
     * rather than absorbing the result: an IN list keeps its column operand last
     * in {@code args} (with {@code lhs} / {@code rhs} null in the multi-value
     * form), so a plain promote seeded from the null operands would stay
     * UNDEFINED and read a LONG-width fold as a wrapped I4.
     */
    private int foldCmpType(int cmpType, BoundExpression operand) {
        int operandType = arithExprType(operand);
        if (operandType == UNDEFINED_CODE) {
            return cmpType;
        }
        if (cmpType == UNDEFINED_CODE) {
            return operandType;
        }
        return promoteArithType(cmpType, operandType);
    }

    /**
     * Width-correct long fold, used ONLY to compute the immediate a LONG-width (I8) fold root
     * emits. It mirrors the Java filter's {@code getLong()} recursion: a narrow (INT-width)
     * node computes with per-op int wrapping and sign-extends, exactly as
     * {@code AddInt}/{@code MulInt}#getLong() do ({@code Numbers.intToLong(getInt())}); only a
     * genuine LONG-width node folds at 64-bit width.
     * <p>
     * It is deliberately separate from {@link #tryFoldConstantArith}, which folds every node at
     * 64-bit width so its {@code (int) v != v} check can DETECT an out-of-INT-range result and
     * flag a fold root. That detector must stay unwrapped; this evaluator must wrap narrow
     * sub-subtrees. So {@code (2_000_000_000 + 2_000_000_000) + 5_000_000_000} folds the inner
     * INT add to {@code -294_967_296} and emits {@code -294_967_296 + 5_000_000_000 =
     * 4_705_032_704}, where the plain long fold kept the unwrapped {@code 9_000_000_000}.
     * {@code Numbers.intToLong} maps {@code INT_NULL} onto {@code LONG_NULL}, so a narrow
     * sub-subtree that collapses onto its sentinel still poisons the enclosing fold to NULL.
     */
    private long foldConstantArithWidthAware(BoundExpression node) throws NumericException {
        if (node == null) {
            throw NumericException.INSTANCE;
        }
        // A narrow (I1/I2/I4) node wraps at INT width and sign-extends; the whole point of the
        // separate evaluator is to catch it here rather than fold it at long width.
        if (isNarrowIntTypeCode(arithExprType(node))) {
            return Numbers.intToLong(tryFoldConstantArithI4(node));
        }
        if (kind(node) == CONSTANT) {
            return Numbers.parseLong(token(node));
        }
        if (kind(node) != OPERATION) {
            throw NumericException.INSTANCE;
        }
        if (Chars.equals(operator(node), '-') && lhs(node) == null) {
            long operand = foldConstantArithWidthAware(rhs(node));
            return operand == Numbers.LONG_NULL ? Numbers.LONG_NULL : -operand;
        }
        // Reject a non-arithmetic token BEFORE folding either child. See tryFoldConstantArith0.
        // Unreachable while descend() is the only caller - tryFoldConstantArith has already
        // accepted the subtree by then - but the sentinel propagation below must never be the
        // first thing a new caller reaches.
        if (!isArithmeticOperation(node)) {
            throw NumericException.INSTANCE;
        }
        long left = foldConstantArithWidthAware(lhs(node));
        long right = foldConstantArithWidthAware(rhs(node));
        if (left == Numbers.LONG_NULL || right == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (Chars.equals(operator(node), '+')) {
            return left + right;
        }
        if (Chars.equals(operator(node), '-')) {
            return left - right;
        }
        if (Chars.equals(operator(node), '*')) {
            return left * right;
        }
        // isArithmeticOperation() above leaves only '/' here, and the tail re-checks rather than
        // asserting: isArithmeticOperation() is shared with a dozen other call sites, so an operator
        // added to it - QuestDB does have a '%' - would otherwise reach this division. An assert
        // would catch that under -ea only, and every production JVM runs without it. Declining costs
        // nothing: descend() emits the subtree as per-op IR instead.
        if (!Chars.equals(operator(node), '/')) {
            throw NumericException.INSTANCE;
        }
        if (right == 0L) {
            throw NumericException.INSTANCE;
        }
        return left / right;
    }

    /**
     * The zero-based index an indexed bind variable token names, or -1 for a named one.
     */
    private static int bindVariableIndex(int position, CharSequence token) throws SqlException {
        if (token.charAt(0) == ':') {
            return -1;
        }
        try {
            final int variableIndex = Numbers.parseInt(token, 1, token.length());
            if (variableIndex < 1) {
                throw SqlException.$(position, "invalid bind variable index [value=").put(variableIndex).put(']');
            }
            return variableIndex - 1;
        } catch (NumericException e) {
            throw SqlException.$(position, "invalid bind variable index [value=").put(token).put(']');
        }
    }

    private Function bindVariable(int position, CharSequence token, int index) throws SqlException {
        final BindVariableService bindVariableService = getBindVariableService();
        final Function bindFunction = index < 0 ? bindVariableService.getFunction(token) : bindVariableService.getFunction(index);
        if (bindFunction == null) {
            throw SqlException.position(position).put("failed to find function for bind variable: ").put(token);
        }
        return bindFunction;
    }

    private int bindVariableType(int position, CharSequence token) throws SqlException {
        return bindVariable(position, token, bindVariableIndex(position, token)).getType();
    }

    private Function getBindVariableFunction(int position, CharSequence token) throws SqlException {
        final int index = bindVariableIndex(position, token);
        final int type = bindVariable(position, token, index).getType();
        return index < 0 ? new NamedParameterLinkFunction(Chars.toString(token), type) : new IndexedParameterLinkFunction(index, type, position);
    }

    private BindVariableService getBindVariableService() throws SqlException {
        final BindVariableService bindVariableService = executionContext.getBindVariableService();
        if (bindVariableService == null) {
            throw SqlException.$(0, "bind variable service is not provided");
        }
        return bindVariableService;
    }

    private int getExecHint(boolean forceScalar) {
        final TypesObserver typesObserver = predicateContext.globalTypesObserver;
        if (!forceScalar && !forceScalarMode) {
            if (isWideLaneMode && hasEmittedWideLaneConversion) {
                // The four-lane loop carries eight-byte lanes by construction, so a widened I8
                // immediate fits it whatever the observed columns are.
                return EXEC_HINT_WIDE_LANE;
            }
            // Every other vectorized loop takes its lane width from the observed columns, which
            // never count a widened immediate, so a filter holding one must stay off them. This is
            // the deferred half of visit()'s scalar force - see hasWidthChangingI64WidenConstant().
            if (!hasPendingWidthChangingI64Constant) {
                return typesObserver.hasMixedSizes() ? EXEC_HINT_MIXED_SIZE_TYPE : EXEC_HINT_SINGLE_SIZE_TYPE;
            }
        }
        return EXEC_HINT_SCALAR;
    }

    private int getOptions(boolean forceScalar, boolean debug, boolean nullChecks) {
        final TypesObserver typesObserver = predicateContext.globalTypesObserver;
        int options = debug ? 1 : 0;
        final int typeSize = typesObserver.maxSize();
        if (typeSize > 0) {
            // typeSize is 2^n, so the number of trailing zeros is equal to log2
            final int log2 = Integer.numberOfTrailingZeros(typeSize);
            options = options | (log2 << 1);
        }

        final int execHint = getExecHint(forceScalar);
        options = options | (execHint << 4);

        options = options | ((nullChecks ? 1 : 0) << 6);
        return options;
    }

    /**
     * Determines the priority of a predicate for short-circuit evaluation.
     * Lower value = higher priority (evaluated first).
     * Priority: uuid eq > long eq > ... > others > ... > long neq > uuid neq
     */
    private int getPredicatePriority(BoundExpression node) {
        if (node == null || kind(node) != OPERATION) {
            return PRIORITY_OTHER;
        }
        // Check if it's an equality operation
        if (Chars.equals(operator(node), '=')) {
            // Find the column type involved in this equality
            return getPredicatePriority0(node, PRIORITY_I16_EQ, PRIORITY_I8_EQ, PRIORITY_I4_EQ, PRIORITY_SYM_EQ, PRIORITY_OTHER_EQ);
        } else if (Chars.equals(operator(node), "<>") || Chars.equals(operator(node), "!=")) {
            // Find the column type involved in this inequality
            return getPredicatePriority0(node, PRIORITY_I16_NEQ, PRIORITY_I8_NEQ, PRIORITY_I4_NEQ, PRIORITY_SYM_NEQ, PRIORITY_OTHER_NEQ);
        }
        return PRIORITY_OTHER;
    }

    private int getPredicatePriority0(
            BoundExpression node,
            int priorityI16Neq,
            int priorityI8Neq,
            int priorityI4Neq,
            int prioritySymNeq,
            int priorityOtherNeq
    ) {
        final int columnType = findOperandColumnType(node);
        return switch (columnType) {
            case ColumnType.UUID, ColumnType.LONG128 -> priorityI16Neq;
            case ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.DATE, ColumnType.GEOLONG -> priorityI8Neq;
            case ColumnType.INT, ColumnType.IPv4, ColumnType.GEOINT -> priorityI4Neq;
            case ColumnType.SYMBOL -> prioritySymNeq;
            default -> priorityOtherNeq;
        };
    }

    /**
     * Reports whether a comparison anywhere in the subtree puts a narrow-int leaf DIRECTLY against a
     * widening floating-point bound, which is the one shape
     * {@link #markNarrowConstCmpWidenPair} routes to {@link #markNarrowIntCmpFloatConst} - the
     * marker that emits both an SX_I64 for the leaf and a double immediate for the bound.
     * <p>
     * The two halves have to be the two operands of the SAME comparison, so
     * {@link #hasWideLaneConversionSource} cannot answer this by searching the subtree for each half
     * on its own. It splits on AND / OR only, so a NOT holds several comparisons in one predicate,
     * and two independent searches then cross-match a narrow-int leaf from one comparison against a
     * widening bound from another: {@code not (anint > 1 and adouble > 1.00000003)} pairs
     * {@code anint} with {@code 1.00000003}. {@link #markNarrowConstCmpWidenPair} never marks that
     * pair, so the filter emits no conversion at all, yet the gate answered {@code true} - which
     * suppressed the mixed-size detector, and with it the short-circuit path, for nothing. The
     * backend runs the same scalar loop either way (the hint stays mixed-size), so the chain paid an
     * evaluation of every conjunct on every row and lost {@link #sortPredicates} reordering, and
     * bought no vectorization back.
     * <p>
     * Restricting the walk to the pairing keeps this method on the safe side of
     * {@link #hasWideLaneConversionSource}'s asymmetry. Answering {@code false} where a conversion IS
     * emitted lets a short-circuit opcode reach the wide-lane guard, so the narrowing only removes
     * answers the marker itself cannot produce: the pairing test below is the marker's own.
     */
    private boolean hasNarrowIntCmpWideningConstPair(BoundExpression node) {
        if (node == null) {
            return false;
        }
        // The two node shapes markNarrowConstCmpWidenNode hands to markNarrowConstCmpWidenPair: a
        // binary comparison, and the single-value IN form, which keeps key and element in lhs / rhs.
        final boolean isPairShape = (kind(node) == OPERATION
                && paramCount(node) == 2
                && isComparisonToken(token(node)))
                || (kind(node) == FUNCTION
                && SqlKeywords.isInKeyword(operator(node))
                && argCount(node) == 0);
        if (isPairShape
                && ((isNarrowIntLeaf(lhs(node)) && isNarrowIntCmpWideningConst(rhs(node)))
                || (isNarrowIntLeaf(rhs(node)) && isNarrowIntCmpWideningConst(lhs(node))))) {
            return true;
        }
        if (hasNarrowIntCmpWideningConstPair(lhs(node)) || hasNarrowIntCmpWideningConstPair(rhs(node))) {
            return true;
        }
        for (int i = 0, n = argCount(node); i < n; i++) {
            if (hasNarrowIntCmpWideningConstPair(argAt(node, i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reports whether the subtree holds a comparison - or an {@code IN} pairing - other than
     * {@code except}. Identity, not equality: the traversal has to skip that one node and count
     * every other, including a structurally identical sibling.
     */
    private boolean hasOtherComparison(BoundExpression node, BoundExpression except) {
        if (node == null) {
            return false;
        }
        if (node != except
                && paramCount(node) > 0
                && ((paramCount(node) == 2 && isComparisonToken(token(node)))
                || SqlKeywords.isInKeyword(operator(node)))) {
            return true;
        }
        if (hasOtherComparison(lhs(node), except) || hasOtherComparison(rhs(node), except)) {
            return true;
        }
        for (int i = 0, n = argCount(node); i < n; i++) {
            if (hasOtherComparison(argAt(node, i), except)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reports whether the tree carries the ingredients a wide-lane conversion is built from, so
     * {@code false} proves that serializing it cannot set {@link #hasEmittedWideLaneConversion}.
     * <p>
     * {@link #requiresWideLane} answers a deliberately broader question - whether to ENTER wide-lane
     * mode - and over-accepts in two places the emission rules do not follow: it takes any operand
     * {@link #containsFloatExpression} admits, F8 included, where only an F4 leaf is ever widened
     * ({@link #isFloatLeaf} excludes F8 because DOUBLE already compares exactly), and it reads an
     * overflowing constant fold through {@link #arithExprType} where {@link #markWidthSemantics}
     * reads it through {@link #arithExprType}. A filter that enters the mode and then emits
     * nothing still gets a correct hint - {@link #getExecHint} needs both the mode and the emission
     * to return {@link #EXEC_HINT_WIDE_LANE} - but it used to lose the whole short-circuit path,
     * because {@link #serialize} suppressed the scalar-mode detector on the mode alone.
     * <p>
     * Answering per predicate matches the granularity the width machinery works at: AND / OR delimit
     * predicates ({@link #isTopLevelOperation} accepts NOT, IN and the comparison operators, never
     * AND / OR), and every mark set is recomputed per predicate.
     * A NOT subtree is one predicate, so this does not recurse into it - which is why the narrow-int
     * source asks {@link #hasNarrowIntCmpWideningConstPair} for a comparison holding both halves,
     * rather than searching the predicate for each half on its own.
     * <p>
     * Erring towards {@code true} only preserves the previous behaviour, so anything uncertain
     * belongs on the {@code true} side. Should this ever answer {@code false} for a filter that does
     * emit a conversion, the wide-lane guard in {@link #serializePredicatesAndSc} /
     * {@link #serializePredicatesOrSc} declines JIT compilation rather than letting a short-circuit
     * opcode reach the four-lane backend, which cannot branch per lane.
     */
    private boolean hasWideLaneConversionSource(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == OPERATION
                && (SqlKeywords.isAndKeyword(operator(node)) || SqlKeywords.isOrKeyword(operator(node)))) {
            for (int i = 0, n = paramCount(node); i < n; i++) {
                if (hasWideLaneConversionSource(operandAt(node, i))) {
                    return true;
                }
            }
            return false;
        }
        // Within one predicate these are the conversion sources. markFloatCmpConst fires for
        // an F4 leaf against a constant that no 32-bit float reproduces; maybeEmitI64Widening
        // sign-extends a leaf but returns early unless that leaf is emitted at I1 / I2 / I4 width -
        // so it needs both a narrow leaf to widen and a 64-bit operand to widen it towards; and
        // markNarrowIntCmpFloatConst does BOTH of those for a narrow-int leaf against a widening
        // floating-point bound, a pairing whose peer is neither an F4 leaf nor a 64-bit operand.
        //
        // The third source asks hasNarrowIntCmpWideningConstPair rather than searching for its two
        // halves separately: markNarrowConstCmpWidenPair marks them only as the two operands of one
        // comparison, and a NOT puts several comparisons in one predicate, so independent searches
        // cross-match halves that never meet. The first two keep their subtree-wide form - that is
        // the behaviour they shipped with, and tightening them here is a separate question.
        //
        // Only the leaf routes count. maybeWidenCmpConstOperand also fills i64WidenLeaves - for the
        // arithmetic-subtree spelling of the same bound - but it adds the CONSTANT alone, and
        // maybeEmitI64Widening runs from serializeColumn / serializeBindVariable only, never for a
        // constant. That marking emits no conversion at all; it leaves i64WidenLeaves non-empty,
        // which is what makes visit() force the scalar mode the short-circuit path expects.
        //
        // maybeEmitI64Widening reaches one further pairing that the NARROW_INT_LEAF / I8_OPERAND
        // pair of searches cannot see: markIntCmpFloatOperand widens a genuine INT leaf compared
        // against an F4 operand, and such a predicate need hold no 64-bit operand for
        // WIDE_LANE_SOURCE_I8_OPERAND to match. It gets the both-halves-of-one-comparison walk for
        // the reason the narrow-int pairing does.
        return (hasWideLaneSourceNode(node, WIDE_LANE_SOURCE_FLOAT_LEAF)
                && hasWideLaneSourceNode(node, WIDE_LANE_SOURCE_FLOAT_WIDENING_CONST))
                || (hasWideLaneSourceNode(node, WIDE_LANE_SOURCE_NARROW_INT_LEAF)
                && hasWideLaneSourceNode(node, WIDE_LANE_SOURCE_I8_OPERAND))
                || hasWideLaneSourceNode(node, WIDE_LANE_SOURCE_DOUBLE_CONST_ARITH)
                || hasNarrowIntCmpWideningConstPair(node)
                || hasIntCmpFloatLeafPair(node);
    }

    /**
     * Reports whether a comparison anywhere in the subtree puts a genuine INT leaf DIRECTLY against
     * an F4 operand - the pairing {@link #isWideLaneIntCmpFloatLeafPair} admits to wide-lane mode
     * and {@link #markIntCmpFloatOperand} widens with an SX_I64.
     * <p>
     * The two halves have to be operands of the SAME comparison, for the reason
     * {@link #hasNarrowIntCmpWideningConstPair} records: a NOT holds several comparisons in one
     * predicate, so two independent subtree searches cross-match an INT leaf from one comparison
     * against an F4 operand from another - a pair {@link #markIntCmpFloatOperand} is never handed,
     * because {@code onNodeDescended} calls it with the two operands of one node.
     * <p>
     * The IN spellings that also reach {@link #markIntCmpFloatOperand} stay out of this walk.
     * {@link #isWideLaneInEligible} rejects an IN holding the pairing either way round - its
     * integer arm needs each element to be an integer expression or NULL, and its float arm needs
     * each element to be a numeric CONSTANT or NULL - so {@link #isWideLaneEligible} answers
     * {@code false} for the filter, and {@link #serialize}'s gate short-circuits on
     * {@code isWideLaneMode} before it asks this question.
     */
    private boolean hasIntCmpFloatLeafPair(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == OPERATION
                && paramCount(node) == 2
                && isComparisonToken(token(node))
                && (isWideLaneIntCmpFloatLeafPair(lhs(node), rhs(node))
                || isWideLaneIntCmpFloatLeafPair(rhs(node), lhs(node)))) {
            return true;
        }
        if (hasIntCmpFloatLeafPair(lhs(node)) || hasIntCmpFloatLeafPair(rhs(node))) {
            return true;
        }
        for (int i = 0, n = argCount(node); i < n; i++) {
            if (hasIntCmpFloatLeafPair(argAt(node, i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reports whether a subtree holds a node of the given {@code WIDE_LANE_SOURCE_*} kind, walking
     * both operands and the {@code args} of an n-ary node such as IN.
     */
    private boolean hasWideLaneSourceNode(BoundExpression node, int kind) {
        if (node == null) {
            return false;
        }
        final boolean isMatch = switch (kind) {
            case WIDE_LANE_SOURCE_FLOAT_LEAF -> isFloatLeaf(node);
            case WIDE_LANE_SOURCE_FLOAT_WIDENING_CONST -> isFloatWideningConst(node);
            case WIDE_LANE_SOURCE_NARROW_INT_LEAF -> isNarrowIntLeaf(node);
            case WIDE_LANE_SOURCE_I8_OPERAND -> arithExprType(node) == I8_TYPE;
            case WIDE_LANE_SOURCE_DOUBLE_CONST_ARITH -> isNarrowLaneDoubleConstArith(node);
            default -> {
                // Unreachable: kind is always one of the five constants above. Answer true rather
                // than throwing, because true is the conservative side - it only keeps the
                // short-circuit suppression this method exists to lift - whereas an error raised
                // here would reach SqlCodeGenerator's catch (Throwable) and fail the query outright,
                // instead of declining JIT the way every other failure in this serializer does.
                assert false : "unexpected wide-lane source kind: " + kind;
                yield true;
            }
        };
        if (isMatch) {
            return true;
        }
        if (hasWideLaneSourceNode(lhs(node), kind) || hasWideLaneSourceNode(rhs(node), kind)) {
            return true;
        }
        for (int i = 0, n = argCount(node); i < n; i++) {
            if (hasWideLaneSourceNode(argAt(node, i), kind)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reports whether a marker widened a CONSTANT into an 8-byte IMM that the current predicate's
     * lanes are too narrow to carry. Two markers do that: {@link #markWidthSemanticsOperand} for
     * an out-of-INT-range integer operand of an arithmetic node, and {@link #markDoubleWidthConst}
     * for a DOUBLE literal the Java filter reads at f64.
     * <p>
     * That widening emits no SX_I64 - {@link #maybeEmitI64Widening} runs from
     * {@link #serializeColumn} / {@link #serializeBindVariable} only - so on its own it neither
     * needs nor deserves the scalar backend. What it can break is the LANE WIDTH: the type observer
     * counts columns and bind variables, never the widened immediate, so a predicate over 4-byte
     * columns still reports {@code hasMixedSizes() == false} and {@code getExecHint} hands the
     * backend a single-size hint, whose step is {@code 256 / (lane_bytes * 8)} - eight 32-bit lanes
     * against an 8-byte immediate. Such a pairing reaches an {@code avx2::convert} arm that
     * declines unless the loop runs four lanes - the {@code (i32, i64)} and {@code (i32, f64)}
     * arms at {@code jit/avx2.h:675-686} - or, if it reaches no arm at all, the terminal
     * {@code lhs.dtype() != rhs.dtype()} decline {@code convert} falls through to.
     * {@code decline_filter} records an asmjit error that
     * {@code compileFunction} reads before {@code finalize()} ({@code jit/avx2.h:519-531},
     * {@code compiler.cpp:972-989}), so such a filter loses its compiled backend and falls back to
     * the Java one rather than returning wrong rows. The predicate must still not ride that loop:
     * demoting it here keeps a compiled filter, which is the cheaper destination.
     * <p>
     * When the observer already reports an 8-byte constant width the hazard does not exist: an I8
     * observation makes the widening a no-op (the immediate was going to be emitted at I8 anyway),
     * and an F8 one swaps an exact f64 immediate for an exact i64 one of the same width, which
     * {@code avx2::convert} harmonises through the ungated (f64, i64) / (i64, f64) arms. Those
     * predicates - {@code along > -5_000_000_000}, {@code atimestamp - 5_000_000_000 > 0},
     * {@code adouble * 2147483648 > 0} - keep the vectorized loop they had before the mark existed.
     * <p>
     * The four-lane loop is the other case where the hazard does not exist - its lanes are eight
     * bytes wide whatever the observed columns are - but whether the filter reaches it is not known
     * while the traversal is still running. {@link #visit} therefore only ACCUMULATES this answer,
     * into {@link #hasPendingWidthChangingI64Constant}, and {@link #getExecHint} resolves it once
     * {@link #hasEmittedWideLaneConversion} is final. Resolving it per predicate instead read a
     * flag whose value depended on which conjunct the traversal reached first, and so made the
     * execution mode depend on the order the conjuncts were written in.
     */
    private boolean hasWidthChangingI64WidenConstant() {
        if (!hasI64WidenArithConstant) {
            return false;
        }
        final int constantTypeCode = predicateContext.localTypesObserver.constantTypeCode();
        return constantTypeCode != I8_TYPE && constantTypeCode != F8_TYPE;
    }

    /**
     * The value of {@code operand} when it is a quoted IPv4 literal the literal-specialised
     * ordering forms can pick a shape from, and {@link Numbers#IPv4_NULL} otherwise: for a column,
     * a bind variable, an unquoted keyword, a quoted 'null', a malformed address, and for
     * '0.0.0.0' itself, which is the NULL sentinel and has no sign class of its own. The value only
     * selects the form; the literal still reaches the stream through the ordinary stub-and-backfill
     * route of {@link #serializeConstant}, which is also where a malformed address declines.
     */
    private int ipv4OrderingLiteral(BoundExpression operand) {
        if (kind(operand) != CONSTANT) {
            return Numbers.IPv4_NULL;
        }
        final CharSequence token = token(operand);
        final int len = token.length();
        if (len < 3 || !Chars.isQuoted(token)) {
            return Numbers.IPv4_NULL;
        }
        try {
            return Numbers.parseIPv4_0(token, 1, len - 1);
        } catch (NumericException e) {
            return Numbers.IPv4_NULL;
        }
    }

    private boolean isArithmeticOperation(BoundExpression node) {
        final CharSequence token = operator(node);
        if (paramCount(node) < 2) {
            return false;
        }
        return Chars.equals(token, '+') || Chars.equals(token, '-')
                || Chars.equals(token, '*') || Chars.equals(token, '/');
    }

    private boolean isBooleanColumn(BoundExpression node) {
        if (kind(node) != LITERAL) {
            return false;
        }
        int index = columnIndex(node);
        if (index == -1) {
            return false;
        }
        final int columnType = metadata.getColumnType(index);
        final int columnTypeTag = ColumnType.tagOf(columnType);
        return columnTypeTag == ColumnType.BOOLEAN;
    }

    /**
     * Reports whether {@code node} is a numeric constant - bare, or under a unary minus - whose
     * value no 32-bit float carries exactly, i.e. one that {@link #serializeNumber}'s F4 arm
     * would round. A FLOAT column is always compared at DOUBLE width by the Java filter (there
     * is no (FLOAT, FLOAT) comparison factory - only the double ones, so both operands promote),
     * so such a constant has to reach the compiled filter as a double or the two paths diverge.
     * <p>
     * Round-to-nearest is wrong in both directions, which is why every op is affected rather
     * than just some: {@code f < 1.00000003} rounds the bound DOWN to 1.0f and drops a row
     * holding 1.0f that the Java filter keeps, {@code f > 0.99999998} rounds it UP to 1.0f and
     * drops the same row, and {@code f = 1.00000003} rounds it to 1.0f and MATCHES that row -
     * a row whose value is not the one asked for. An integer literal is no safer above 2^24
     * ({@code (float) 16777217} is 16777216).
     */
    private boolean isFloatInexactConst(BoundExpression node) {
        if (node == null) {
            return false;
        }
        final double d = floatCmpConstValue(node);
        if (Numbers.isNull(d)) {
            return false; // not a numeric constant
        }
        return (double) (float) d != d;
    }

    // A FLOAT-typed operand: a column, a bind variable, or an arithmetic subtree over them. A
    // constant compared directly against one types down to F4 (INT and FLOAT are both 4 bytes, so
    // the observer sees no mixed size), and serializeNumber would then emit it as a lossy 32-bit
    // float, while the Java filter compares both operands at double width - there is no
    // (FLOAT, FLOAT) comparison factory. markFloatCmpConst puts that right. An arithmetic subtree
    // counts: "f + 0 < 1.00000003" reads the bound the same way a bare column does. A CONSTANT is
    // excluded - a constant-vs-constant comparison has no column side to bound. (A negated constant
    // is an OPERATION and still slips through, but such a predicate has no column at all, so
    // serializeConstant rejects it and the JIT declines the filter.) DOUBLE (F8) already compares
    // exactly, so it is intentionally excluded too.
    private boolean isFloatLeaf(BoundExpression node) {
        if (node == null || kind(node) == CONSTANT) {
            return false;
        }
        return arithExprType(node) == F4_TYPE;
    }

    /**
     * Reports whether a constant compared against a FLOAT leaf needs the double-width treatment,
     * i.e. whether the 32-bit float {@link #serializeNumber} would emit for it differs from the
     * value the Java filter compares at double width. Two spellings reach this: an out-of-INT-range
     * integer literal (the original rule - {@code (float) 5_000_000_001} is 5_000_000_000), and any other
     * literal with no exact float, fractional or not (see {@link #isFloatInexactConst}).
     */
    private boolean isFloatWideningConst(BoundExpression node) {
        return (isIntegerConst(node) && arithExprType(node) == I8_TYPE) || isFloatInexactConst(node);
    }

    /**
     * Reports whether {@code node} is a bare or unary-minus-wrapped DOUBLE literal, i.e. a
     * numeric CONSTANT whose token carries a {@code '.'}, {@code 'e'} or {@code 'E'} and no
     * {@code f} suffix ({@link #floatConstantTypeCode}).
     * <p>
     * QuestDB's overload resolution never narrows such a literal: {@code +(FF)} cannot take a
     * DOUBLE operand, so every {@code + - * /} and every comparison it appears in resolves to the
     * {@code (DD)} factory and the Java filter evaluates the whole node at f64. The predicate-wide
     * type observer counts columns and bind variables only, so a predicate whose widest source is
     * a 4-byte INT or FLOAT column types the literal down to F4 (or to I4, where
     * {@link #serializeNumber}'s int parse rejects it and falls through to the same 32-bit float)
     * - and then the backend runs the node's ADD / SUB / MUL / DIV at f32. That is a different
     * computation, not merely a rounded bound: {@code 16777216.0f + 1.0f} is {@code 16777216.0f}
     * while {@code (double) 16777216.0f + 1.0} is {@code 16777217.0}.
     */
    private boolean isDoubleConst(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            return isDoubleConst(rhs(node));
        }
        return kind(node) == CONSTANT && floatConstantTypeCode(token(node)) == F8_TYPE;
    }

    /**
     * Reports whether {@code node} is an ARITHMETIC subtree the Java filter evaluates at DOUBLE
     * width. {@link #isFloatLeaf}'s F4 rule does not see one: a FLOAT column under a DOUBLE
     * literal promotes the subtree to F8, and F8 is deliberately excluded there because a DOUBLE
     * COLUMN already compares exactly. Here the F8 comes from a literal the observer cannot see,
     * so the comparison bound needs the same double-width treatment an F4 operand's does.
     * <p>
     * A bare or negated CONSTANT is excluded - it is the bound, not the operand it is compared
     * against - and so is a DOUBLE column or bind variable, which is not an OPERATION.
     */
    private boolean isDoubleWidthArithOperand(BoundExpression node) {
        return node != null
                && kind(node) == OPERATION
                && !isDoubleConst(node)
                && arithExprType(node) == F8_TYPE;
    }

    /**
     * Reports whether {@code node} is an arithmetic node that computes at DOUBLE width ONLY
     * because a DOUBLE literal operand pulled it there, over columns and bind variables the type
     * observer counts at four bytes.
     * <p>
     * That is exactly the shape {@link #markDoubleWidthArithConstOperand} widens to an 8-byte IMM
     * and {@link #hasWidthChangingI64WidenConstant()} then reports as a lane-width hazard, so
     * {@link #getExecHint} used to drop the whole filter - co-conjuncts included - onto the scalar
     * backend. The four-lane loop is the vectorized one that carries it: its lanes are eight bytes
     * wide whatever the observed columns are, and {@code avx2::convert} promotes the f32 operand
     * through {@code cvt_ftod} there, so the node computes at the f64 width the Java filter reads
     * it at. The widening the wrong-rows fix rests on is untouched: the arithmetic node itself
     * serializes byte for byte as it did, {@code afloat * 2.0 > 1.5} emitting
     * {@code (f32 1.5D)(f64 2.0D)(f32 afloat)(*)(>)} with and without this admission.
     * <p>
     * The operator stream AROUND that node can differ, though. Admitting the node makes
     * {@link #hasWideLaneConversionSource} report a conversion source for the filter, so
     * {@link #serialize} stops running the mixed-size detector over it, and the AND_SC / OR_SC
     * short-circuit and the {@link #sortPredicates} reordering that detector unlocked go with it.
     * Measured, {@code afloat * 2.0 > 1.5 AND along > 5} serialized as
     * {@code (f32 1.5D)(f64 2.0D)(f32 afloat)(*)(>)(&&_sc)(i64 5L)(i64 along)(>)(ret)} at SCALAR
     * before and serializes as
     * {@code (i64 5L)(i64 along)(>)(f32 1.5D)(f64 2.0D)(f32 afloat)(*)(>)(&&)(ret)} at WIDE_LANE
     * now: {@link #hasEightByteLeaf} inspects the arithmetic node alone, so an eight-byte column in
     * a SIBLING conjunct does not suppress the source. Neither difference changes the answer -
     * AND_SC only short-circuits an AND chain and {@link #sortPredicates} only reorders one - and
     * {@code CompiledFilterRegressionTest.testDoubleConstantInFourByteArithmeticRunsFourLaneLoop}
     * pins the rows the four-lane loop returns against the Java filter's. The throughput that
     * difference costs and buys is measured at {@link #serialize}'s detector gate, which also names
     * a shape that pays the suppression without reaching that loop.
     * <p>
     * Requiring the DOUBLE literal to be the ONLY 8-byte source is what keeps the answer narrow. A
     * predicate that already reads a LONG or DOUBLE column types every constant at eight bytes
     * anyway ({@code adouble + 1.0}, {@code along + 1.0}), so the widening changes no width there
     * and those filters keep the single-size loop they had.
     * <p>
     * A narrow-int leaf under such a node ({@code anint / 2.0}) answers true here, but
     * {@link #isWideLaneEligible} does not admit the shape - its float arm needs a float expression
     * on an operand and its integer arm needs both operands integer - so the filter stays scalar
     * whatever this reports. Admitting the (i32, f64) pairing to wide-lane eligibility is the
     * separate change SYMBOL is still deferred for; the {@code (i64, f32)} pairing no longer
     * carries that deferral - {@link #isWideLaneIntCmpFloatLeafPair} admits it.
     */
    private boolean isNarrowLaneDoubleConstArith(BoundExpression node) {
        if (node == null || kind(node) != OPERATION || !isArithmeticOperation(node)) {
            return false;
        }
        if (arithExprType(node) != F8_TYPE) {
            return false;
        }
        if (!isDoubleConst(lhs(node)) && !isDoubleConst(rhs(node))) {
            return false;
        }
        return !hasEightByteLeaf(node);
    }

    /**
     * Reports whether the subtree reads a COLUMN or BIND VARIABLE the type observer counts at eight
     * bytes. Constants are deliberately not counted: the observer never sees them, and the whole
     * point of {@link #isNarrowLaneDoubleConstArith} is the width a DOUBLE literal carries that the
     * observer cannot report.
     */
    private boolean hasEightByteLeaf(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == LITERAL || kind(node) == BIND_VARIABLE) {
            final int type = arithExprType(node);
            return type == I8_TYPE || type == F8_TYPE;
        }
        if (hasEightByteLeaf(lhs(node)) || hasEightByteLeaf(rhs(node))) {
            return true;
        }
        for (int i = 0, n = argCount(node); i < n; i++) {
            if (hasEightByteLeaf(argAt(node, i))) {
                return true;
            }
        }
        return false;
    }

    // Reference (not value) membership: the same node objects are marked and serialized.
    private boolean isI64WidenLeaf(BoundExpression node) {
        return i64WidenLeaves.contains(node);
    }

    // Reference (not value) membership: the same node objects are marked and serialized.
    private boolean isInTimestampPredicate() throws SqlException {
        // visit inOperationNode to get an expression type
        predicateContext.onNodeVisited(rhs(predicateContext.inOperationNode));
        predicateContext.onNodeVisited(lhs(predicateContext.inOperationNode));

        // check predicate type is timestamp or date
        return isTemporal(predicateContext.columnType);
    }

    // A bare or unary-minus-wrapped integer CONSTANT node (I4- or I8-typed). Returns
    // false for float, keyword, and non-numeric constants, and for columns.
    private boolean isIntegerConst(BoundExpression node) {
        if (node == null) {
            return false;
        }
        final BoundExpression constNode;
        if (kind(node) == CONSTANT) {
            constNode = node;
        } else if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            constNode = rhs(node);
        } else {
            return false;
        }
        if (constNode == null || kind(constNode) != CONSTANT) {
            return false;
        }
        final int t = arithExprType(node);
        return t == I4_TYPE || t == I8_TYPE;
    }

    /**
     * Reports whether a floating-point constant compared directly against a narrow-int leaf needs
     * the double-width treatment. The Java filter promotes the int to double -
     * {@code IntFunction#getDouble} feeds {@code "<(DD)"} - and compares at f64, while the JIT emits
     * the constant as a 32-bit float and {@code cvt_itof} rounds the column lane to float as well,
     * so the comparison runs entirely at f32. Either rounding moves rows across the bound:
     * <ul>
     *     <li>the CONSTANT has no exact float, so the bound the filter tests is not the one the
     *     query names - 1.00000003 becomes 1.0f, and "= 1.00000003" then matches a row holding 1;
     *     </li>
     *     <li>the constant is exactly representable but the COLUMN is the side that rounds -
     *     {@code (float) 16777217} is 16777216, so "> 16777216.0" drops the row holding
     *     16777217.</li>
     * </ul>
     * Below {@link #FLOAT_EXACT_INT_LIMIT} with an exact-float constant neither side rounds, so
     * both filters compare the same two exact values and select the same rows. The tolerance does
     * not disturb that: for a column value of magnitude 1 or more the nearest distinct float is at
     * least 6e-8 away, hundreds of times DOUBLE_TOLERANCE, so a constant within the tolerance band
     * of an integer IS that integer; and against a zero column value the subtraction is exact on
     * both paths. Those constants keep the vectorized path.
     * <p>
     * An integer-spelled literal is excluded: {@link #serializeNumber} emits it as an integer
     * immediate and both paths compare at integer width. The out-of-INT-range ones are widened by
     * {@link #markNarrowConstCmpWidenPair}'s I8 arms instead.
     */
    private boolean isNarrowIntCmpWideningConst(BoundExpression node) {
        if (node == null || isIntegerConst(node)) {
            return false;
        }
        final double d = floatCmpConstValue(node);
        if (Numbers.isNull(d)) {
            return false; // not a numeric constant, or non-finite
        }
        final double f = (float) d;
        if (Math.abs(d) >= FLOAT_EXACT_INT_LIMIT) {
            // The COLUMN can round onto the bound from here, whatever the bound itself does.
            return true;
        }
        if (f == d) {
            // Neither side rounds: every int below the limit has an exact float.
            return false;
        }
        // The constant rounds, but that only selects different rows if a column value can fall
        // between the bound the query names and the float the filter would emit - and every column
        // value here is an integer. Widen the band by the comparison tolerance at both ends, since
        // a row within DOUBLE_TOLERANCE of the bound compares EQUAL to it rather than below or
        // above. If no integer lands in that band, every row sits on the same side of both bounds
        // and further than the tolerance from each, so the f32 comparison keeps its rows - and its
        // eight-lane loop.
        final double lo = Math.min(d, f) - Numbers.DOUBLE_TOLERANCE;
        final double hi = Math.max(d, f) + Numbers.DOUBLE_TOLERANCE;
        return Math.floor(hi) >= Math.ceil(lo);
    }

    // A narrow-int (BYTE / SHORT / INT) column or bind-variable leaf. Sign-extending
    // one to i64 is value-preserving (no arithmetic to wrap).
    private boolean isNarrowIntLeaf(BoundExpression node) {
        if (node == null || (kind(node) != LITERAL && kind(node) != BIND_VARIABLE)) {
            return false;
        }
        final int t = arithExprType(node);
        return t == I1_TYPE || t == I2_TYPE || t == I4_TYPE;
    }

    private static boolean isNarrowIntTypeCode(int typeCode) {
        return typeCode == I1_TYPE || typeCode == I2_TYPE || typeCode == I4_TYPE;
    }

    /**
     * Reports whether every pairing of a plain IN list folds to a never-matching comparison, see
     * {@link #neverMatchingInPairingWidth}.
     */
    private boolean isNeverMatchingIn(BoundExpression node) {
        if (kind(node) != FUNCTION || !SqlKeywords.isInKeyword(operator(node))) {
            return false;
        }
        final int argCount = argCount(node);
        final BoundExpression key = argCount > 0 ? inKey(node) : lhs(node);
        final boolean isWidthSensitiveKey = isWidthSensitiveInKey(key);
        if (argCount < 3) {
            return neverMatchingInPairingWidth(rhs(node), key, isWidthSensitiveKey) != UNDEFINED_CODE;
        }
        for (int i = 0, n = argCount - 1; i < n; i++) {
            if (neverMatchingInPairingWidth(argAt(node, i), key, isWidthSensitiveKey) == UNDEFINED_CODE) {
                return false;
            }
        }
        return true;
    }

    private boolean isNullConstant(BoundExpression node) {
        return node != null && kind(node) == CONSTANT && SqlKeywords.isNullKeyword(token(node));
    }

    /**
     * A binary {@code <}, {@code <=}, {@code >} or {@code >=} node, i.e. the only shape
     * {@link #serializeOperator} can route into {@link #serializeCharOrdering} or
     * {@link #serializeIPv4Ordering}. {@link #descend} and {@link #visit} push and pop the rewind
     * watermark under this condition, so it has to admit exactly the nodes whose visit reaches
     * those two branches - see {@link #orderingRewindOffsets}.
     */
    private boolean isOrderingComparison(BoundExpression node) {
        return paramCount(node) == 2 && FunctionResolver.isOrderingOperator(operator(node));
    }

    /**
     * Checks if the expression tree is a pure AND chain (no OR at top level).
     */
    private boolean isPureAndChain(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == OPERATION) {
            if (SqlKeywords.isAndKeyword(operator(node))) {
                for (int i = 0, n = paramCount(node); i < n; i++) {
                    if (!isPureAndChain(operandAt(node, i))) {
                        return false;
                    }
                }
                return true;
            }
            return !SqlKeywords.isOrKeyword(operator(node));
        }
        // Leaf predicate or non-OR operation
        return true;
    }

    /**
     * Checks if the expression tree is a pure OR chain (no AND at top level).
     */
    private boolean isPureOrChain(BoundExpression node) {
        if (node == null) {
            return false;
        }
        if (kind(node) == OPERATION) {
            if (SqlKeywords.isOrKeyword(operator(node))) {
                return isPureOrChain(lhs(node)) && isPureOrChain(rhs(node));
            }
            return !SqlKeywords.isAndKeyword(operator(node));
        }
        // Leaf predicate or non-AND operation
        return true;
    }

    private boolean isTopLevelBooleanColumn(BoundExpression node) {
        if (kind(node) == LITERAL && isBooleanColumn(node)) {
            return true;
        }
        // Lookahead for "not boolean_column" case
        final CharSequence token = operator(node);
        if (SqlKeywords.isNotKeyword(token)) {
            BoundExpression columnNode = rhs(node);
            return columnNode != null && isBooleanColumn(columnNode);
        }
        return false;
    }

    private boolean isTopLevelOperation(BoundExpression node) {
        final CharSequence token = operator(node);
        if (SqlKeywords.isNotKeyword(token)) {
            return true;
        }
        if (paramCount(node) < 2) {
            return false;
        }
        if (SqlKeywords.isInKeyword(token)) {
            return true;
        }
        if (Chars.equals(token, "=") || Chars.equals(token, EqDoubleKeyFunctionFactory.NAME)) {
            return true;
        }
        if (Chars.equals(token, "<>") || Chars.equals(token, "!=")) {
            return true;
        }
        if (Chars.equals(token, "<")) {
            return true;
        }
        if (Chars.equals(token, "<=")) {
            return true;
        }
        if (Chars.equals(token, ">")) {
            return true;
        }
        return Chars.equals(token, ">=");
    }

    /**
     * Reports whether an IN key is a genuine narrow INTEGER one (BYTE / SHORT / INT) - a column, a
     * numeric bind variable, or an arithmetic subtree over them - which is what
     * {@link #neverMatchingInPairingWidth} needs to know before folding a NULL pairing.
     * <p>
     * A SYMBOL / CHAR / GEOHASH / IPv4 / BOOLEAN key maps to the same narrow type
     * code as a genuine integer (see {@link #columnTypeCode}) but routes through a
     * different Java IN function (InSymbol / InChar / InIPv4 / ...), not the InLong path, so it
     * keeps its own IN function's NULL semantics. A genuinely-LONG (I8) key has a real sentinel at
     * its own width, so its NULL pairing is meaningful.
     * <p>
     * An arithmetic OPERATION key is checked by {@link #arithExprType}: the
     * arithmetic operators (+ - * /) only ever yield a numeric result, so a narrow
     * genuine type there is a real narrow-int subtree, never a symbol / geo leaf. A
     * plain LITERAL / BIND_VARIABLE key is checked against its real column type tag,
     * since {@code columnTypeCode} alone cannot tell an INT column from a SYMBOL one.
     */
    private boolean isWidthSensitiveInKey(BoundExpression inKey) {
        if (inKey == null) {
            return false;
        }
        if (kind(inKey) == OPERATION || kind(inKey) == CONSTANT) {
            // A numeric CONSTANT key needs the override for the same reason an arithmetic one does,
            // and for one more: serializeUntypedNumber emits it at I8 as soon as anything else in
            // the predicate is I8, so "0 IN (i32, i64)" put an i64 key against the i32 element while
            // the i64 element paired correctly. arithExprType is UNDEFINED for a non-numeric
            // constant - a quoted symbol, a char, NULL - so those keep their own IN function's
            // semantics and take no numeric override, exactly as for a LITERAL key below.
            final int t = arithExprType(inKey);
            return t == I1_TYPE || t == I2_TYPE || t == I4_TYPE;
        }
        final int typeTag;
        if (kind(inKey) == LITERAL) {
            final int index = columnIndex(inKey);
            if (index == -1) {
                return false;
            }
            typeTag = ColumnType.tagOf(metadata.getColumnType(index));
        } else if (kind(inKey) == BIND_VARIABLE) {
            final Function fn = lookupBindVariable(token(inKey));
            if (fn == null) {
                return false;
            }
            typeTag = ColumnType.tagOf(fn.getType());
        } else {
            return false;
        }
        return typeTag == ColumnType.BYTE || typeTag == ColumnType.SHORT || typeTag == ColumnType.INT;
    }

    private Function lookupBindVariable(CharSequence token) {
        BindVariableService svc = executionContext.getBindVariableService();
        if (svc == null || token == null || token.isEmpty()) {
            return null;
        }
        if (token.charAt(0) == ':') {
            return svc.getFunction(token);
        }
        try {
            int idx = Numbers.parseInt(token, 1, token.length());
            if (idx >= 1) {
                return svc.getFunction(idx - 1);
            }
        } catch (NumericException ignore) {
        }
        return null;
    }

    /**
     * Routes a constant with no exact 32-bit float that a comparison puts against a FLOAT leaf (see
     * {@link #isFloatInexactConst}) onto the double-width path: {@link #serializeConstant} emits it
     * through the 64-bit arm. The four-lane AVX2 mode promotes the float leaf to double. Both
     * filters then run the SAME comparison - QuestDB compares floating point
     * with a tolerance ({@code Numbers.DOUBLE_TOLERANCE}, 1e-10: {@code LtDoubleVVFunctionFactory}
     * is {@code !Numbers.equals(l, r) && l < r}, and the backend's cmp_lt / cmp_eq apply
     * DOUBLE_EPSILON the same way) - so this is exact agreement rather than an approximation of it.
     * <p>
     * Emitting a float bound instead, rounded in the direction the operator preserves, looks like it
     * should work and does not: it reproduces the comparison only under EXACT IEEE ordering. The
     * tolerance is 1e-10 while one float ulp near 1.0 is 1.2e-7, so shifting the bound by an ulp
     * steps clean over the band. A constant within the tolerance of a float then flips rows in both
     * directions - {@code f < 1.00000000005} against a row holding 1.0f is a match for the rounded
     * bound but a tolerance-EQUAL (so excluded) for the Java filter. The bound has to carry the
     * tolerance to be rounded safely, and at that point the double comparison is what is wanted
     * anyway. (The parquet pruner cannot widen its stats slot, so it folds the tolerance into the
     * bound instead - see ParquetRowGroupFilter#tryPutFloatFromDouble.)
     */
    private void markFloatCmpConst(BoundExpression constNode) {
        addI64WidenLeaf(constNode);
        if (isWideLaneMode) {
            hasEmittedWideLaneConversion = true;
        }
    }

    /**
     * Routes a numeric constant that the Java filter reads at DOUBLE width onto the 8-byte
     * emission path: {@link #serializeConstant} then emits it as a full F8 (or I8) immediate
     * instead of the 32-bit float the predicate-wide observer would have typed it down to.
     * <p>
     * Two shapes need it, both of them invisible to {@link #isFloatLeaf}'s F4 rule because a
     * DOUBLE literal promotes the whole subtree to F8:
     * <ul>
     * <li>the literal itself, as an operand of an arithmetic node - that is what puts the node on
     * {@code convert()}'s f64 arm, so the peer promotes through {@code float_to_double} /
     * {@code int32_to_double} and the operator dispatches {@code double_add} and friends. Without
     * it the node computes at f32 and no bound, however exact, can repair the result;</li>
     * <li>the bound such a subtree is compared against, when no exact 32-bit float carries it
     * ({@link #isFloatWideningConst}).</li>
     * </ul>
     * The mark goes in the CONSTANT-only set rather than {@code i64WidenLeaves}, for the reason
     * {@link #hasWidthChangingI64WidenConstant()} gives: it emits no {@code SX_I64}, and a
     * predicate whose observer already reports 8 bytes ({@code adouble + 1.0}, {@code along + 1.0},
     * {@code afloat + adouble}) was going to emit the constant at 8 bytes anyway, so it keeps the
     * vectorized loop it had. Where the width DOES change, that predicate answers
     * {@code hasWidthChangingI64WidenConstant()} and {@link #getExecHint} drops the filter to the
     * scalar backend - which it must, because {@code avx2::convert} DECLINES an (i32, f64) pairing
     * outside the four-lane loop ({@code jit/avx2.h:680-686}), and a decline costs the filter its
     * compiled backend altogether. A filter that does reach the four-lane loop keeps
     * it: its lanes are eight bytes wide whatever the observed columns are, and
     * {@code avx2::convert} carries (f32, f64) and (i32, f64) there.
     */
    private void markDoubleWidthConst(BoundExpression constNode) {
        i64WidenConstants.add(constNode);
        hasI64WidenArithConstant = true;
    }

    /**
     * Widens a narrow-int leaf and the floating-point constant a comparison puts against it, so the
     * pair compares at double width exactly as the Java filter does. See
     * {@link #isNarrowIntCmpWideningConst} for which constants need this.
     * <p>
     * Marking the constant is what makes the bound exact; sign-extending the leaf is what makes the
     * PAIRING one the backend converts unconditionally. Widening the constant alone would leave an
     * (i32, f64) pair, whose backend arm reads the low 128 bits and so is gated on four-lane mode.
     * That pair would still be correct today - a non-empty {@code i64WidenLeaves} forces scalar
     * (see {@link #visit}), and the scalar {@code convert()} handles (i32, f64) ungated - but it
     * would rest on a gate two passes away rather than on the shape itself. Sign-extending the leaf
     * routes it through the ungated (i64, f64) arm instead, so the pairing is correct in every
     * execution mode on its own terms. The sign extension is value-preserving (a bare leaf, no
     * arithmetic to wrap) and i64 -> f64 is exact over the INT range, so the widened comparison is
     * the f64 one the Java filter performs.
     * <p>
     * An arithmetic subtree cannot take this route - sign-extending it would stop it wrapping at
     * i32 - so {@link #maybeWidenCmpConstOperand} widens only the constant for that shape and
     * leans on exactly that scalar gate.
     */
    private void markNarrowIntCmpFloatConst(BoundExpression narrowLeaf, BoundExpression constNode) {
        addI64WidenLeaf(narrowLeaf);
        markFloatCmpConst(constNode);
    }

    /**
     * Harmonises a comparison that puts an INT-width integer expression against a FLOAT (F4)
     * operand, which both backends otherwise compare at f32 while the Java filter compares at f64.
     * <p>
     * QuestDB registers no {@code (FLOAT, FLOAT)} comparison factory, so {@code i <op> f} resolves
     * to the {@code (DOUBLE, DOUBLE)} one and reads the INT through {@code IntFunction#getDouble}
     * and the FLOAT through {@code FloatFunction#getDouble}: the Java filter always compares
     * floating point at DOUBLE width. The JIT compared at the promoted width instead.
     * {@link TypesObserver#hasMixedSizes()} walks byte sizes only, and INT and FLOAT are both 4, so
     * the pairing reported "not mixed", took a single-size hint, and reached
     * {@code avx2::convert}'s (i32, f32) arm - {@code cvt_itof}, which rounds the INT lane to f32.
     * {@code x86::convert} rounds it the same way ({@code int32_to_float}), so the SCALAR and
     * MIXED_SIZE loops carry the identical defect: forcing the scalar backend does NOT repair this
     * pairing, only changing what the frontend emits does. Every INT above 2^24 then compared as a
     * different value - {@code (float) 16777217} is {@code 16777216} - and rows crossed the bound
     * in both directions.
     * <p>
     * Sign-extending the INT leaf routes the pairing through the (i64, f32) arm, which promotes
     * BOTH operands to f64: {@code cvt_ltod} + {@code cvt_ftod} in the four-lane loop,
     * {@code int64_to_double} + {@code float_to_double} in the scalar one. That is the arm a LONG
     * column against a FLOAT column has always taken. The extension is value-preserving - a bare
     * leaf has no arithmetic to wrap, and {@code IntColumn#getLong} is the same
     * {@code Numbers.intToLong} - and it carries the sentinel: SX_I64 maps INT_NULL to LONG_NULL
     * and {@code cvt_ltod} / {@code int64_to_double} then map that to NaN, which is what
     * {@code Numbers.intToDouble(INT_NULL)} produces on the Java side.
     * <p>
     * An INT-width ARITHMETIC subtree over a column or bind variable takes the same treatment, but
     * on its RESULT rather than on its leaves: {@link #maybeEmitI64ArithRootWidening} emits the
     * SX_I64 after the subtree's own operator. The subtree therefore still computes - and wraps -
     * at 32 bits the way {@code MulInt#getInt} does, and only the wrapped result promotes, which
     * is exactly what {@code IntFunction#getDouble} does on the Java side. Marking its LEAVES
     * instead would make the backend dispatch {@code int64_mul} and stop the product wrapping.
     * <p>
     * Six operand shapes deliberately do NOT take any widening:
     * <ul>
     * <li>a BYTE or SHORT leaf, which spans at most +-32767 and so converts to f32 exactly - both
     * backends already agree with the Java filter for it;</li>
     * <li>an integer CONSTANT, which {@link #markNarrowConstCmpWidenPair} already routes through
     * {@link #markFloatCmpConst} when no exact float carries it;</li>
     * <li>an arithmetic subtree {@link #intCmpFloatMagnitudeBound} bounds by 2^24, for the same
     * reason as the BYTE / SHORT leaf: no value it can take rounds. Keeping it unwidened also
     * keeps its vectorized loop, which the SX_I64 would cost it;</li>
     * <li>a PURE-CONSTANT arithmetic subtree, which {@link #markFoldedI64ConstArith} collapses
     * into the single I8 immediate the Java filter's own constant fold produces. That leaves an
     * (i64, f32) pairing, and it also stops the immediate rounding through {@code cvt_itof} the
     * way the per-operation IR did;</li>
     * <li>a pure-constant subtree whose fold declines because its INT-width value IS the NULL
     * sentinel ({@code 1_073_741_824 * 2}). Both engines answer NaN for it already:
     * {@code Numbers.intToDouble(INT_NULL)} is NaN on the Java side and
     * {@code int32_to_float(INT_NULL, null_check)} ({@code impl/x86.h:68-86}) and
     * {@code avx2::cvt_itof} ({@code jit/impl/avx2.h:760-770}) are NaN in the two backends - for
     * {@code null_check} set, which {@code SqlCodeGenerator} always passes: {@code
     * enableJitNullChecks} starts true and no configuration property clears it. The exclusion is
     * load-bearing rather than merely thrifty: {@link #descend} folds
     * such a subtree to a single I4 immediate and returns {@code false}, so {@code visit()} never
     * reaches the node, {@link #maybeEmitI64ArithRootWidening} never runs, and a mark left on it
     * would trip the outstanding-mark gate in {@code visit()} and decline the whole filter.</li>
     * <li>a pure-constant subtree whose divisor is non-zero at LONG width but wraps to zero at INT
     * width ({@code 7 / (65_536 * 65_536)}), which leaves {@code tryFoldConstantArith} succeeding,
     * so it takes the same early return as the sentinel and gets no mark - but not the same
     * immediate: {@code descend} folds only the inner product and emits the division itself, so
     * the subtree reaches the backend as an {@code (i32, f32)} pairing that answers NaN through
     * {@code int32_div} and {@code cvt_itof}.</li>
     * </ul>
     * A pure-constant subtree that BOTH folds decline - {@code 10 / 0} or {@code 10 / (3 - 3)},
     * whose divisor is zero at INT width and at LONG width alike - takes NEITHER of the two exits
     * above and DOES join {@link #i64WidenArithRoots}. Both folds have to decline for that:
     * {@code 10 / (2_000_000_000 / (65_536 * 65_537))} divides by zero at LONG width only, since
     * the inner product wraps onto 65536 at INT width, so {@link #markFoldedI64ConstArith}
     * succeeds and that subtree takes the fold exit instead. {@link #isConstantArithSubtree}
     * answers through {@link #tryFoldConstantArith}, which throws the same
     * {@link NumericException} for a zero divisor as it throws for a column, so it cannot tell the
     * two apart. The consequences are benign, though not because of the widening: {@code descend}
     * emits the per-operation IR (the fold threw), {@code visit()} does reach the node, the mark
     * IS consumed, and the SX_I64 carries {@code int32_div}'s INT_NULL to LONG_NULL, which
     * {@code int64_to_double} reads as NaN. {@code DivInt#getInt} folds to INT_NULL on the Java
     * side and {@code Numbers.intToDouble} turns THAT into the NaN the comparison reads. Unwidened
     * the same INT_NULL would reach {@code int32_to_float} / {@code cvt_itof} instead, and those
     * answer NaN too, so the integer side reads NaN either way - the widening is the conservative
     * default, not the source of the NaN. The cost is the scalar backend for a predicate a
     * divisor-free spelling would have vectorized. Relaxing it needs no new machinery -
     * {@link #tryFoldConstantArithFloat} already accepts any pure-constant arithmetic subtree and
     * has no zero-divisor check to throw on - but the payoff is degenerate: every shape it would
     * cover folds to INT_NULL on the Java side, so the comparison's integer side is a compile-time
     * NULL. The conservative answer stands on that, not on the cost of the test.
     * <p>
     * An F4 arithmetic PEER needs no such care: {@code +(FF)} and {@code *(FF)} exist, so
     * {@code f * 2} evaluates at f32 in the Java filter too (it reads the INT operand through
     * {@code IntFunction#getFloat}), which is exactly what {@code cvt_itof} does inside an
     * arithmetic node. Only the comparison itself runs at a different width in the two engines.
     */
    private void markIntCmpFloatOperand(BoundExpression intSide, BoundExpression floatSide) {
        if (intSide == null || !isFloatLeaf(floatSide) || isIntegerConst(intSide)) {
            return;
        }
        final int intType = arithExprType(intSide);
        if (!isNarrowIntTypeCode(intType)) {
            // I8 already lands on the (i64, f32) arm and F4 / F8 / UNDEFINED are not this pairing.
            return;
        }
        if (isNarrowIntLeaf(intSide)) {
            if (intType == I1_TYPE || intType == I2_TYPE) {
                return;
            }
            if (isGenuineIntegerLeaf(intSide)) {
                addI64WidenLeaf(intSide);
                return;
            }
            // A SYMBOL / IPv4 / GEOINT leaf shares the I4 code but does not compare as an integer
            // lane. SQL type checking rejects such a comparison against a FLOAT before the
            // serializer sees it, so this only backstops that defensively - and it backstops it on
            // the fail-closed side.
            unwidenableIntCmpFloatNode = intSide;
            return;
        }
        if (intCmpFloatMagnitudeBound(intSide) <= (long) FLOAT_EXACT_INT_LIMIT) {
            // Every value the subtree can produce has an exact 32-bit float, so f32 and f64
            // compare it identically and the pairing already agrees with the Java filter.
            return;
        }
        if (markFoldedI64ConstArith(intSide)) {
            // A PURE-CONSTANT subtree is not an arithmetic operand at all to the Java filter -
            // FunctionParser folds it to one IntConstant, which the comparison reads through
            // getDouble(). descend() now emits it as the single I8 IMM holding that same wrapped
            // value, so the pairing becomes (i64, f32) and lands on the f64 arm. The predicate's
            // own operations disappear with it, so nothing narrow is left to pair against the
            // float.
            return;
        }
        if (isConstantArithSubtree(intSide)) {
            // The width-aware fold declined on a subtree the LONG-width fold accepts: its INT-width
            // value is the NULL sentinel (1_073_741_824 * 2), or a divisor that is non-zero at long
            // width wrapped to zero at INT width (7 / (65_536 * 65_536)). The two shapes skip the
            // mark for different reasons. For the sentinel a mark would be unsafe: descend()
            // replaces the whole subtree with one I4 immediate and returns false, so visit() never
            // sees the node and the outstanding-mark gate would decline the filter. For the
            // wrapped divisor descend() emits the division itself and visit() DOES see the node,
            // so a mark there would be consumed - skipping it is a throughput choice, and that
            // shape reaches the backend as an (i32, f32) pairing. Both fold to INT_NULL, which
            // reads as NaN on every path; see the javadoc.
            return;
        }
        // A wrapping INT-width subtree over a column or bind variable - or a pure-constant one
        // whose zero divisor makes BOTH folds throw, which isConstantArithSubtree cannot
        // distinguish from the former and which the javadoc explains costs only throughput here.
        // Widen its RESULT.
        i64WidenArithRoots.add(intSide);
    }

    /**
     * Reports whether {@code node} is an integer arithmetic subtree with no column and no bind
     * variable in it, i.e. one {@code FunctionParser} would have folded to a single constant.
     * {@link #tryFoldConstantArith} answers exactly that question - it evaluates the subtree from
     * its constant tokens alone and throws when a leaf is not one - and it memoizes, so asking is
     * cheap. A fold error (a zero divisor) also reports {@code false}, which is the conservative
     * answer: such a subtree keeps its per-operation IR and does reach {@code visit()}.
     */
    private boolean isConstantArithSubtree(BoundExpression node) {
        try {
            tryFoldConstantArith(node);
            return true;
        } catch (NumericException notConstant) {
            return false;
        }
    }

    /**
     * An upper bound on the magnitude of the values an integer subtree can produce, or
     * {@link Long#MAX_VALUE} when no bound is provable. {@link #markIntCmpFloatOperand} uses it to
     * keep the JIT for the narrow arithmetic that cannot round: a subtree bounded by 2^24 has an
     * exact 32-bit float for every value it can take, so the f32 comparison the backend performs
     * selects the same rows as the f64 one the Java filter performs.
     * <p>
     * The bound is over the UNWRAPPED arithmetic, which is what makes it usable whatever width the
     * backend computes at. A bound of 2^24 or less rules out an int32 wrap outright (2^24 is far
     * inside the INT range), and a narrower i8 / i16 wrap can only bring the magnitude down to
     * 32767 or less - still exact. It also rules out the INT_NULL sentinel, whose magnitude is
     * 2^31: only BYTE and SHORT leaves carry a bound at all, and neither has a NULL sentinel -
     * every bit pattern is a legal value.
     * <p>
     * Division is bounded only by a non-zero integer CONSTANT divisor. {@code DivInt#getInt}
     * answers INT_NULL for a zero divisor, so a divisor that can be zero puts the sentinel's 2^31
     * back into range.
     */
    private long intCmpFloatMagnitudeBound(BoundExpression node) {
        if (node == null) {
            return Long.MAX_VALUE;
        }
        if (kind(node) == LITERAL || kind(node) == BIND_VARIABLE) {
            return switch (arithExprType(node)) {
                case I1_TYPE -> 128L;
                case I2_TYPE -> 32_768L;
                default -> Long.MAX_VALUE;
            };
        }
        if (kind(node) == CONSTANT) {
            return constantMagnitudeBound(node);
        }
        if (kind(node) != OPERATION) {
            return Long.MAX_VALUE;
        }
        if (paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            return intCmpFloatMagnitudeBound(rhs(node));
        }
        if (paramCount(node) != 2) {
            return Long.MAX_VALUE;
        }
        final long lhs = intCmpFloatMagnitudeBound(lhs(node));
        if (lhs > (long) FLOAT_EXACT_INT_LIMIT) {
            return Long.MAX_VALUE;
        }
        if (Chars.equals(operator(node), '/')) {
            // Integer division never grows the magnitude, but only a non-zero constant divisor
            // rules out the INT_NULL a zero divisor produces.
            final long divisor = constantMagnitudeBound(rhs(node));
            return divisor >= 1 && divisor != Long.MAX_VALUE ? lhs : Long.MAX_VALUE;
        }
        final long rhs = intCmpFloatMagnitudeBound(rhs(node));
        if (rhs > (long) FLOAT_EXACT_INT_LIMIT) {
            return Long.MAX_VALUE;
        }
        // Both operands are at most 2^24 here, so neither sum nor product can overflow a long.
        if (Chars.equals(operator(node), '+') || Chars.equals(operator(node), '-')) {
            return lhs + rhs;
        }
        if (Chars.equals(operator(node), '*')) {
            return lhs * rhs;
        }
        return Long.MAX_VALUE;
    }

    // The absolute value of an integer CONSTANT (bare or unary-minus wrapped), or
    // Long.MAX_VALUE when the token is not one. See intCmpFloatMagnitudeBound.
    private long constantMagnitudeBound(BoundExpression node) {
        if (node == null) {
            return Long.MAX_VALUE;
        }
        if (kind(node) == OPERATION && paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
            return constantMagnitudeBound(rhs(node));
        }
        if (kind(node) != CONSTANT || token(node) == null || isReservedConstantKeyword(token(node))) {
            return Long.MAX_VALUE;
        }
        try {
            final long value = Numbers.parseLong(token(node));
            return value == Long.MIN_VALUE ? Long.MAX_VALUE : Math.abs(value);
        } catch (NumericException notLong) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * Installs the width marks of every comparison, {@code IN} and arithmetic node of one predicate,
     * top-down. It walks with an explicit stack rather than recursion: a predicate nests as deep as
     * the configured expression depth allows, which overflows the compiling thread's stack.
     */
    private void markWidthSemantics(BoundExpression root) {
        if (!isWidthSemanticsNode(root)) {
            return;
        }
        try {
            widthSemanticsStack.push(root);
            while (widthSemanticsStack.notEmpty()) {
                markWidthSemanticsNode(widthSemanticsStack.pop());
            }
        } finally {
            widthSemanticsStack.clear();
            if (widthSemanticsStack.getCapacity() > WIDTH_SEMANTICS_STACK_SHRINK_THRESHOLD) {
                widthSemanticsStack.resetCapacity();
            }
        }
    }

    private void markWidthSemanticsNode(BoundExpression node) {
        markNarrowConstCmpWidenNode(node);
        final boolean isIn = kind(node) == FUNCTION && SqlKeywords.isInKeyword(operator(node));
        final boolean isUnaryMinus = paramCount(node) == 1 && Chars.equals(operator(node), '-');
        if (isArithmeticOperation(node) || isUnaryMinus) {
            final int exprType = arithExprType(node);
            if (isUnaryMinus) {
                markWidthSemanticsOperand(rhs(node), exprType);
                pushWidthSemanticsNode(rhs(node));
            } else {
                // A DOUBLE-width arithmetic node has to COMPUTE at f64, not merely compare there.
                // Its DOUBLE literal operands are the only 8-byte source the observer cannot see,
                // so widening them is what puts the node on convert()'s f64 arm. A unary minus is
                // skipped: descend() folds "-1.5" into a single immediate and the constant it
                // wraps is not an arithmetic operand at all, so marking it would drop a filter
                // such as "afloat > -1.5" onto the scalar backend for nothing.
                if (exprType == F8_TYPE) {
                    markDoubleWidthArithConstOperand(node, lhs(node));
                    markDoubleWidthArithConstOperand(node, rhs(node));
                }
                markWidthSemanticsOperand(lhs(node), exprType);
                markWidthSemanticsOperand(rhs(node), exprType);
                pushWidthSemanticsNode(rhs(node));
                pushWidthSemanticsNode(lhs(node));
            }
            return;
        }

        if (isIn && argCount(node) > 0) {
            final BoundExpression key = inKey(node);
            final int keyType = arithExprType(key);
            // `k IN (e0, e1, ...)` re-serializes the key once per element, but the key is ONE node
            // and carries one emitted width, so a single 64-bit pairing pulls the whole list to
            // 64 bits. Decide that first, then harmonise every operand to it: the Java InLong path
            // reads the key through getLong() and a narrow-int element through
            // Numbers.intToLong(getInt()), so sign-extending either is value preserving.
            boolean hasLongPairing = false;
            for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                if (foldCmpType(keyType, argAt(node, i)) == I8_TYPE) {
                    hasLongPairing = true;
                    break;
                }
            }
            if (hasLongPairing) {
                markCmpOperandWidenedToI64(key);
            }
            for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                final BoundExpression element = argAt(node, i);
                // A NULL element follows the width the LIST settled on. While the list stays at
                // INT width that is the key's I4 (INT_NULL); once a 64-bit pairing lifts the key to
                // i64 it is LONG_NULL at I8 - which is what the Java filter compares against, since
                // Numbers.intToLong(INT_NULL) is LONG_NULL. The predicate-wide observer knows
                // neither, because it sees the narrowest column anywhere in the predicate.
                if (isNullConstant(element)) {
                    if (hasLongPairing) {
                        // No hasI64WidenArithConstant, for the reason
                        // markCmpOperandWidenedToI64 gives: the key this element pairs with is
                        // widened in the same breath and carries the consequence.
                        i64WidenConstants.add(element);
                    } else if (keyType == I4_TYPE) {
                        intWidthNullElements.add(element);
                    }
                }
                if (hasLongPairing) {
                    markCmpOperandWidenedToI64(element);
                }
                markIntCmpFloatOperand(key, element);
                markIntCmpFloatOperand(element, key);
            }
            pushWidthSemanticsNode(key);
            for (int i = argCount(node) - 2; i > -1; i--) {
                pushWidthSemanticsNode(argAt(node, i));
            }
            return;
        }

        int cmpType = foldCmpType(UNDEFINED_CODE, lhs(node));
        cmpType = foldCmpType(cmpType, rhs(node));
        for (int i = 0, n = argCount(node); i < n; i++) {
            cmpType = foldCmpType(cmpType, argAt(node, i));
        }
        final boolean isCmpLong = cmpType == I8_TYPE;
        // The two-operand IN form (single element, key and element in lhs / rhs) reaches here
        // instead of the args loop above and needs the same harmonisation.
        if (isCmpLong && paramCount(node) == 2 && (isComparisonToken(token(node)) || isIn)) {
            // A bare narrow-int leaf (column / bind variable) compared at long width against
            // a LONG operand must sign-extend to i64, so the four-lane AVX2 path compares it
            // at 64-bit width: the LONG operand loads at full width and cmp_* dispatches on a
            // single dtype, so an un-widened narrow leaf produces a width-mismatched vector
            // compare (garbage lanes). markNarrowConstCmpWidenPair covers the narrow-vs-out-of-
            // range-constant case and the IN path covers IN keys, but neither covers a plain
            // column-vs-column / column-vs-bind comparison. Outside wide-lane mode the emitted
            // SX_I64 forces scalar via serialize()'s i64WidenLeaves gate, matching master's
            // mixed-size scalar path.
            // Both operands of a 64-bit comparison are read at 64 bits by the Java filter, so
            // widening either is exact. A narrow LEAF sign-extends (IntColumn#getLong), and an
            // integer CONSTANT has to follow it: the type observer sees columns only, so an
            // all-INT-column predicate would emit it at I4 against the peer's i64 lanes.
            markCmpOperandWidenedToI64(lhs(node));
            markCmpOperandWidenedToI64(rhs(node));
        }
        // Asked for every comparison, whatever else the predicate contains: an out-of-INT-range
        // constant compared against a narrow arithmetic subtree has to widen regardless. markNarrowConstCmp-
        // WidenPair covers only a bare LITERAL / BIND_VARIABLE leaf, so a unary-minus-wrapped column
        // (-i < 2147483649) fell through both and the constant was emitted as a lossy F4 immediate.
        // The scalar and vectorized backends then disagreed with each other, which made the answer
        // depend on whether the host has AVX2. maybeWidenCmpConstOperand carries its own predicate -
        // an integer CONSTANT of I8 type against an OPERATION with a narrow arithExprType - so it
        // is safe to ask unconditionally.
        if (paramCount(node) == 2 && isComparisonToken(token(node))) {
            maybeWidenCmpConstOperand(lhs(node), rhs(node));
            maybeWidenCmpConstOperand(rhs(node), lhs(node));
        }
        // An INT-width integer expression against a FLOAT operand compares at f32 in both
        // backends and at f64 in the Java filter. The single-value IN form spells the same
        // pairing with key and element in lhs / rhs, so it takes the same rule.
        if (paramCount(node) == 2 && (isComparisonToken(token(node)) || isIn)) {
            markIntCmpFloatOperand(lhs(node), rhs(node));
            markIntCmpFloatOperand(rhs(node), lhs(node));
        }
        // The single-value IN form keeps its key / element in lhs / rhs, so it needs the same
        // key-width NULL rule the args loop above applies. See intWidthNullElements.
        if (isIn && paramCount(node) == 2) {
            final BoundExpression nullElement = isNullConstant(rhs(node)) ? rhs(node)
                    : isNullConstant(lhs(node)) ? lhs(node) : null;
            if (nullElement != null) {
                final int keyWidth = arithExprType(nullElement == rhs(node) ? lhs(node) : rhs(node));
                if (keyWidth == I8_TYPE) {
                    // No hasI64WidenArithConstant here either - see markCmpOperandWidenedToI64.
                    i64WidenConstants.add(nullElement);
                } else if (keyWidth == I4_TYPE) {
                    intWidthNullElements.add(nullElement);
                }
            }
        }
        for (int i = argCount(node) - 1; i > -1; i--) {
            pushWidthSemanticsNode(argAt(node, i));
        }
        pushWidthSemanticsNode(rhs(node));
        pushWidthSemanticsNode(lhs(node));
    }

    private void pushWidthSemanticsNode(BoundExpression node) {
        if (isWidthSemanticsNode(node)) {
            widthSemanticsStack.push(node);
        }
    }

    /**
     * Harmonises one operand of a comparison or {@code IN} pairing that runs at 64 bits: a narrow
     * leaf and an integer constant both sign-extend, and a narrow arithmetic subtree drops the
     * predicate to the scalar backend, whose {@code convert()} carries the i32-against-i64 pairing.
     */
    private void markCmpOperandWidenedToI64(BoundExpression node) {
        if (isNarrowIntLeaf(node)) {
            addI64WidenLeaf(node);
            return;
        }
        if (isIntegerConst(node)) {
            // Widening an immediate needs no SX_I64 and costs no vectorization, so it goes in the
            // constant-only set: emitting `0` at I8 against an i64 peer is what the observer would
            // have done anyway whenever it saw an 8-byte column.
            //
            // Deliberately WITHOUT hasI64WidenArithConstant, unlike markDoubleWidthConst and
            // markWidthSemanticsOperand. Those widen a constant that stands alone, so only that
            // flag can carry the lane-width hazard. This one is half of a pairing whose other half
            // this same method widens in the same breath, and the peer carries the consequence: a
            // narrow-int leaf takes an SX_I64, which visit()'s i64WidenLeaves gate turns into
            // forceScalarMode outside wide-lane mode, and an 8-byte peer means the observer already
            // reports 8 bytes, where hasWidthChangingI64WidenConstant() answers false whatever this
            // flag holds. The two NULL-element sites in markWidthSemanticsNode - the IN args loop and
            // the two-operand IN form - widen a constant on the same footing and omit the flag for
            // the same reason. Measured over a 2,128-shape sweep through serialize(): 600 of the
            // 1,084 shapes that serialize reach these three sites, and setting the flag at all
            // three changed no execution hint. The widening only ever happens for a pairing that
            // settled at 64 bits, so the predicate holding it either observes 8 bytes itself or
            // carries the SX_I64 of a narrow-int peer, which settles the hint above the
            // pending-constant gate. A FLOAT peer would carry nothing - it is neither a narrow-int
            // leaf nor an integer constant - but the binder never hands one over: an integer IN
            // key rejects a FLOAT element (`1 in (afloat, 5_000_000_000)` fails in
            // InLongFunctionFactory with "cannot compare LONG with type FLOAT").
            i64WidenConstants.add(node);
            return;
        }
        forceScalarOnUnharmonisedNarrowArith(node);
    }

    /**
     * Forces the scalar backend when {@code node} is a NARROW-width arithmetic subtree that a
     * 64-bit comparison peer will read, and the four-lane mode is not selected.
     * <p>
     * An INT arithmetic subtree computes at i32 and wraps, exactly as {@code MulInt#getInt} does,
     * and the comparison sign-extends its RESULT - which is what the Java filter does too, since
     * {@code IntFunction.getLong()} is {@code Numbers.intToLong(getInt())}. This leaves the pairing
     * to reach the backend as i32-against-i64. Neither vectorized mode reproduces the Java answer
     * for it: the single-size loop compares a packed i32 half against i64 lanes, and the four-lane
     * one was measured returning zero rows for {@code -i32 < 2147483649} where Java returns every
     * row. Only the scalar backend's {@code convert()} carries the complete table, INT_NULL to
     * LONG_NULL included.
     * <p>
     * This costs vectorization on a common shape - {@code WHERE i * j > long_col} now runs scalar -
     * which is the tradeoff for computing the product at the width the Java filter computes it at.
     * Master widened the operands instead, so the product ran at 64 bits and vectorized; that is
     * exactly the behaviour this change removes. Emitting an SX_I64 over the subtree's RESULT, the
     * way {@link #maybeEmitI64ArithRootWidening} does for a FLOAT peer, would harmonise the widths
     * without touching the wrap and let the pairing vectorize again; that is the obvious
     * follow-up, deliberately left out of this change because the scalar path is already correct
     * here and the four-lane predicates would have to be re-derived.
     * <p>
     * A subtree with no column and no bind variable in it never reaches that tradeoff:
     * {@link #markFoldedI64ConstArith} collapses it to the single 8-byte immediate the Java
     * filter's own constant fold produces, so no narrow operand reaches the backend at all.
     */
    private void forceScalarOnUnharmonisedNarrowArith(BoundExpression node) {
        if (node == null || kind(node) != OPERATION) {
            return;
        }
        final boolean isUnaryMinus = paramCount(node) == 1 && Chars.equals(operator(node), '-');
        if (!isArithmeticOperation(node) && !isUnaryMinus) {
            return;
        }
        final int type = arithExprType(node);
        if (type == I1_TYPE || type == I2_TYPE || type == I4_TYPE) {
            if (markFoldedI64ConstArith(node)) {
                return;
            }
            forceScalarMode = true;
        }
    }

    /**
     * Records a NARROW integer arithmetic subtree with no column and no bind variable in it as a
     * fold root {@link #descend} emits as one I8 IMM, and reports whether it did.
     * <p>
     * The Java filter never runs such a subtree: {@code FunctionResolver#functionToConstant0} folds
     * it bottom-up into a single {@code IntConstant}, and a 64-bit comparison reads that constant
     * through {@code IntConstant#getLong()}. {@link #foldConstantArithWidthAware} reproduces both
     * halves exactly - it evaluates a narrow node as
     * {@code Numbers.intToLong(tryFoldConstantArithI4(node))}, which is per-operation {@code int}
     * wrapping followed by the same sign extension - so the
     * immediate this emits is the value the Java filter compares against, wrapping chains
     * ({@code 1000000 * 1000000}) and non-modular division ({@code (1000000 * 1000000) / 1000000})
     * included.
     * <p>
     * Because the subtree collapses to an immediate, the reason
     * {@link #forceScalarOnUnharmonisedNarrowArith} exists does not apply to it: nothing narrow is
     * left for the backend to pair against the 64-bit peer, so the predicate keeps the vectorized
     * loop it had before this PR. Without the fold the operations were emitted at INT width -
     * {@code (i32 1000)(i32 1000)(*)(i64 along)(>)} - and the single-size loop would have compared
     * i64 lanes against a register holding packed i32, which is why the force was load-bearing.
     * <p>
     * Two subtrees are deliberately left to the scalar backend. One whose fold declines - a zero
     * divisor at INT width, an operand no numeric parser accepts - keeps the per-operation IR and
     * the force, since the native {@code int32_div} is what reproduces {@code DivInt}'s NULL there.
     * One that folds onto the NULL sentinel keeps them too: the scalar {@code convert()} already
     * carries INT_NULL to LONG_NULL, so the current path is correct, and moving a sentinel-valued
     * immediate onto a vector loop is not a change this fold needs to make to restore throughput.
     */
    private boolean markFoldedI64ConstArith(BoundExpression node) {
        final long imm;
        try {
            imm = foldConstantArithWidthAware(node);
        } catch (NumericException notConstant) {
            return false;
        }
        if (imm == Numbers.LONG_NULL) {
            return false;
        }
        i64FoldedArithRoots.add(node);
        return true;
    }

    /**
     * Marks a DOUBLE literal operand of a DOUBLE-width arithmetic node for 8-byte emission. See
     * {@link #isDoubleConst} for why the Java filter always reads such a literal at f64, and
     * {@link #markDoubleWidthConst} for what the mark costs.
     * <p>
     * {@code parent} is the arithmetic node the literal is an operand of, which is what decides
     * whether the mark also announces a wide-lane conversion - see
     * {@link #isNarrowLaneDoubleConstArith}.
     */
    private void markDoubleWidthArithConstOperand(BoundExpression parent, BoundExpression child) {
        if (isDoubleConst(child)) {
            markDoubleWidthConst(child);
            // The widened IMM meets four-byte lanes, so the four-lane loop has to promote the peer
            // through cvt_ftod: that IS a wide-lane conversion, and getExecHint() reads the flag to
            // tell a filter that merely ENTERED the mode from one the mode is load-bearing for.
            // hasWideLaneConversionSource() answers the same question ahead of the traversal
            // through WIDE_LANE_SOURCE_DOUBLE_CONST_ARITH, so the two stay in step and the
            // short-circuit path is never handed a filter the four-lane backend will run.
            if (isWideLaneMode && isNarrowLaneDoubleConstArith(parent)) {
                hasEmittedWideLaneConversion = true;
            }
        }
    }

    private void markWidthSemanticsOperand(BoundExpression child, int parentType) {
        if (parentType == I1_TYPE || parentType == I2_TYPE || parentType == I4_TYPE) {
            // A narrow arithmetic node computes at its own width and wraps, so its integer constant
            // operands must be emitted at that width whatever else the predicate contains.
            if (isIntegerConst(child)) {
                narrowKeptConstants.add(child);
            }
        } else if (parentType == I8_TYPE) {
            // A GENUINELY 64-bit arithmetic node - one with a real LONG operand - resolves the (LL)
            // factory in Java, which reads a narrow operand through IntColumn#getLong(), an exact
            // sign extension. Widening the LEAF here matches that and leaves the node's operands at
            // one width, so the four-lane backend can take it.
            //
            // This is leaf promotion, not the arithmetic widening this change removes: the node is
            // 64 bits because an operand IS 64 bits, never because a narrower one overflowed.
            //
            // A narrow arithmetic SUBTREE operand is deliberately not promoted the same way - it
            // computes at i32 and wraps, and widening its LEAVES would stop the wrap - so the
            // pairing stays mixed-width and has to run scalar, exactly as at a comparison boundary.
            if (isNarrowIntLeaf(child)) {
                addI64WidenLeaf(child);
            } else if (child != null && kind(child) == CONSTANT
                    && isNarrowIntTypeCode(arithExprType(child))) {
                // A narrow integer CONSTANT operand of the same node reaches the backend the same
                // way, and needs the same promotion for a different reason: the Java filter folds
                // the node through FunctionResolver#functionToConstant0, whose (LL) factory reads
                // this operand at LONG width, while the predicate-wide type observer types the
                // immediate at the widest COLUMN or BIND VARIABLE it saw - PredicateContext's
                // handleColumn() and handleBindVariable() both feed it. An all-INT-column
                // predicate therefore emitted `anint >= (446_488 - 114_763L)` as
                // (i64 114763L)(i32 446488L)(-) - a 4-byte immediate against an 8-byte one under a
                // single operator, which is what areWideLaneWidthsHarmonised() reports. The
                // four-lane avx2::convert() does sign-extend the i32 side, so the rows came out
                // right, but the width the JAVA filter reads at is the frontend's answer to give
                // and it was giving the wrong one; a NEGATED narrow constant already emitted at 8
                // bytes here, through forceScalarOnUnharmonisedNarrowArith's fold, so the two
                // spellings of the same operand also disagreed with each other.
                //
                // Widening emits no SX_I64, so this joins the CONSTANT set rather than the leaf
                // set and answers hasWidthChangingI64WidenConstant() for the narrower lanes the
                // widened immediate must stay off. That answer does not move, and the observer
                // counting BIND VARIABLES as well as columns is what makes that hold: the node is
                // 64 bits only because an operand of it is, and arithExprType0 reads I8 off a LONG
                // column, a LONG bind variable or a LONG constant. The first two are observed at
                // eight bytes in the same pass, so a predicate whose observed constant width is
                // narrower than that leaves the LONG constant as the 64-bit operand, and that
                // constant sets the same flag below.
                i64WidenConstants.add(child);
                hasI64WidenArithConstant = true;
            } else {
                forceScalarOnUnharmonisedNarrowArith(child);
            }
        }
        // An out-of-INT-range integer constant operand. The predicate-wide type observer sees
        // columns only, so an all-INT-column predicate types it at I4 and serializeNumber's
        // parseInt rejects it outright; a co-present FLOAT column types it at F4 and
        // serializeNumber rounds it. Neither can represent it - emit a full I8 IMM.
        //
        // This widens an IMM and emits no SX_I64, so it belongs in the constant-only set: the leaf
        // set is what visit() reads to drop a predicate onto the scalar backend, and doing that
        // unconditionally here cost the four-lane and single-size loops every LONG / TIMESTAMP /
        // DOUBLE predicate carrying such a constant, where the observer already reports 8 bytes and
        // the widening changes no width at all. hasWidthChangingI64WidenConstant() carries the
        // narrower-lane case the force IS load-bearing for.
        if (isIntegerConst(child) && arithExprType(child) == I8_TYPE) {
            i64WidenConstants.add(child);
            hasI64WidenArithConstant = true;
        }
    }

    /**
     * Tags a narrow-int column / bind-variable leaf and the out-of-INT-range integer
     * constant it is compared against for i64 widening.
     * <p>
     * The type observer sees only columns, so a predicate whose widest observed type
     * is an INT column types an out-of-INT-range constant down to I4;
     * {@link #serializeNumber} then emits it as a 32-bit float on the int-parse
     * overflow, and floats near 2^31 are spaced 256 apart, so distinct INT rows
     * collapse onto one float and match spuriously (e.g. {@code i32 = 2_147_483_648}
     * admits 2_147_483_647 / 2_147_483_646). The Java filter reads the comparison at long
     * width - the constant is a LONG literal, so overload resolution picks the (LL) comparison and
     * reads the column through {@code IntColumn#getLong} - so no INT value equals it. Mirror that:
     * sign-extend the leaf (value-preserving) and emit the constant as a full I8 IMM. The
     * mark is per node, so a sibling in-range comparison is unaffected; eligible integer
     * comparisons, arithmetic, and IN shapes use the four-lane AVX2 path.
     * <p>
     * For an IN whose key is a narrow-int leaf and any element is out-of-INT-range, the Java
     * InLong path reads the key at long width, so widen the key and every integer-constant element
     * (all value-preserving) to keep each pairing at one width. The single-value form keeps
     * key / element in lhs / rhs.
     * <p>
     * A FLOAT leaf compared directly against an out-of-INT-range integer constant
     * diverges the same way (INT and FLOAT are both 4 bytes, so the constant types
     * down to F4 and rounds to the nearest float, e.g. 3000000200 -> 3000000256f).
     * Here only the constant widens to I8; the FLOAT column is not sign-extended but
     * promoted to double by the scalar convert(), matching the Java filter which
     * compares both operands at double width. See {@link #isFloatLeaf}. DOUBLE columns
     * already compare exactly and are left vectorized.
     */
    private void markNarrowConstCmpWidenNode(BoundExpression node) {
        if (node == null) {
            return;
        }
        if (kind(node) == FUNCTION && SqlKeywords.isInKeyword(operator(node))) {
            if (argCount(node) > 0) {
                final BoundExpression key = inKey(node);
                if (isNarrowIntLeaf(key)) {
                    boolean hasOutOfRange = false;
                    for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                        if (isIntegerConst(argAt(node, i)) && arithExprType(argAt(node, i)) == I8_TYPE) {
                            hasOutOfRange = true;
                            break;
                        }
                    }
                    if (hasOutOfRange) {
                        addI64WidenLeaf(key);
                        for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                            final BoundExpression element = argAt(node, i);
                            if (isIntegerConst(element)) {
                                addI64WidenLeaf(element);
                            }
                        }
                    }
                } else if (isFloatLeaf(key)) {
                    // IN over a FLOAT key is an OR of equalities, and equality against a constant
                    // with no exact float has no float bound that reproduces it: any float emitted
                    // would match the rows that round to it, so the JIT returned rows whose value is
                    // not the one asked for (and NOT IN dropped them). Widen every such element to
                    // double - four-lane AVX2 promotes the float key alongside it. The
                    // single-value form keeps key / element in lhs / rhs and takes the pair path
                    // below, which routes to the same rule via markFloatCmpConst.
                    for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                        final BoundExpression element = argAt(node, i);
                        if (isFloatWideningConst(element)) {
                            markFloatCmpConst(element);
                        }
                    }
                } else if (isDoubleWidthArithOperand(key)) {
                    // IN over a DOUBLE-width arithmetic key is the same OR of equalities, and the
                    // key is invisible to the F4 rule above. See markDoubleWidthConst.
                    for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                        final BoundExpression element = argAt(node, i);
                        if (isFloatWideningConst(element)) {
                            markDoubleWidthConst(element);
                        }
                    }
                }
                // An out-of-INT-range constant element against a narrow ARITHMETIC key needs the
                // same compensation the comparison arm gets, or it types down to a lossy F4.
                for (int i = 0, n = argCount(node) - 1; i < n; i++) {
                    maybeWidenCmpConstOperand(argAt(node, i), key);
                }
            } else {
                markNarrowConstCmpWidenPair(node);
                // The single-value form keeps key / element in lhs / rhs, so it needs the
                // arithmetic-operand compensation the comparison arm gets: an out-of-INT-range
                // constant against a narrow arithmetic key types down to a lossy F4 otherwise.
                maybeWidenCmpConstOperand(lhs(node), rhs(node));
                maybeWidenCmpConstOperand(rhs(node), lhs(node));
            }
            return;
        }
        if (kind(node) == OPERATION
                && paramCount(node) == 2
                && isComparisonToken(token(node))) {
            markNarrowConstCmpWidenPair(node);
        }
    }

    private void markNarrowConstCmpWidenPair(BoundExpression cmp) {
        final BoundExpression a = lhs(cmp);
        final BoundExpression b = rhs(cmp);
        final BoundExpression narrowLeaf;
        final BoundExpression constNode;
        if (isNarrowIntLeaf(a) && isIntegerConst(b)) {
            narrowLeaf = a;
            constNode = b;
        } else if (isNarrowIntLeaf(b) && isIntegerConst(a)) {
            narrowLeaf = b;
            constNode = a;
        } else if (isFloatLeaf(a) && isFloatWideningConst(b)) {
            markFloatCmpConst(b);
            return;
        } else if (isFloatLeaf(b) && isFloatWideningConst(a)) {
            markFloatCmpConst(a);
            return;
        } else if (isNarrowIntLeaf(a) && isNarrowIntCmpWideningConst(b)) {
            markNarrowIntCmpFloatConst(a, b);
            return;
        } else if (isNarrowIntLeaf(b) && isNarrowIntCmpWideningConst(a)) {
            markNarrowIntCmpFloatConst(b, a);
            return;
        } else if (isDoubleWidthArithOperand(a) && isFloatWideningConst(b)) {
            markDoubleWidthConst(b);
            return;
        } else if (isDoubleWidthArithOperand(b) && isFloatWideningConst(a)) {
            markDoubleWidthConst(a);
            return;
        } else {
            return;
        }
        // Only an out-of-INT-range constant diverges against a narrow-int leaf; an in-range one
        // already compares at int width on both paths, and widening it would needlessly force
        // scalar mode.
        if (arithExprType(constNode) != I8_TYPE) {
            return;
        }
        // The narrow-int leaf sign-extends alongside the constant (value-preserving).
        addI64WidenLeaf(narrowLeaf);
        addI64WidenLeaf(constNode);
    }

    /**
     * Sign-extends the RESULT of a narrow integer arithmetic subtree that a comparison puts against
     * a FLOAT operand, for the roots {@link #markIntCmpFloatOperand} tagged.
     * <p>
     * {@code SX_I64} is a STACK opcode, not a leaf annotation: both backends pop the top of the
     * value stack and sign-extend it when its type is i8 / i16 / i32, leaving i64 / f32 / f64
     * untouched (the {@code opcodes::Sx_I64} arm of {@code emit_code} in {@code jit/x86.h} and
     * {@code jit/aarch64.h}). Emitting it here - AFTER {@code serializeOperator} has written
     * the subtree's own opcode, in post-order - therefore widens the value the subtree produced.
     * <p>
     * That is what makes the lowering match the Java filter exactly. The subtree's OPERANDS stay
     * narrow, so the backend still dispatches {@code int32_add} / {@code int32_mul} /
     * {@code int32_div} / {@code int32_neg} and still wraps modulo 2^32, exactly as
     * {@code AddIntFunctionFactory.AddIntFunc#getInt} and friends do; only the wrapped result
     * promotes, exactly as {@code IntFunction#getDouble} = {@code Numbers.intToDouble(getInt())}
     * does. Widening the operands instead - by marking the subtree's leaves into
     * {@code i64WidenLeaves} - would dispatch {@code int64_mul} and stop the product wrapping,
     * which is the behaviour this PR exists to remove.
     * <p>
     * The NULL sentinel rides through untouched: {@code int32_to_int64(..., null_check)} maps
     * INT_NULL to LONG_NULL ({@code impl/x86.h:53-66}) and {@code int64_to_double} then maps that
     * to NaN, which is {@code Numbers.intToDouble(INT_NULL)}. This covers both ways the Java
     * filter produces the sentinel - an operand that was NULL, which the backend's own
     * {@code check_int32_null} propagates, and a wrap that LANDS on INT_MIN
     * ({@code 1_073_741_824 * 2}), which {@code MulIntFunctionFactory.Func#getInt} returns as a
     * plain wrapped value and {@code getDouble} then reads as NULL.
     * <p>
     * Only the scalar backend implements {@code Sx_I64} outside four-lane mode - {@code jit/avx2.h}'s
     * {@code emit_code} calls {@code decline_filter} when {@code wide_lane} is false, then emits
     * anyway to keep the value stack balanced (its {@code opcodes::Sx_I64} arm) - so the emission carries
     * the same {@code forceScalarMode} write {@link #maybeEmitI64Widening} makes.
     * A filter holding this pairing is never wide-lane eligible in the first place
     * ({@link #isWideLaneEligible} admits no comparison of an integer arithmetic subtree against a
     * FLOAT column), so the write always fires. Were that ever to change, the four-lane backend
     * fails closed rather than wrong: {@code avx2::sx_i64} ({@code jit/avx2.h:533-555}) sign-extends
     * an i32 operand and calls {@code decline_filter} for anything else.
     */
    private void maybeEmitI64ArithRootWidening(BoundExpression node) {
        if (!i64WidenArithRoots.contains(node)) {
            return;
        }
        putOperator(SX_I64);
        emittedI64WidenArithRoots.add(node);
        hasEmittedWideLaneConversion = true;
        if (!isWideLaneMode) {
            forceScalarMode = true;
        }
    }

    /**
     * Sign-extends a narrow integer leaf to i64, for the leaves the marker passes tagged: a narrow
     * column or bind variable that a comparison puts directly against a 64-bit peer, and the
     * out-of-INT-range constant on the other side of it. The Java filter reads such a leaf through
     * {@code IntColumn#getLong}, which is {@code Numbers.intToLong(getInt())}, so the widening is
     * exact. Arithmetic is NOT widened here: an INT subtree computes at 32 bits and wraps, and the
     * backend's {@code convert()} promotes its i32 result at the comparison. When that promotion
     * would be to f32 rather than f64, {@link #maybeEmitI64ArithRootWidening} sign-extends the
     * subtree's RESULT instead, after its operator, so the wrap is preserved.
     */
    private void maybeEmitI64Widening(BoundExpression node, int typeCode) {
        if (typeCode != I1_TYPE && typeCode != I2_TYPE && typeCode != I4_TYPE) {
            return;
        }
        if (isI64WidenLeaf(node)) {
            putOperator(SX_I64);
            // SX_I64 is supported only by the conservatively selected four-lane AVX2 mode, so every
            // other shape that emits it must retain the scalar correctness fallback. Tying
            // forceScalarMode to the emission itself keeps that a hard invariant rather than a
            // coincidence of the current width rules.
            hasEmittedWideLaneConversion = true;
            if (!isWideLaneMode) {
                forceScalarMode = true;
            }
        }
    }

    /**
     * Widens a bare out-of-INT-range integer constant that a comparison puts against a narrow-int
     * arithmetic operand (e.g. {@code (a*b) = 4999999999}). The type observer sees only INT and
     * FLOAT columns (both 4 bytes, so {@link TypesObserver#hasMixedSizes()} is false) and types the
     * constant down to a lossy F4. Left as F4, {@link #serializeNumber} rounds it to the nearest
     * float (4999999999 -> 5.0e9f, floats near 2^32 are 512 apart) and the JIT float-compares,
     * admitting rows the Java filter rejects. Adding it to {@code i64WidenLeaves} makes
     * {@link #serializeConstant} emit a full I8 IMM. Only the CONSTANT widens - the narrow product
     * itself keeps computing at i32, exactly as {@code MulInt#getInt} does, and the backend's
     * {@code convert()} promotes its result at the comparison.
     * <p>
     * A narrow-int LEAF compared against such a constant is already covered by
     * {@link #markNarrowConstCmpWidenPair}; this covers the arithmetic-operand
     * (product / sum) gap it misses, so {@code other} is restricted to an OPERATION.
     * An in-range (I4) constant keeps its narrow width.
     * <p>
     * A FLOATING-POINT bound needs the same treatment for the same reason, and
     * {@link #isNarrowIntCmpWideningConst} says which ones: {@code i + 0 > 16777216.0} reads the
     * bound exactly as {@code i > 16777216.0} does, but only the bare leaf is a
     * {@link #markNarrowConstCmpWidenPair} shape, so the subtree spelling kept emitting a rounded
     * F4 while {@code cvt_itof} rounded the i32 result alongside it. Only the CONSTANT widens here
     * too - sign-extending the subtree would stop it wrapping at i32, which is the one thing an INT
     * expression must keep doing.
     */
    private void maybeWidenCmpConstOperand(BoundExpression constNode, BoundExpression other) {
        if (constNode == null || other == null || kind(other) != OPERATION) {
            return;
        }
        // The integer arm keeps its CONSTANT-only shape. The floating-point one carries its own
        // guard - floatCmpConstValue accepts a bare or unary-minus-wrapped CONSTANT and nothing
        // else - so a negated bound (-i < -16777216.0) reaches it without relaxing that shape.
        final boolean isWideningConst = (kind(constNode) == CONSTANT
                && isIntegerConst(constNode) && arithExprType(constNode) == I8_TYPE)
                || isNarrowIntCmpWideningConst(constNode);
        if (!isWideningConst) {
            return;
        }
        final int otherType = arithExprType(other);
        if (otherType == I1_TYPE || otherType == I2_TYPE || otherType == I4_TYPE) {
            addI64WidenLeaf(constNode);
        }
    }

    /**
     * Returns the width to emit a never-matching IN pairing at when this pairing can never match, so
     * it must not reach the backend at all; {@link #UNDEFINED_CODE} when it is an ordinary pairing.
     * <p>
     * A NULL element only becomes a hazard once the key is width-sensitive, because that is what
     * drives the element to I4: {@link #serializeConstant} then
     * keeps the NULL at I4 and {@link #serializeNull}'s "byte/short type is not nullable" decline
     * never fires. The element reaches the backend as an I4 immediate while the key loads as a
     * size-1 or size-2 lane, and the comparison runs at the key's width against a register holding
     * the other one - three of every four BYTE lanes then compare the key against 0. So the fold is
     * gated on exactly {@link #isWidthSensitiveInKey}, and from there two independent reasons make
     * the pairing impossible:
     * <ul>
     * <li>a numeric CONSTANT key is never NULL, whatever width it ends up emitted at;</li>
     * <li>any other key read at BYTE or SHORT width has no NULL sentinel - every bit pattern is a
     * legal value - so no row can make it NULL. That covers a column, a bind variable and any
     * arithmetic over them, including a unary minus, which {@code arithExprType} deliberately
     * sees through.</li>
     * </ul>
     * A key that widens to INT keeps the ordinary pairing: INT has a real sentinel, so the pairing is
     * meaningful, and both sides are already I4 - except a narrow BINARY arithmetic key such as
     * {@code abyte + 1}, which reads at INT width but emits at the observer's narrow one. That shape
     * is safe for a different reason: {@code isArithmeticOperation} accepts it ({@code paramCount >= 2}),
     * so it sets {@code hasArithmeticOperations} and {@code forceScalarMode} routes it to the scalar
     * backend, whose {@code convert()} has the complete integer table. A UNARY minus does not set
     * that flag, which is why it needs the fold rather than the forcer.
     * <p>
     * GEOHASH, CHAR and BOOLEAN keys share the narrow type codes but {@code isWidthSensitiveInKey}
     * excludes them, which is what this needs: a GEOHASH has a NULL at every width, CHAR reads
     * {@code (char) 0} as NULL, and BOOLEAN keeps the decline {@code serializeNull} always gave it.
     * <p>
     * The width returned is I4 rather than the key's own. The key's emitted width is not knowable
     * here - for {@code 0 IN (null, abyte)} this pairing is serialized before {@code abyte} is
     * observed - and it does not need to be: the fold is an all-zero FULL register, which reads the
     * same at every lane width.
     */
    private int neverMatchingInPairingWidth(BoundExpression element, BoundExpression key, boolean isWidthSensitiveKey) {
        // isWidthSensitiveKey is serializeIn's cached isWidthSensitiveInKey(key), so a non-null key
        // is implied whenever it is true.
        if (!isNullConstant(element) || !isWidthSensitiveKey) {
            return UNDEFINED_CODE;
        }
        if (kind(key) == CONSTANT) {
            return I4_TYPE;
        }
        final int keyArithType = arithExprType(key);
        return keyArithType == I1_TYPE || keyArithType == I2_TYPE ? I4_TYPE : UNDEFINED_CODE;
    }

    private void putDoubleOperand(long offset, int type, double payload) {
        memory.putInt(offset, CompiledFilterIRSerializer.IMM);
        memory.putInt(offset + Integer.BYTES, type);
        memory.putDouble(offset + 2 * Integer.BYTES, payload);
        memory.putLong(offset + 2 * Integer.BYTES + Double.BYTES, 0L);
    }

    /**
     * Emits a pairing that is false on every row. The mask is an all-zero full register, so the
     * width only has to be one the backend can compare at, not the key's own. See
     * {@link #neverMatchingInPairingWidth}.
     */
    private void putNeverMatchingInPairing(int typeCode) {
        putOperand(IMM, typeCode, 0);
        putOperand(IMM, typeCode, 1);
        putOperator(EQ);
    }

    // The instruction before a NOT produced its operand. When that is an ordering comparison, its
    // complement replaces both: the backends compute it as one comparison, NULL and NaN included.
    private void putNot() {
        final long offset = memory.getAppendOffset() - INSTRUCTION_SIZE;
        final int complement = offset < 0 ? UNDEFINED_CODE : switch (memory.getInt(offset)) {
            case LT -> NOT_LT;
            case LE -> NOT_LE;
            case GT -> NOT_GT;
            case GE -> NOT_GE;
            default -> UNDEFINED_CODE;
        };
        if (complement != UNDEFINED_CODE) {
            memory.putInt(offset, complement);
        } else {
            putOperator(NOT);
        }
    }

    private void putOperand(int opcode, int type, long payload) {
        memory.putInt(opcode);
        memory.putInt(type);
        memory.putLong(payload);
        memory.putLong(0L);
    }

    private void putOperand(long offset, int opcode, int type, long payload) {
        putOperand(offset, opcode, type, payload, 0L);
    }

    private void putOperand(long offset, int opcode, int type, long lo, long hi) {
        memory.putInt(offset, opcode);
        memory.putInt(offset + Integer.BYTES, type);
        memory.putLong(offset + 2 * Integer.BYTES, lo);
        memory.putLong(offset + 2 * Integer.BYTES + Long.BYTES, hi);
    }

    private void putOperator(int opcode) {
        memory.putInt(opcode);
        // pad unused fields with zeros
        memory.putInt(0);
        memory.putLong(0L);
        memory.putLong(0L);
    }

    // Emit operator with label index in payload (for short-circuit opcodes)
    // Label conventions:
    // - Label 0 (l_next_row): skip row storage, move to next row (used by AND_SC on false)
    // - Label 1 (l_store_row): store row, then move to next row (used by OR_SC on true)
    // - Labels 2+: user-defined labels for IN() short-circuit, etc.
    private void putOperatorWithLabel(int opcode, int labelIndex) {
        // Currently we use up to 3 labels simultaneously
        assert labelIndex >= 0 && labelIndex < MAX_LABELS : "label index out of bounds: " + labelIndex;
        memory.putInt(opcode);
        memory.putInt(0); // options unused
        memory.putLong(labelIndex); // payload.lo = label index
        memory.putLong(0L); // payload.hi unused
    }

    /**
     * Rejects an ordering comparison ({@code <}, {@code <=}, {@code >},
     * {@code >=}) whose Java semantics the backends cannot reproduce on the
     * lane the IR gives the column. Throwing here makes
     * {@link io.questdb.griffin.SqlCodeGenerator} fall back to the Java filter,
     * which evaluates the predicate correctly.
     * <p>
     * SYMBOL compares the symbol strings, while the IR only carries the int
     * key. UUID and LONG128 compare the string representations in Java, while
     * the backends carry no 128-bit ordering
     * comparator at all - the i128 lane falls through the comparator's
     * {@code default: __builtin_unreachable()} and crashes the JVM.
     */
    private void rejectOrderingComparison(final CharSequence token, int position) throws SqlException {
        final short tag = ColumnType.tagOf(predicateContext.columnType);
        switch (tag) {
            case ColumnType.SYMBOL:
            case ColumnType.UUID:
            case ColumnType.LONG128:
                throw SqlException.position(position)
                        .put("operator: ").put(token).put(" is not supported for ")
                        .put(ColumnType.nameOf(tag)).put(" type");
            default:
                break;
        }
    }

    /**
     * Discards the IR the post-order visit already emitted for {@code node}'s own operands, so that
     * {@link #serializeCharOrdering} and {@link #serializeIPv4Ordering} can re-traverse them into
     * their multi-term expansions. The watermark is the one {@link #descend} recorded for THIS
     * node - see {@link #orderingRewindOffsets} for why the predicate root's does not do.
     * <p>
     * Declines JIT compilation when the top of the watermark stack is not this node. That cannot
     * happen while the push in {@link #descend} and the pop in {@link #visit} agree with
     * {@link #serializeOperator}'s dispatch, but the alternative to noticing is a rewind to a
     * foreign offset, which reaches the native compiler as a stream whose value stack underflows -
     * a JVM abort rather than an error. The Java filter is always correct, so decline instead.
     */
    private void rewindOrderingOperands(BoundExpression node) throws SqlException {
        if (orderingRewindNodes.size() == 0 || orderingRewindNodes.getLast() != node) {
            throw SqlException.position(node.getPosition())
                    .put("no rewind watermark for ordering operator: ").put(token(node));
        }
        final long offset = orderingRewindOffsets.getLast();
        memory.jumpTo(offset);
        bindVarFunctions.setPos(orderingRewindBindVarSizes.getLast());
        // Truncating bindVarFunctions invalidates every slot the memo recorded at or above the
        // watermark, and the map cannot remove a range, so drop the lot. Losing an entry below the
        // watermark only costs a duplicate slot; keeping one above it would make serializeBindVariable
        // emit a VAR index past the end of the vars block.
        bindVarIndexes.clear();
        discardBackfillNodesFrom(offset);
    }

    private void serializeBindVariable(final BoundExpression node) throws SqlException {
        if (predicateContext.isActive()) {
            final int memoizedIndex = bindVarIndexes.get(node);
            if (memoizedIndex != NOT_CACHED) {
                // A repeat occurrence of the same node - the ordering expansions re-traverse their
                // operands - reuses the slot the first one took. The type code rides with the
                // function rather than in a parallel list: it derives from the bind variable
                // service, which serialization never mutates, so the recorded slot reproduces
                // exactly the code the first occurrence emitted. Only serializeBindVariable writes
                // this memo, and it does so past the STRING early return below, so the slot always
                // holds a plain link function.
                final int memoizedTypeCode = bindVariableTypeCode(
                        ColumnType.tagOf(bindVarFunctions.getQuick(memoizedIndex).getType())
                );
                putOperand(VAR, memoizedTypeCode, memoizedIndex);
                // Stays per-occurrence. The widening marker is keyed by node too, so it answers the
                // same for every occurrence, but the SX_I64 belongs to the OPERAND that was just
                // pushed rather than to the slot, and the backend's value stack expects one per push.
                maybeEmitI64Widening(node, memoizedTypeCode);
                return;
            }

            final int columnType = bindVariableType(node.getPosition(), token(node));
            // Treat string bind variable to be of the symbol type
            if (columnType == ColumnType.STRING) {
                // We're going to backfill this variable later since we may
                // not have a symbol column index at this point
                long offset = memory.getAppendOffset();
                backfillNodes.put(offset, node);
                putOperand(UNDEFINED_CODE, UNDEFINED_CODE, 0);
                return;
            }

            final int columnTypeTag = ColumnType.tagOf(columnType);
            int typeCode = bindVariableTypeCode(columnTypeTag);
            if (typeCode == UNDEFINED_CODE) {
                throw SqlException.position(node.getPosition())
                        .put("unsupported bind variable type: ")
                        .put(ColumnType.nameOf(columnTypeTag));
            }

            bindVarFunctions.add(getBindVariableFunction(node.getPosition(), token(node)));
            int index = bindVarFunctions.size() - 1;
            bindVarIndexes.put(node, index);
            putOperand(VAR, typeCode, index);
            maybeEmitI64Widening(node, typeCode);
        } else {
            throw SqlException.position(node.getPosition())
                    .put("bind variable outside of predicate: ")
                    .put(token(node));
        }
    }

    private void serializeColumn(BoundExpression node, int position, final CharSequence token) throws SqlException {
        if (predicateContext.isActive()) {
            final int index = columnIndex(node);
            final int columnType = metadata.getColumnType(index);
            final int columnTypeTag = ColumnType.tagOf(columnType);
            int typeCode = columnTypeCode(columnTypeTag);
            if (typeCode == UNDEFINED_CODE) {
                throw SqlException.position(position)
                        .put("unsupported column type: ")
                        .put(ColumnType.nameOf(columnTypeTag));
            }

            if (bitEqualityNode != null) {
                // An operand of __double_key_eq, which isBitComparableColumnPair() admits for two FLOAT or two
                // DOUBLE columns only. Loading the column as an integer of its width hands its bits to EQ.
                assert typeCode == F4_TYPE || typeCode == F8_TYPE;
                putOperand(MEM, typeCode == F8_TYPE ? I8_TYPE : I4_TYPE, index);
                return;
            }

            // In the case of a top level boolean column, expand it to "boolean_column = true" expression.
            if (predicateContext.singleBooleanColumn && columnTypeTag == ColumnType.BOOLEAN) {
                // "true" constant
                putOperand(IMM, I1_TYPE, 1);
                // column
                putOperand(MEM, typeCode, index);
                // =
                putOperator(EQ);
                return;
            }
            putOperand(MEM, typeCode, index);
            maybeEmitI64Widening(node, typeCode);
        } else {
            throw SqlException.position(position)
                    .put("non-boolean column outside of predicate: ")
                    .put(token);
        }
    }

    private void serializeConstant(
            long offset,
            int position,
            final CharSequence token,
            boolean negated,
            boolean isWidenedToI64,
            boolean isNarrowKept,
            boolean isIntWidthNull
    ) throws SqlException {
        final int len = token.length();
        final int typeCode = predicateContext.localTypesObserver.constantTypeCode();
        if (typeCode == UNDEFINED_CODE) {
            throw SqlException.position(position).put("all constants expression: ").put(token);
        }

        if (SqlKeywords.isNullKeyword(token)) {
            // An IN pairing compares at its KEY's width, which the predicate-wide observer does not
            // report: it sees the narrowest column anywhere in the predicate. See
            // intWidthNullElements and i64WidenConstants.
            final int nullTypeCode;
            if (isIntWidthNull) {
                nullTypeCode = I4_TYPE;
            } else if (isWidenedToI64 && (typeCode == I1_TYPE || typeCode == I2_TYPE || typeCode == I4_TYPE)) {
                nullTypeCode = I8_TYPE;
            } else {
                nullTypeCode = typeCode;
            }
            serializeNull(offset, position, nullTypeCode, predicateContext.columnType);
            return;
        }

        if (predicateContext.columnType == ColumnType.SYMBOL) {
            serializeSymbolConstant(offset, position, token, negated);
            return;
        }

        if (Chars.isQuoted(token)) {
            if (ColumnType.isTimestamp(predicateContext.columnType) || predicateContext.columnType == ColumnType.DATE) {
                // The IR compares raw I8 values at the column's precision, so it takes only a
                // literal that precision represents exactly, read as every comparison reads text.
                final TimestampDriver driver = ComparedInstant.getDriver(predicateContext.columnType);
                final CharSequence literal = GenericLexer.unquote(token);
                final long value;
                try {
                    value = comparedInstant.ofText(driver, literal).getCeil(driver);
                    if (value != comparedInstant.getFloor(driver)) {
                        throw SqlException.position(position).put("unsupported mixed-precision timestamp constant: ").put(token);
                    }
                } catch (NumericException e) {
                    throw SqlException.invalidDate(token, position);
                }
                putOperand(offset, IMM, I8_TYPE, value);
                return;
            } else if (predicateContext.columnType == ColumnType.IPv4) {
                try {
                    final int ipv4 = Chars.equalsIgnoreCase("null", token, 1, len - 1)
                            ? Numbers.IPv4_NULL
                            : Numbers.parseIPv4_0(token, 1, len - 1);
                    putOperand(offset, IMM, I4_TYPE, ipv4);
                } catch (NumericException e) {
                    throw SqlException.position(position).put("invalid IPv4 constant: ").put(token);
                }
                return;
            } else if (len == 3) {
                if (predicateContext.columnType != ColumnType.CHAR) {
                    throw SqlException.position(position).put("char constant in non-char expression: ").put(token);
                }
                // this is 'x' - char
                putOperand(offset, IMM, I2_TYPE, (short) token.charAt(1));
                return;
            } else if (len == 2 + Uuid.UUID_LENGTH) {
                if (predicateContext.columnType != ColumnType.UUID) {
                    throw SqlException.position(position).put("uuid constant in non-uuid expression: ").put(token);
                }
                try {
                    // skip first and last char which are quotes
                    Uuid.checkDashesAndLength(token, 1, token.length() - 1);
                    putOperand(offset, IMM, I16_TYPE, Uuid.parseLo(token, 1), Uuid.parseHi(token, 1));
                } catch (NumericException e) {
                    throw SqlException.position(position).put("invalid uuid constant: ").put(token);
                }
                return;
            }
            throw SqlException.position(position).put("unsupported string constant: ").put(token);
        }

        if (SqlKeywords.isTrueKeyword(token)) {
            if (predicateContext.columnType != ColumnType.BOOLEAN) {
                throw SqlException.position(position).put("boolean constant in non-boolean expression: ").put(token);
            }
            putOperand(offset, IMM, I1_TYPE, 1);
            return;
        }

        if (SqlKeywords.isFalseKeyword(token)) {
            if (predicateContext.columnType != ColumnType.BOOLEAN) {
                throw SqlException.position(position).put("boolean constant in non-boolean expression: ").put(token);
            }
            putOperand(offset, IMM, I1_TYPE, 0);
            return;
        }

        if (len > 1 && token.charAt(0) == '#') {
            if (isGeoHash(predicateContext.columnType)) {
                ConstantFunction geoConstant = GeoHashUtil.parseGeoHashConstant(position, token, len);
                if (geoConstant != null) {
                    serializeGeoHash(offset, position, geoConstant, typeCode);
                    return;
                }
            } else {
                throw SqlException.position(position).put("geo hash constant in non-geo hash expression: ").put(token);
            }
        }

        if (!isNumeric(predicateContext.columnType) && !ColumnType.isTimestamp(predicateContext.columnType)) {
            throw SqlException.position(position).put("numeric constant in non-numeric expression: ").put(token);
        }
        if (predicateContext.localTypesObserver.hasMixedSizes()) {
            serializeUntypedNumber(offset, position, token, negated, isWidenedToI64, isNarrowKept);
        } else {
            // isWidenedToI64 covers a plain out-of-INT-range constant compared against a narrow-int
            // leaf: the observer typed it down to I4, so serializeNumber would emit a lossy float on
            // overflow. markNarrowConstCmpWidenNode tags both sides to widen to i64.
            int numberTypeCode = typeCode;
            if (isNarrowKept && (typeCode == I8_TYPE || typeCode == F8_TYPE)) {
                // A narrow arithmetic operand: keep the constant's own INT width so int32_* wraps
                // and carries INT_NULL exactly as AddInt / SubInt / MulInt / DivInt do, however
                // wide the rest of the predicate is. markWidthSemanticsOperand records a constant
                // here only when its PARENT arithmetic node is I1/I2/I4-typed, and a node is that
                // only when every leaf under it is a narrow integer - so there is no float
                // arithmetic for an I4 immediate to turn into an integer operation. The promotion
                // IntFunction#getDouble performs is on the node's RESULT, which the backend still
                // applies at the comparison through cvt_itod / int32_to_double.
                //
                // The F8 arm is what a DOUBLE column needs. Without it the constant fell through
                // to serializeNumber's I8 case and the chain ran through int64_*, so
                // `d64 > (0 - 2_147_483_647 - 1)` computed -2_147_483_648 as an ordinary 64-bit number
                // and matched every row - where the Java filter folds the same chain through
                // SubInt#getInt onto Numbers.INT_NULL and IntConstant#getDouble reads it as NaN,
                // so it matches none. Only a chain the width-aware fold leaves alone reaches this:
                // descend() collapses one whose LONG-width value overflows INT into a wrapped I4
                // immediate, and that observation makes the predicate mixed-size. An F4
                // observation needs no arm - serializeNumber's I4/F4 case parses an integer token
                // to an I4 immediate already - and serializeUntypedNumber, the hasMixedSizes()
                // path above, has always honoured isNarrowKept whatever the observation was.
                numberTypeCode = I4_TYPE;
            } else if (isWidenedToI64
                    && (numberTypeCode == I1_TYPE || numberTypeCode == I2_TYPE || numberTypeCode == I4_TYPE)) {
                numberTypeCode = I8_TYPE;
            } else if (isWidenedToI64
                    && (numberTypeCode == F4_TYPE || numberTypeCode == F8_TYPE)
                    && longConstantTypeCode(token) == I8_TYPE) {
                // A FLOAT/DOUBLE column co-present with a narrow-int leaf types this
                // out-of-INT-range integer constant down to F4/F8 (both 4 bytes as INT, so
                // hasMixedSizes() is false), but a marker flagged it to widen: the Java filter
                // reads it at long width - as an operand of a genuinely 64-bit arithmetic node, or
                // as a direct comparison operand (markNarrowConstCmpWidenPair, getLong). Emitting a
                // lossy 32-bit float here would make the JIT do a float multiply/compare and drop
                // rows the Java filter keeps. Emit a full I8 IMM instead. Flagging forces scalar
                // mode, where the scalar convert() widens the narrow operand to i64 and
                // int32*int64 stays exact.
                numberTypeCode = I8_TYPE;
            } else if (isWidenedToI64 && numberTypeCode == F4_TYPE) {
                // A constant with no exact 32-bit float that a comparison puts against a FLOAT leaf
                // (markFloatCmpConst marks every operator, ordering and equality alike). The F4 arm
                // below would round it to the nearest float - which the Java filter never does,
                // since a FLOAT column always compares at double width - so the two paths would
                // select different rows, and '=' would even match a row holding a different value.
                // Route it through the 64-bit arm, which emits an exact I8 IMM for an integer
                // literal (above 2^24 a float cannot hold one) and a full F8 double otherwise.
                // The four-lane AVX2 convert() promotes the float leaf to double for both
                // (f32, i64) and (f32, f64), so both filters run the same tolerance-aware
                // double comparison.
                numberTypeCode = F8_TYPE;
            }
            serializeNumber(offset, position, token, numberTypeCode, negated);
        }
    }

    private void serializeConstantStub(final BoundExpression node) throws SqlException {
        if (predicateContext.isActive()) {
            long offset = memory.getAppendOffset();
            backfillNodes.put(offset, node);
            putOperand(UNDEFINED_CODE, UNDEFINED_CODE, 0);
        } else {
            throw SqlException.position(node.getPosition())
                    .put("constant outside of predicate: ")
                    .put(token(node));
        }
    }

    private void serializeGeoHash(long offset, int position, final ConstantFunction geoHashConstant, int typeCode) throws SqlException {
        try {
            switch (typeCode) {
                case I1_TYPE:
                    putOperand(offset, IMM, typeCode, geoHashConstant.getGeoByte(null));
                    break;
                case I2_TYPE:
                    putOperand(offset, IMM, typeCode, geoHashConstant.getGeoShort(null));
                    break;
                case I4_TYPE:
                    putOperand(offset, IMM, typeCode, geoHashConstant.getGeoInt(null));
                    break;
                case I8_TYPE:
                    putOperand(offset, IMM, typeCode, geoHashConstant.getGeoLong(null));
                    break;
                default:
                    throw SqlException.position(position).put("unexpected type code for geo hash: ").put(typeCode);
            }
        } catch (UnsupportedOperationException e) {
            throw SqlException.position(position).put("unexpected type for geo hash: ").put(typeCode);
        }
    }

    private void serializeIn() throws SqlException {
        predicateContext.currentInSerialization = true;

        // A multi-value IN list keeps its operands as [elements..., key]; the single-value form
        // keeps its key / element in lhs / rhs (args empty). The key is read once per row at one
        // width - the Java InLong path reads it through getLong(), which for a narrow key is an
        // exact sign extension - so the only classification left is for a NULL element against a
        // BYTE / SHORT key, whose pairing can never match. See neverMatchingInPairingWidth.
        final BoundExpression inKey = argCount(predicateContext.inOperationNode) > 0 ? inKey(predicateContext.inOperationNode) : lhs(predicateContext.inOperationNode);
        final boolean isWidthSensitiveKey = isWidthSensitiveInKey(inKey);

        if (argCount(predicateContext.inOperationNode) > executionContext.getCairoEngine().getConfiguration().getSqlJitMaxInListSizeThreshold()) {
            throw SqlException.$(argAt(predicateContext.inOperationNode, 0).getPosition(), "exceeded JIT IN list threshold [threshold=")
                    .put(executionContext.getCairoEngine().getConfiguration().getSqlJitMaxInListSizeThreshold())
                    .put(", actual=").put(argCount(predicateContext.inOperationNode)).put(']');
        }

        // Short-circuit mode: only use when IN() is the root of the predicate (top-level) AND
        // we're in an AND chain. For OR chains, the l_next_row label skips row storage which is
        // wrong when IN() matches (we want to store the row). For nested IN() we must also fall
        // back to boolean ORs because AND_SC(0) would incorrectly skip the row.
        final boolean isTopLevelIn = predicateContext.inOperationNode == predicateContext.rootNode;
        if (predicateContext.shortCircuitMode == PredicateContext.SC_AND && isTopLevelIn) {
            if (argCount(predicateContext.inOperationNode) < 3) {
                // Single value: short-circuit, unrolled version of the below loop
                // Two values: short-circuit, unrolled version of the below loop
                final int scNeverMatchingWidth = neverMatchingInPairingWidth(rhs(predicateContext.inOperationNode), inKey, isWidthSensitiveKey);
                if (scNeverMatchingWidth != UNDEFINED_CODE) {
                    putNeverMatchingInPairing(scNeverMatchingWidth);
                } else {
                    traverse(rhs(predicateContext.inOperationNode), irEmitter);
                    traverse(lhs(predicateContext.inOperationNode), irEmitter);
                    putOperator(EQ);
                }
                putOperatorWithLabel(AND_SC, 0); // if false, jump to next_row
            } else {
                // Multiple values: BEGIN_SC(2), [EQ, OR_SC(2)]*, EQ, AND_SC(0), END_SC(2)
                // Label 0 = next_row (skip this row) - reserved by backend
                // Label 1 = store_row (accept row) - reserved by backend
                // Label 2 = success (at least one IN match)
                putOperatorWithLabel(BEGIN_SC, 2); // create success label
                for (int i = 0, n = argCount(predicateContext.inOperationNode) - 1; i < n; i++) {
                    final int neverMatchingWidth = neverMatchingInPairingWidth(argAt(predicateContext.inOperationNode, i), inKey, isWidthSensitiveKey);
                    if (neverMatchingWidth != UNDEFINED_CODE) {
                        putNeverMatchingInPairing(neverMatchingWidth);
                    } else {
                        traverse(argAt(predicateContext.inOperationNode, i), irEmitter);
                        traverse(inKey(predicateContext.inOperationNode), irEmitter);
                        putOperator(EQ);
                    }
                    if (i < n - 1) {
                        putOperatorWithLabel(OR_SC, 2); // if true, jump to success
                    } else {
                        putOperatorWithLabel(AND_SC, 0); // if false, jump to next_row
                        putOperatorWithLabel(END_SC, 2); // bind success label
                    }
                }
            }
            // Mark that this predicate handled its own short-circuit exit
            // so the parent AND chain doesn't emit another AND_SC
            predicateContext.handledShortCircuitExit = true;
            return;
        }

        // Non-short-circuit mode: use traditional boolean ORs
        if (argCount(predicateContext.inOperationNode) < 3) {
            final int singleNeverMatchingWidth = neverMatchingInPairingWidth(rhs(predicateContext.inOperationNode), inKey, isWidthSensitiveKey);
            if (singleNeverMatchingWidth != UNDEFINED_CODE) {
                putNeverMatchingInPairing(singleNeverMatchingWidth);
            } else {
                traverse(rhs(predicateContext.inOperationNode), irEmitter);
                traverse(lhs(predicateContext.inOperationNode), irEmitter);
                putOperator(EQ);
            }
        }

        int orCount = -1;
        for (int i = 0, n = argCount(predicateContext.inOperationNode) - 1; i < n; i++) {
            final int neverMatchingWidth = neverMatchingInPairingWidth(argAt(predicateContext.inOperationNode, i), inKey, isWidthSensitiveKey);
            if (neverMatchingWidth != UNDEFINED_CODE) {
                putNeverMatchingInPairing(neverMatchingWidth);
            } else {
                traverse(argAt(predicateContext.inOperationNode, i), irEmitter);
                traverse(inKey(predicateContext.inOperationNode), irEmitter);
                putOperator(EQ);
            }
            orCount++;
        }

        for (int i = 0; i < orCount; i++) {
            putOperator(OR);
        }
    }

    /**
     * Serializes an IN over an interval expression that holds a date variable, such as {@code tm IN '$today'}. The Java
     * filter resolves $now, $today and the like each time the cursor opens, so a cached plan keeps up with the clock,
     * and immediates would freeze the bounds of the moment the filter compiled. The range checks read their bounds from
     * bind variable slots instead, and {@link CompiledFilterTickBounds} fills them on every cursor open.
     * <p>
     * The IR has a fixed shape, while the interval count moves with the clock: '$today#workday' holds no interval at
     * weekends. So the IR holds as many range checks as {@link CompiledTickExpression#getMaxIntervalCount(int)} proves
     * the expression can yield, and the holder pads the unused ones with an interval that matches no row. An expression
     * without such a bound, or with more intervals than the IN list threshold, goes to the Java filter: every check
     * costs a comparison per row whether its interval is live or padding.
     */
    private void serializeInDateVariableRange(int position, CompiledTickExpression compiledExpr, int timestampType, boolean isDate) throws SqlException {
        // The compiled expression the Java filter evaluates, which the JIT factories run on frames with column tops, so
        // both see the same intervals.
        final int threshold = executionContext.getCairoEngine().getConfiguration().getSqlJitMaxInListSizeThreshold();
        final int maxIntervalCount = compiledExpr.getMaxIntervalCount(threshold);
        if (maxIntervalCount < 1) {
            throw SqlException.position(position)
                    .put("date variable interval has no bound within the JIT IN list threshold [threshold=")
                    .put(threshold).put("]: ").put(quoted(compiledExpr.getExpression()));
        }
        final CompiledFilterTickBounds bounds = new CompiledFilterTickBounds(compiledExpr, timestampType, maxIntervalCount, isDate);
        final BoundExpression lhs = lhs(predicateContext.inOperationNode);
        // The operand order of the constant intervals in serializeInTimestampRange(). No lo == hi shortcut: whether an
        // interval is a point is only known at run time.
        for (int i = 0; i < maxIntervalCount; i++) {
            bindVarFunctions.add(new CompiledFilterTickBoundBindVariable(bounds, 2 * i));
            putOperand(VAR, I8_TYPE, bindVarFunctions.size() - 1);
            traverse(lhs, irEmitter);
            putOperator(GE);
            bindVarFunctions.add(new CompiledFilterTickBoundBindVariable(bounds, 2 * i + 1));
            putOperand(VAR, I8_TYPE, bindVarFunctions.size() - 1);
            traverse(lhs, irEmitter);
            putOperator(LE);
            putOperator(AND);
        }
        for (int i = 1; i < maxIntervalCount; i++) {
            putOperator(OR);
        }
    }

    /**
     * Serializes an IN over the intervals the binder parsed as range checks, at most {@code maxIntervalCount} of them.
     * A DATE key compares in milliseconds what InTimestampTimestampFunctionFactory compares in microseconds.
     */
    private void serializeInTimestampRange(int position, IntervalSearch search, int maxIntervalCount) throws SqlException {
        predicateContext.currentInSerialization = true;

        final boolean isDate = ColumnType.tagOf(predicateContext.columnType) == ColumnType.DATE;
        final CompiledTickExpression compiledExpr = search.getCompiledExpr();
        if (compiledExpr != null) {
            serializeInDateVariableRange(position, compiledExpr, search.getTimestampType(), isDate);
            return;
        }

        // The binder folds an IN over no instant to false, so the search holds at least one interval.
        final LongList intervals = search.getIntervals();
        final int intervalCount = intervals.size() / 2;
        if (intervalCount > maxIntervalCount) {
            throw SqlException.$(position, "exceeded JIT IN list threshold [threshold=")
                    .put(maxIntervalCount)
                    .put(", intervals=").put(intervalCount).put(']');
        }

        final BoundExpression lhs = lhs(predicateContext.inOperationNode);
        int orCount = -1;
        for (int i = 0, n = intervals.size(); i < n; i += 2) {
            long lo = IntervalUtils.decodeIntervalLo(intervals, i);
            long hi = IntervalUtils.decodeIntervalHi(intervals, i);
            if (isDate) {
                // The Java filter matches a DATE d when d * 1000 lies in [lo, hi]. In milliseconds, that is d in
                // [ceil(lo / 1000), floor(hi / 1000)], which is empty when the interval holds no whole millisecond.
                // NULL stays NULL: DATE and TIMESTAMP share the sentinel.
                lo = MillisTimestampDriver.INSTANCE.ceilFrom(lo, search.getTimestampType());
                hi = MillisTimestampDriver.INSTANCE.floorFrom(hi, search.getTimestampType());
            }
            if (lo == hi) {
                // A point, e.g. a literal at full precision: one comparison instead of two.
                putOperand(IMM, I8_TYPE, lo);
                traverse(lhs, irEmitter);
                putOperator(EQ);
            } else {
                putOperand(IMM, I8_TYPE, lo);
                traverse(lhs, irEmitter);
                putOperator(GE);
                putOperand(IMM, I8_TYPE, hi);
                traverse(lhs, irEmitter);
                putOperator(LE);
                putOperator(AND);
            }
            orCount++;
        }

        for (int i = 0; i < orCount; i++) {
            putOperator(OR);
        }
    }

    private void serializeNull(long offset, int position, int typeCode, int columnType) throws SqlException {
        switch (typeCode) {
            case I1_TYPE:
                if (!isGeoHash(columnType)) {
                    throw SqlException.position(position).put("byte type is not nullable");
                }
                putOperand(offset, IMM, typeCode, GeoHashes.BYTE_NULL);
                break;
            case I2_TYPE:
                if (!isGeoHash(columnType)) {
                    throw SqlException.position(position).put("short type is not nullable");
                }
                putOperand(offset, IMM, typeCode, GeoHashes.SHORT_NULL);
                break;
            case I4_TYPE:
                switch (ColumnType.tagOf(columnType)) {
                    case ColumnType.GEOBYTE:
                    case ColumnType.GEOSHORT:
                    case ColumnType.GEOINT:
                    case ColumnType.GEOLONG:
                    case ColumnType.GEOHASH:
                        putOperand(offset, IMM, typeCode, GeoHashes.INT_NULL);
                        break;
                    case ColumnType.IPv4:
                        putOperand(offset, IMM, typeCode, Numbers.IPv4_NULL);
                        break;
                    default:
                        putOperand(offset, IMM, typeCode, Numbers.INT_NULL);
                        break;
                }
                break;
            case I8_TYPE:
                putOperand(offset, IMM, typeCode, isGeoHash(columnType) ? GeoHashes.NULL : Numbers.LONG_NULL);
                break;
            case F4_TYPE:
                putDoubleOperand(offset, typeCode, Float.NaN);
                break;
            case F8_TYPE:
                putDoubleOperand(offset, typeCode, Double.NaN);
                break;
            case I16_TYPE:
                putOperand(offset, IMM, typeCode, Numbers.LONG_NULL, Numbers.LONG_NULL);
                break;
            case STRING_HEADER_TYPE:
            case BINARY_HEADER_TYPE:
                // STRING and BINARY share the I8 sentinel because every backend hands the header
                // length back as a 64-bit value: avx2::read_mem_varsize packs four i64 lanes, and
                // the scalar x86/aarch64 twin sign-extends the four-byte STRING header into a
                // 64-bit register. An I4 sentinel here would leave the STRING comparison a mixed
                // (i64, i32) pairing, and avx2::convert() would then harmonise it with an sx_i64
                // the four-lane loop re-runs on every iteration for a value that never changes.
                putOperand(offset, IMM, I8_TYPE, TableUtils.NULL_LEN);
                break;
            case VARCHAR_HEADER_TYPE: // varchar headers are stored in aux vector
                putOperand(offset, IMM, I8_TYPE, VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL);
                break;
            default:
                throw SqlException.position(position).put("unexpected null type: ").put(typeCode);
        }
    }

    private void serializeNumber(
            long offset,
            int position,
            final CharSequence token,
            int typeCode,
            boolean negated
    ) throws SqlException {
        long sign = negated ? -1 : 1;
        try {
            switch (typeCode) {
                case I1_TYPE: {
                    // Range-check before narrowing; an out-of-range int literal would
                    // silently fold to the column's low byte and admit rows that the
                    // scalar Java filter (which widens column to int) correctly rejects.
                    // Throwing SqlException here makes SqlCodeGenerator fall back to
                    // the Java filter, which evaluates the comparison at int width.
                    final long bImm = sign * Numbers.parseInt(token);
                    if (bImm < Byte.MIN_VALUE || bImm > Byte.MAX_VALUE) {
                        throw SqlException.position(position)
                                .put("byte literal out of range: ").put(token);
                    }
                    putOperand(offset, IMM, I1_TYPE, bImm);
                    break;
                }
                case I2_TYPE: {
                    final long sImm = sign * Numbers.parseInt(token);
                    if (sImm < Short.MIN_VALUE || sImm > Short.MAX_VALUE) {
                        throw SqlException.position(position)
                                .put("short literal out of range: ").put(token);
                    }
                    putOperand(offset, IMM, I2_TYPE, sImm);
                    break;
                }
                case I4_TYPE:
                case F4_TYPE:
                    try {
                        final int i = Numbers.parseInt(token);
                        putOperand(offset, IMM, I4_TYPE, sign * i);
                    } catch (NumericException e) {
                        final float fi = Numbers.parseFloat(token);
                        putDoubleOperand(offset, F4_TYPE, sign * fi);
                    }
                    break;
                case I8_TYPE:
                case F8_TYPE:
                    try {
                        final long l = Numbers.parseLong(token);
                        putOperand(offset, IMM, I8_TYPE, sign * l);
                    } catch (NumericException notLong) {
                        try {
                            final double dl = Numbers.parseDouble(token);
                            putDoubleOperand(offset, F8_TYPE, sign * dl);
                        } catch (NumericException notDouble) {
                            // An f-suffixed literal (16777216.0f), which parseDouble rejects. The
                            // Java filter reads it as a FLOAT constant and widens it through
                            // FloatConstant#getDouble, so the exact double of the float it names is
                            // the bound both paths compare against. Without this the widening
                            // analysis would ask for a 64-bit immediate the arm could not produce,
                            // and the JIT would decline a filter it can compile correctly.
                            final float fl = Numbers.parseFloat(token);
                            putDoubleOperand(offset, F8_TYPE, sign * (double) fl);
                        }
                    }
                    break;
                default:
                    throw SqlException.position(position)
                            .put("unexpected non-numeric constant: ").put(token)
                            .put(", expected type: ").put(typeCode);
            }
        } catch (NumericException e) {
            throw SqlException.position(position)
                    .put("could not parse constant: ").put(token)
                    .put(", expected type: ").put(typeCode);
        }
    }

    private void serializeCharOrdering(BoundExpression node, int opcode) throws SqlException {
        BoundExpression left = lhs(node);
        BoundExpression right = rhs(node);
        if (opcode == GT || opcode == GE) {
            BoundExpression swap = left;
            left = right;
            right = swap;
        }

        rewindOrderingOperands(node);

        // Against a literal the serializer knows one operand's sign at compile time, and the
        // unsigned-order expansion below collapses to one sign test of the other operand and one
        // comparison against the literal. A column, bind variable or arithmetic operand has no
        // compile-time sign and takes the general expansion, as does the NULL literal.
        final boolean isNonStrict = opcode == LE || opcode == GE;
        final char leftLiteral = charOrderingLiteral(left);
        final char rightLiteral = charOrderingLiteral(right);
        if (rightLiteral != Numbers.CHAR_NULL && leftLiteral == Numbers.CHAR_NULL) {
            serializeCharOrderingBelowLiteral(left, right, (short) rightLiteral < 0, isNonStrict);
            return;
        }
        if (leftLiteral != Numbers.CHAR_NULL && rightLiteral == Numbers.CHAR_NULL) {
            serializeCharOrderingAboveLiteral(right, left, (short) leftLiteral < 0, isNonStrict);
            return;
        }

        // Neither operand may be CHAR_NULL (zero).
        serializeCharSignTest(left, NE);
        serializeCharSignTest(right, NE);
        putOperator(AND);

        // A non-negative signed i16 precedes a negative signed i16 in the
        // unsigned char order.
        serializeCharSignTest(left, GE);
        serializeCharSignTest(right, LT);
        putOperator(AND);

        // Otherwise the operands share a sign and signed ordering is valid.
        serializeCharSignTest(left, LT);
        serializeCharSignTest(right, LT);
        putOperator(EQ);
        traverse(right, irEmitter);
        traverse(left, irEmitter);
        putOperator(opcode == LE || opcode == GE ? LE : LT);
        putOperator(AND);
        putOperator(OR);

        putOperator(AND);
    }

    /**
     * {@code operand > literal} (or {@code >=}) in the unsigned CHAR order, against a non-NULL
     * literal. The mirror of {@link #serializeCharOrderingBelowLiteral}: above a positive literal
     * means above it OR negative, above a negative literal means negative AND above it. CHAR_NULL
     * is neither negative nor above a non-NULL literal of either sign, so NULL rows drop out of
     * both shapes without a term of their own.
     */
    private void serializeCharOrderingAboveLiteral(
            BoundExpression operand,
            BoundExpression literal,
            boolean isLiteralNegative,
            boolean isNonStrict
    ) throws SqlException {
        serializeCharSignTest(operand, LT);
        serializeLiteralCompare(operand, literal, isNonStrict ? GE : GT);
        putOperator(isLiteralNegative ? AND : OR);
    }

    /**
     * {@code operand < literal} (or {@code <=}) in the unsigned CHAR order, against a non-NULL
     * literal. A signed i16 lane reads U+0001..U+7FFF as positive and U+8000..U+FFFF as negative,
     * and every negative lane sorts above every positive one in the unsigned order, so the
     * literal's sign - known at compile time - picks the whole shape: below a positive literal
     * means positive AND below it, below a negative literal means positive OR below it (which
     * only a negative lane can be). CHAR_NULL is neither positive nor below a literal of either
     * sign, so NULL rows drop out of both shapes without a term of their own. Native i16
     * comparisons check no null sentinel, so the sign test reads the lane as is.
     */
    private void serializeCharOrderingBelowLiteral(
            BoundExpression operand,
            BoundExpression literal,
            boolean isLiteralNegative,
            boolean isNonStrict
    ) throws SqlException {
        serializeCharSignTest(operand, GT);
        serializeLiteralCompare(operand, literal, isNonStrict ? LE : LT);
        putOperator(isLiteralNegative ? OR : AND);
    }

    private void serializeCharSignTest(BoundExpression operand, int opcode) throws SqlException {
        putOperand(IMM, I2_TYPE, Numbers.CHAR_NULL);
        traverse(operand, irEmitter);
        putOperator(opcode);
    }

    private void serializeIPv4MinTest(BoundExpression operand) throws SqlException {
        // The valid IPv4 value 128.0.0.0 is INT_MIN, which the native i32 order comparisons treat
        // as the INT null sentinel; EQ compares the raw lane.
        putOperand(IMM, I4_TYPE, Integer.MIN_VALUE);
        traverse(operand, irEmitter);
        putOperator(EQ);
    }

    private void serializeIPv4NegativeTest(BoundExpression operand) throws SqlException {
        putOperand(IMM, I4_TYPE, Numbers.IPv4_NULL);
        traverse(operand, irEmitter);
        putOperator(LT);

        // Native i32 order comparisons treat INT_MIN as the INT null sentinel,
        // but it represents the valid IPv4 value 128.0.0.0.
        putOperand(IMM, I4_TYPE, Integer.MIN_VALUE);
        traverse(operand, irEmitter);
        putOperator(EQ);
        putOperator(OR);
    }

    private void serializeIPv4Ordering(BoundExpression node, int opcode) throws SqlException {
        BoundExpression left = lhs(node);
        BoundExpression right = rhs(node);
        if (opcode == GT || opcode == GE) {
            BoundExpression swap = left;
            left = right;
            right = swap;
        }

        rewindOrderingOperands(node);

        // Against a literal the serializer knows one operand's sign class at compile time, and the
        // unsigned-order expansion below collapses to the few terms that class calls for. A column,
        // bind variable or arithmetic operand has no compile-time sign and takes the general
        // expansion, as does the NULL literal.
        final boolean isNonStrict = opcode == LE || opcode == GE;
        final int leftLiteral = ipv4OrderingLiteral(left);
        final int rightLiteral = ipv4OrderingLiteral(right);
        if (rightLiteral != Numbers.IPv4_NULL && leftLiteral == Numbers.IPv4_NULL) {
            serializeIPv4OrderingBelowLiteral(left, right, rightLiteral, isNonStrict);
            return;
        }
        if (leftLiteral != Numbers.IPv4_NULL && rightLiteral == Numbers.IPv4_NULL) {
            serializeIPv4OrderingAboveLiteral(right, left, leftLiteral, isNonStrict);
            return;
        }

        // Strict ordering excludes either-null rows.
        serializeIPv4ZeroTest(left, NE);
        serializeIPv4ZeroTest(right, NE);
        putOperator(AND);

        // Signed and unsigned less-than differ exactly when operand signs
        // differ. NE acts as XOR for the boolean comparison results.
        serializeIPv4SignedLess(left, right);
        serializeIPv4NegativeTest(left);
        serializeIPv4NegativeTest(right);
        putOperator(NE);
        putOperator(NE);

        putOperator(AND);

        // Numbers.lessThanIPv4() admits equality for non-strict ordering,
        // including the case where both operands are IPv4 NULL.
        if (opcode == LE || opcode == GE) {
            traverse(right, irEmitter);
            traverse(left, irEmitter);
            putOperator(EQ);
            putOperator(OR);
        }
    }

    /**
     * {@code operand > literal} (or {@code >=}) in the unsigned IPv4 order, against a non-NULL
     * literal. The mirror of {@link #serializeIPv4OrderingBelowLiteral}:
     * <ul>
     * <li>literal below 128.0.0.0: above it, OR negative (either INT_MIN or a negative lane);</li>
     * <li>literal 128.0.0.0: a negative lane other than INT_MIN, which is what native {@code < 0}
     * answers; non-strict adds INT_MIN itself;</li>
     * <li>literal above 128.0.0.0: negative AND above it, where native GT / GE already read INT_MIN
     * as false.</li>
     * </ul>
     */
    private void serializeIPv4OrderingAboveLiteral(
            BoundExpression operand,
            BoundExpression literal,
            int literalValue,
            boolean isNonStrict
    ) throws SqlException {
        if (literalValue > 0) {
            serializeLiteralCompare(operand, literal, isNonStrict ? GE : GT);
            serializeIPv4NegativeTest(operand);
            putOperator(OR);
        } else if (literalValue == Integer.MIN_VALUE) {
            serializeIPv4ZeroTest(operand, LT);
            if (isNonStrict) {
                serializeIPv4MinTest(operand);
                putOperator(OR);
            }
        } else {
            serializeIPv4ZeroTest(operand, LT);
            serializeLiteralCompare(operand, literal, isNonStrict ? GE : GT);
            putOperator(AND);
        }
    }

    /**
     * {@code operand < literal} (or {@code <=}) in the unsigned IPv4 order, against a non-NULL
     * literal. A signed i32 lane reads 0.0.0.1..127.255.255.255 as positive and
     * 128.0.0.0..255.255.255.255 as negative, with 128.0.0.0 being INT_MIN - the value the native
     * i32 order comparisons treat as the INT null sentinel, so {@code > 0} and {@code < 0} both read
     * it as false and an {@code = INT_MIN} term names it. The literal's class, known at compile
     * time, picks the shape:
     * <ul>
     * <li>literal below 128.0.0.0: positive AND below it;</li>
     * <li>literal 128.0.0.0: positive; non-strict adds INT_MIN itself;</li>
     * <li>literal above 128.0.0.0: positive, OR INT_MIN, OR below it (which only a negative lane
     * can be).</li>
     * </ul>
     * IPv4 NULL is zero: neither positive, nor negative, nor INT_MIN, nor below a non-NULL literal
     * that is itself negative, so NULL rows drop out of every shape without a term of their own.
     */
    private void serializeIPv4OrderingBelowLiteral(
            BoundExpression operand,
            BoundExpression literal,
            int literalValue,
            boolean isNonStrict
    ) throws SqlException {
        serializeIPv4ZeroTest(operand, GT);
        if (literalValue > 0) {
            serializeLiteralCompare(operand, literal, isNonStrict ? LE : LT);
            putOperator(AND);
        } else if (literalValue == Integer.MIN_VALUE) {
            if (isNonStrict) {
                serializeIPv4MinTest(operand);
                putOperator(OR);
            }
        } else {
            serializeIPv4MinTest(operand);
            putOperator(OR);
            serializeLiteralCompare(operand, literal, isNonStrict ? LE : LT);
            putOperator(OR);
        }
    }

    private void serializeIPv4SignedLess(BoundExpression left, BoundExpression right) throws SqlException {
        // Repair the native null-check mask for the valid INT_MIN IPv4 value.
        putOperand(IMM, I4_TYPE, Integer.MIN_VALUE);
        traverse(left, irEmitter);
        putOperator(EQ);
        putOperand(IMM, I4_TYPE, Integer.MIN_VALUE);
        traverse(right, irEmitter);
        putOperator(NE);
        putOperator(AND);

        traverse(right, irEmitter);
        traverse(left, irEmitter);
        putOperator(LT);
        putOperator(OR);
    }

    private void serializeIPv4ZeroTest(BoundExpression operand, int opcode) throws SqlException {
        putOperand(IMM, I4_TYPE, Numbers.IPv4_NULL);
        traverse(operand, irEmitter);
        putOperator(opcode);
    }

    private void serializeLiteralCompare(BoundExpression operand, BoundExpression literal, int opcode) throws SqlException {
        // Emits `operand <opcode> literal`. The backends pop the left operand first, so the
        // last-pushed value is the left operand: the literal (right operand) goes in first and
        // the operand goes in last, the way the general expansions order theirs.
        traverse(literal, irEmitter);
        traverse(operand, irEmitter);
        putOperator(opcode);
    }

    private void serializeOperator(BoundExpression node, int argCount, int type) throws SqlException {
        final int position = node.getPosition();
        final CharSequence token = operator(node);
        if (SqlKeywords.isInKeyword(token)) {
            if (type == FUNCTION) {
                serializeIn();
                return;
            }
            final FunctionExpression call = (FunctionExpression) node;
            if (isEmptyIntervalIn(call)) {
                predicateContext.currentInSerialization = true;
                predicateContext.localTypesObserver.observe(I8_TYPE);
                predicateContext.globalTypesObserver.observe(I8_TYPE);
                putNeverMatchingInPairing(I8_TYPE);
                return;
            }
            if (isInTimestampPredicate()) {
                final IntervalSearch search = intervalSearch(call);
                if (search != null) {
                    // The range checks grow with the interval count while the Java filter's binary search barely does,
                    // so the IN list threshold caps the interval count of the parenthesised form, as it caps the
                    // element count of a list, and of a DATE key, which ran on the Java filter before. The
                    // unparenthesised form over a TIMESTAMP or TIMESTAMP_NS key has always compiled any interval count.
                    final int maxIntervalCount = call.isSetOperation() && ColumnType.tagOf(predicateContext.columnType) != ColumnType.DATE
                            ? Integer.MAX_VALUE : executionContext.getCairoEngine().getConfiguration().getSqlJitMaxInListSizeThreshold();
                    serializeInTimestampRange(position, search, maxIntervalCount);
                    return;
                }
                if (isNullConstant(rhs(node))) {
                    // ts IN NULL: the Java filter reads NULL as a point.
                    predicateContext.currentInSerialization = true;
                    putOperand(IMM, I8_TYPE, Numbers.LONG_NULL);
                    traverse(lhs(node), irEmitter);
                    putOperator(EQ);
                    return;
                }
            }
        }
        if (SqlKeywords.isNotKeyword(token)) {
            putNot();
            return;
        }
        if (SqlKeywords.isAndKeyword(token)) {
            for (int i = 1; i < argCount; i++) {
                putOperator(AND);
            }
            return;
        }
        if (SqlKeywords.isOrKeyword(token)) {
            putOperator(OR);
            return;
        }
        if (Chars.equals(token, "=")) {
            putOperator(EQ);
            return;
        }
        if (Chars.equals(token, EqDoubleKeyFunctionFactory.NAME)) {
            putOperator(EQ);
            bitEqualityNode = null;
            return;
        }
        if (Chars.equals(token, "<>") || Chars.equals(token, "!=")) {
            putOperator(NE);
            return;
        }
        if (Chars.equals(token, "<")) {
            if (ColumnType.tagOf(predicateContext.columnType) == ColumnType.CHAR) {
                serializeCharOrdering(node, LT);
                return;
            }
            if (ColumnType.tagOf(predicateContext.columnType) == ColumnType.IPv4) {
                serializeIPv4Ordering(node, LT);
                return;
            }
            rejectOrderingComparison(token, position);
            putOperator(LT);
            return;
        }
        if (Chars.equals(token, "<=")) {
            if (ColumnType.tagOf(predicateContext.columnType) == ColumnType.CHAR) {
                serializeCharOrdering(node, LE);
                return;
            }
            if (ColumnType.tagOf(predicateContext.columnType) == ColumnType.IPv4) {
                serializeIPv4Ordering(node, LE);
                return;
            }
            rejectOrderingComparison(token, position);
            putOperator(LE);
            return;
        }
        if (Chars.equals(token, ">")) {
            if (ColumnType.tagOf(predicateContext.columnType) == ColumnType.CHAR) {
                serializeCharOrdering(node, GT);
                return;
            }
            if (ColumnType.tagOf(predicateContext.columnType) == ColumnType.IPv4) {
                serializeIPv4Ordering(node, GT);
                return;
            }
            rejectOrderingComparison(token, position);
            putOperator(GT);
            return;
        }
        if (Chars.equals(token, ">=")) {
            if (ColumnType.tagOf(predicateContext.columnType) == ColumnType.CHAR) {
                serializeCharOrdering(node, GE);
                return;
            }
            if (ColumnType.tagOf(predicateContext.columnType) == ColumnType.IPv4) {
                serializeIPv4Ordering(node, GE);
                return;
            }
            rejectOrderingComparison(token, position);
            putOperator(GE);
            return;
        }
        if (Chars.equals(token, "+")) {
            putOperator(ADD);
            return;
        }
        if (Chars.equals(token, "-")) {
            putOperator(argCount == 2 ? SUB : NEG);
            return;
        }
        if (Chars.equals(token, "*")) {
            putOperator(MUL);
            return;
        }
        if (Chars.equals(token, "/")) {
            putOperator(DIV);
            return;
        }
        throw SqlException.position(position).put("invalid operator: ").put(token);
    }

    /**
     * Serializes predicates in priority order with short-circuit ANDs for high-priority ones.
     * Must be used only in scalar compilation mode.
     */
    private int serializePredicatesAndSc(
            @NotNull ObjList<BoundExpression> predicates,
            boolean forceScalar,
            boolean debug,
            boolean nullChecks
    ) throws SqlException {
        final int n = predicates.size();
        assert n > 0;

        // Enable AND short-circuit mode for IN() optimization
        predicateContext.shortCircuitMode = PredicateContext.SC_AND;
        try {
            // Serialize all predicates in the priority order with short-circuit ANDs
            for (int i = 0; i < n; i++) {
                traverse(predicates.getQuick(i), irEmitter);
                if (i != n - 1) {
                    // Only emit AND_SC if the predicate didn't handle its own short-circuit exit.
                    // IN() with short-circuit mode emits its own AND_SC(0), so we skip it here.
                    if (!predicateContext.handledShortCircuitExit) {
                        putOperatorWithLabel(AND_SC, 0); // label 0 = next_row
                    }
                }
            }

            // Check if the backend is going to use SIMD, although we expected scalar mode.
            final int execHint = getExecHint(forceScalar);
            if (execHint == EXEC_HINT_SINGLE_SIZE_TYPE || execHint == EXEC_HINT_WIDE_LANE) {
                // We could handle this via the non-short-circuit code path, but if we get here,
                // it means that scalarModeDetector did a false-positive scalar mode detection, or
                // that hasWideLaneConversionSource() cleared a filter that went on to emit a
                // conversion after all. In such case, it's a bug we should fix, so let's fail JIT
                // compilation to flag that - a short-circuit opcode cannot branch per SIMD lane and
                // must never reach the four-lane backend.
                throw SqlException.position(0).put("expected scalar compilation mode, got: ").put(execHint);
            }

            putOperator(RET);

            ensureOnlyVarSizeHeaderChecks();
            return getOptions(forceScalar, debug, nullChecks);
        } finally {
            predicateContext.shortCircuitMode = PredicateContext.SC_NONE;
        }
    }

    /**
     * Serializes predicates in priority order with short-circuit ORs for low-priority ones.
     * Must be used only in scalar compilation mode.
     */
    private int serializePredicatesOrSc(
            @NotNull ObjList<BoundExpression> predicates,
            boolean forceScalar,
            boolean debug,
            boolean nullChecks
    ) throws SqlException {
        final int n = predicates.size();
        assert n > 0;

        // Enable OR short-circuit mode (IN() should NOT use short-circuit in OR chains)
        predicateContext.shortCircuitMode = PredicateContext.SC_OR;
        try {
            // Serialize all predicates in the inverted priority order with short-circuit ORs
            for (int i = 0; i < n; i++) {
                traverse(predicates.getQuick(i), irEmitter);
                if (i != n - 1) {
                    putOperatorWithLabel(OR_SC, 1); // label 1 = store_row (accept row on true)
                }
            }

            // Check if the backend is going to use SIMD, although we expected scalar mode.
            final int execHint = getExecHint(forceScalar);
            if (execHint == EXEC_HINT_SINGLE_SIZE_TYPE || execHint == EXEC_HINT_WIDE_LANE) {
                // We could handle this via the non-short-circuit code path, but if we get here,
                // it means that scalarModeDetector did a false-positive scalar mode detection, or
                // that hasWideLaneConversionSource() cleared a filter that went on to emit a
                // conversion after all. In such case, it's a bug we should fix, so let's fail JIT
                // compilation to flag that - a short-circuit opcode cannot branch per SIMD lane and
                // must never reach the four-lane backend.
                throw SqlException.position(0).put("expected scalar compilation mode, got: ").put(execHint);
            }

            putOperator(RET);

            ensureOnlyVarSizeHeaderChecks();
            return getOptions(forceScalar, debug, nullChecks);
        } finally {
            predicateContext.shortCircuitMode = PredicateContext.SC_NONE;
        }
    }

    private void serializeSymbol(long offset, int position, CharSequence token, @Nullable CharSequence symbol) throws SqlException {
        if (!predicateContext.hasSymbolTable) {
            throw SqlException.position(position).put("symbol table is missing for symbol constant: ").put(token);
        }
        final SymbolConstant function = SymbolConstant.fromValue(symbol);
        bindVarFunctions.add(new CompiledFilterSymbolBindVariable(function, predicateContext.symbolColumnIndex));
        putOperand(offset, VAR, bindVariableTypeCode(ColumnType.STRING), bindVarFunctions.size() - 1);
    }

    /**
     * Emits the symbol key for a constant compared against a SYMBOL column.
     * The parser splits unary minus from its numeric token, including when the
     * token is quoted, while the Java filter evaluates the resulting LONG
     * constant before formatting it as a symbol. Evaluate and format numeric
     * tokens here as well, so equivalent spellings such as {@code -0} and
     * {@code 0} resolve to the same key.
     */
    private void serializeSymbolConstant(long offset, int position, final CharSequence token, boolean negated) throws SqlException {
        final int len = token.length();
        if (Chars.isQuoted(token)) {
            if (len < 3) {
                throw SqlException.position(position).put("unsupported symbol constant: ").put(token);
            }
            sink.clear();
            Chars.unescape(token, 1, len - 1, '\'', sink);
            if (!negated) {
                // Single-char '\u0000' is a CHAR NULL literal; InSymbolFunctionFactory.valueText(),
                // EqSymCharFunctionFactory (via Chars.equalsNc) and SymbolKeyExtractor all match it
                // against SYMBOL NULL.
                serializeSymbol(offset, position, token, sink.length() == 1 && sink.charAt(0) == 0 ? null : sink);
                return;
            }
            final long value;
            try {
                value = Numbers.parseLong(sink);
            } catch (NumericException e) {
                throw SqlException.position(position).put("unsupported symbol constant: ").put(token);
            }
            serializeSymbolNumber(offset, position, token, value != Numbers.LONG_NULL ? -value : Numbers.LONG_NULL);
            return;
        }
        final long value;
        try {
            value = Numbers.parseLong(token);
        } catch (NumericException e) {
            throw SqlException.position(position).put("unsupported symbol constant: ").put(token);
        }
        serializeSymbolNumber(offset, position, token, negated ? -value : value);
    }

    private void serializeSymbolNumber(long offset, int position, CharSequence token, long value) throws SqlException {
        if (value == Numbers.LONG_NULL) {
            serializeSymbol(offset, position, token, null);
            return;
        }
        sink.clear();
        sink.put(value);
        serializeSymbol(offset, position, token, sink);
    }

    private void serializeUntypedNumber(long offset, int position, final CharSequence token, boolean negated, boolean isWidenedToI64, boolean isNarrowKept) throws SqlException {
        long sign = negated ? -1 : 1;

        // Emit the constant as I8 when the predicate has a 64-bit operand and no float, or when
        // markWidthSemantics tagged this constant as living under a LONG-width subtree despite a
        // float elsewhere. Otherwise keep it I4 so int32_* wraps mod 2^32 on both the JIT and the
        // Java sides.
        boolean isI4Kept = isNarrowKept
                || (!predicateContext.localTypesObserver.hasI8() || predicateContext.hasFloatInPredicate)
                && !isWidenedToI64;
        if (isI4Kept) {
            try {
                final int i = Numbers.parseInt(token);
                putOperand(offset, IMM, I4_TYPE, sign * i);
                return;
            } catch (NumericException ignore) {
            }
        }

        try {
            final long l = Numbers.parseLong(token);
            putOperand(offset, IMM, I8_TYPE, sign * l);
            return;
        } catch (NumericException ignore) {
        }

        try {
            final double d = Numbers.parseDouble(token);
            putDoubleOperand(offset, F8_TYPE, sign * d);
            return;
        } catch (NumericException ignore) {
        }

        try {
            final float f = Numbers.parseFloat(token);
            putDoubleOperand(offset, F4_TYPE, sign * f);
            return;
        } catch (NumericException ignore) {
        }

        throw SqlException.position(position).put("unexpected non-numeric constant: ").put(token);
    }

    /**
     * Orders the predicates of an AND ({@code isInverted == false}) or OR ({@code isInverted == true})
     * chain for short-circuit evaluation: the AND chain runs its cheapest, most selective predicates
     * first (ascending priority), the OR chain the other way round (descending), so the chain exits
     * as early as it can.
     * <p>
     * Every priority falls in the fixed {@code [0, PRIORITY_COUNT)} range, so the order comes out of a
     * counting sort in theta(k) rather than the theta(k^2) of a comparison sort. Walking the input
     * front to back and appending each predicate to its bucket keeps the sort stable, i.e. predicates
     * of equal priority keep the order the user wrote them in - a chain reordered by anything else
     * would change which predicate the backend short-circuits on. The scratch lists are fields, so
     * ordering a chain allocates nothing.
     */
    private void sortPredicates(ObjList<BoundExpression> predicates, boolean isInverted) {
        final int n = predicates.size();
        final IntList predicatePriorities = typeStack;
        final IntList predicatePriorityOffsets = orderingRewindBindVarSizes;
        final ObjList<BoundExpression> sortedPredicates = traverseNodes;
        computePredicatePriorities(predicates, predicatePriorities);

        // Count the predicates per priority, then turn the counts into the offset at which each
        // bucket starts. Buckets run in ascending priority, or descending when inverted.
        predicatePriorityOffsets.setAll(PRIORITY_COUNT, 0);
        for (int i = 0; i < n; i++) {
            final int priority = predicatePriorities.getQuick(i);
            predicatePriorityOffsets.increment(priority);
        }
        int offset = 0;
        if (isInverted) {
            for (int priority = PRIORITY_COUNT - 1; priority >= 0; priority--) {
                final int count = predicatePriorityOffsets.getQuick(priority);
                predicatePriorityOffsets.setQuick(priority, offset);
                offset += count;
            }
        } else {
            for (int priority = 0; priority < PRIORITY_COUNT; priority++) {
                final int count = predicatePriorityOffsets.getQuick(priority);
                predicatePriorityOffsets.setQuick(priority, offset);
                offset += count;
            }
        }

        sortedPredicates.setPos(n);
        for (int i = 0; i < n; i++) {
            final int priority = predicatePriorities.getQuick(i);
            final int slot = predicatePriorityOffsets.getQuick(priority);
            predicatePriorityOffsets.setQuick(priority, slot + 1);
            sortedPredicates.setQuick(slot, predicates.getQuick(i));
        }
        for (int i = 0; i < n; i++) {
            predicates.setQuick(i, sortedPredicates.getQuick(i));
        }
        sortedPredicates.clear();
        predicatePriorities.clear();
        predicatePriorityOffsets.clear();
    }

    /**
     * Evaluates node as a pure-constant integer arithmetic subtree at long
     * precision and returns the result; throws {@link NumericException} if
     * any descendant is non-constant, not an integer literal, or the subtree
     * uses an operator other than {@code + - * /}. Mirrors the int-vs-long
     * check that {@code FunctionResolver.functionToConstant0} uses to decide
     * whether to fold an INT-typed function to a LongConstant; callers that
     * want the Java filter's fold behavior compare {@code (int) longVal}
     * against {@code longVal} and treat a mismatch as a fold root.
     */
    private long tryFoldConstantArith(BoundExpression node) throws NumericException {
        if (node == null) {
            throw NumericException.INSTANCE;
        }
        final int cached = constantArithFoldCache.get(node);
        if (cached == 0) {
            throw NumericException.INSTANCE;
        }
        if (cached != NOT_CACHED) {
            return constantArithFoldValues.getQuick(cached - 1);
        }
        try {
            final long value = tryFoldConstantArith0(node);
            constantArithFoldValues.add(value);
            constantArithFoldCache.put(node, constantArithFoldValues.size());
            return value;
        } catch (NumericException e) {
            constantArithFoldCache.put(node, 0);
            throw e;
        }
    }

    private long tryFoldConstantArith0(BoundExpression node) throws NumericException {
        if (node == null) {
            throw NumericException.INSTANCE;
        }
        if (kind(node) == CONSTANT) {
            return Numbers.parseLong(token(node));
        }
        if (kind(node) != OPERATION) {
            throw NumericException.INSTANCE;
        }
        // Unary minus: parser builds OPERATION "-" with rhs only. NegLong#getLong
        // propagates LONG_NULL instead of negating the sentinel.
        if (Chars.equals(operator(node), '-') && lhs(node) == null) {
            long operand = tryFoldConstantArith(rhs(node));
            return operand == Numbers.LONG_NULL ? Numbers.LONG_NULL : -operand;
        }
        // Reject a non-arithmetic token BEFORE folding either child, exactly as the
        // floating-point folder does. The sentinel propagation below answers LONG_NULL for the
        // CURRENT node, so validating the token after it let descend() mistake a comparison or
        // boolean predicate over two constant subtrees for an arithmetic fold root and replace
        // the whole predicate with an IMM - non-zero, which the IR reads as TRUE.
        if (!isArithmeticOperation(node)) {
            throw NumericException.INSTANCE;
        }
        long left = tryFoldConstantArith(lhs(node));
        long right = tryFoldConstantArith(rhs(node));
        // MulLong / AddLong / SubLong / DivLong#getLong return LONG_NULL when
        // either operand is Long.MIN_VALUE (the LONG null sentinel), so an inner
        // product that lands exactly on -2^63 poisons the rest of the fold to
        // NULL instead of feeding a wrapped value. Without this the JIT kept
        // computing full-width arithmetic (e.g. (2^62 * -2) + 5 = Long.MIN + 5)
        // while the Java filter collapsed to NULL. Mirrors the INT_NULL guard in
        // tryFoldConstantArithI4.
        if (left == Numbers.LONG_NULL || right == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (Chars.equals(operator(node), '+')) {
            return left + right;
        }
        if (Chars.equals(operator(node), '-')) {
            return left - right;
        }
        if (Chars.equals(operator(node), '*')) {
            return left * right;
        }
        // isArithmeticOperation() above leaves only '/' here; see foldConstantArithWidthAware.
        if (!Chars.equals(operator(node), '/')) {
            throw NumericException.INSTANCE;
        }
        if (right == 0L) {
            // Decline the fold and let descend() emit the division as IR: the native
            // int64_div (impl/x86.h) returns LONG_NULL for a zero divisor, which is what
            // the Java filter's DivLong#getLong produces. ExpressionNode#applyLongFold
            // models the same operator table and folds this case straight to LONG_NULL -
            // a different spelling of the same result, not a disagreement.
            throw NumericException.INSTANCE;
        }
        return left / right;
    }

    /**
     * FLOAT/DOUBLE counterpart of {@link #tryFoldConstantArith}: evaluates a pure-constant
     * floating point arithmetic subtree the way {@code FunctionParser} folds it, and throws
     * {@link NumericException} if any descendant is non-constant, is not a numeric literal,
     * or the subtree uses an operator other than {@code + - * /}. Callers use it only to
     * find out whether the fold is finite, so a declined fold is always safe: it costs a
     * pass over a subtree the caller then serializes as IR.
     * <p>
     * The NaN normalisation runs after EVERY operation rather than once at the end because
     * that is what the function parser does - it folds bottom-up and runs each intermediate
     * through {@code DoubleConstant#newInstance}. {@code 1e308 * 10.0} is therefore already
     * NULL by the time an enclosing operator sees it, which makes
     * {@code 1.0 / (1e308 * 10.0)} NULL as well, where raw IEEE hands back a perfectly
     * finite {@code 0.0}. NaN is absorbing under all four operators, so a finite result
     * proves every intermediate was finite too - exactly the case where the backend
     * computing the subtree agrees with the Java filter folding it.
     *
     * @param isFloat fold at FLOAT width, mirroring the {@code FloatConstant} arm of
     *                {@code functionToConstant0}. Rounding each double result back to float
     *                is exact for {@code + - * /}: double carries more than twice the
     *                significand bits a float needs, so no double rounding error survives.
     */
    private double tryFoldConstantArithFloat(BoundExpression node) throws NumericException {
        if (node == null) {
            throw NumericException.INSTANCE;
        }
        final int cached = constantFloatFoldCache.get(node);
        if (cached == 0) {
            throw NumericException.INSTANCE;
        }
        if (cached != NOT_CACHED) {
            return constantFloatFoldValues.getQuick(cached - 1);
        }
        try {
            final double value = tryFoldConstantArithFloat0(node);
            constantFloatFoldValues.add(value);
            constantFloatFoldCache.put(node, constantFloatFoldValues.size());
            return value;
        } catch (NumericException e) {
            constantFloatFoldCache.put(node, 0);
            throw e;
        }
    }

    private double tryFoldConstantArithFloat0(BoundExpression node) throws NumericException {
        // Each node narrows at its OWN width, which is what the parser does: it builds a
        // FloatConstant for an all-FLOAT operation and a DoubleConstant as soon as one operand is
        // DOUBLE, so (3.4e38f + 3.4e38f) * 1.0 overflows to NULL inside the float add even though
        // the enclosing multiply is evaluated at double width.
        final boolean isFloat = arithExprType(node) == F4_TYPE;
        if (kind(node) == CONSTANT) {
            // A leaf no parser accepts (a quoted literal, true/false, a geo hash, a type
            // constant) folds to NULL rather than throwing: the subtree IS a constant one, so
            // declining the filter is the honest answer - see descend().
            double leaf;
            try {
                leaf = parseFoldLeaf(token(node));
            } catch (NumericException notNumeric) {
                leaf = Double.NaN;
            }
            return normalizeConstantFold(leaf, isFloat);
        }
        if (kind(node) != OPERATION) {
            throw NumericException.INSTANCE;
        }
        // Unary minus: parser builds OPERATION "-" with rhs only.
        if (Chars.equals(operator(node), '-') && lhs(node) == null) {
            return normalizeConstantFold(-tryFoldConstantArithFloat(rhs(node)), isFloat);
        }
        if (!isArithmeticOperation(node)) {
            throw NumericException.INSTANCE;
        }
        final double left = tryFoldConstantArithFloat(lhs(node));
        final double right = tryFoldConstantArithFloat(rhs(node));
        if (Chars.equals(operator(node), '+')) {
            return normalizeConstantFold(left + right, isFloat);
        }
        if (Chars.equals(operator(node), '-')) {
            return normalizeConstantFold(left - right, isFloat);
        }
        if (Chars.equals(operator(node), '*')) {
            return normalizeConstantFold(left * right, isFloat);
        }
        return normalizeConstantFold(left / right, isFloat);
    }

    /**
     * INT-width counterpart of {@link #tryFoldConstantArith}: evaluates the
     * pure-constant integer arithmetic subtree with per-operation {@code int}
     * wrapping, matching the Java filter's getInt() recursion (each MulInt /
     * DivInt / AddInt computes at i32 and wraps mod 2^32). Used for the I4 IMM a
     * fold root emits at an INT-width comparison, where {@code (int) longVal}
     * from the long fold would diverge for a non-modular operator such as
     * division. Throws {@link NumericException} on the same conditions as
     * {@link #tryFoldConstantArith} (plus an int-width division by zero), so the
     * caller cleanly falls back to descending the subtree as per-op IR.
     */
    private int tryFoldConstantArithI4(BoundExpression node) throws NumericException {
        if (node == null) {
            throw NumericException.INSTANCE;
        }
        if (kind(node) == CONSTANT) {
            // A leaf constant here is always in INT range: an out-of-INT leaf routes
            // to the I8/widen branch instead of the I4 fold. parseInt throws on an
            // out-of-range token rather than silently truncating a LONG-range literal,
            // so if that invariant is ever violated the caller cleanly falls back to
            // descending the subtree as per-op IR.
            return Numbers.parseInt(token(node));
        }
        if (kind(node) != OPERATION) {
            throw NumericException.INSTANCE;
        }
        // Unary minus: parser builds OPERATION "-" with rhs only. NegInt#getInt
        // propagates INT_NULL instead of negating the sentinel.
        if (Chars.equals(operator(node), '-') && lhs(node) == null) {
            int operand = tryFoldConstantArithI4(rhs(node));
            return operand == Numbers.INT_NULL ? Numbers.INT_NULL : -operand;
        }
        // Reject a non-arithmetic token BEFORE folding either child. See tryFoldConstantArith0.
        if (!isArithmeticOperation(node)) {
            throw NumericException.INSTANCE;
        }
        int left = tryFoldConstantArithI4(lhs(node));
        int right = tryFoldConstantArithI4(rhs(node));
        // MulInt / AddInt / SubInt / DivInt#getInt return INT_NULL when either
        // operand is INT_NULL, so an inner product that wraps exactly onto the
        // -2^31 sentinel poisons the rest of the fold to NULL instead of feeding
        // a wrapped value. Without this the JIT kept computing modular arithmetic
        // (e.g. (65536 * 32768) * 2 = 0) while the Java filter collapsed to NULL.
        if (left == Numbers.INT_NULL || right == Numbers.INT_NULL) {
            return Numbers.INT_NULL;
        }
        if (Chars.equals(operator(node), '+')) {
            return left + right;
        }
        if (Chars.equals(operator(node), '-')) {
            return left - right;
        }
        if (Chars.equals(operator(node), '*')) {
            return left * right;
        }
        // isArithmeticOperation() above leaves only '/' here; see foldConstantArithWidthAware.
        if (!Chars.equals(operator(node), '/')) {
            throw NumericException.INSTANCE;
        }
        if (right == 0) {
            throw NumericException.INSTANCE;
        }
        return left / right;
    }

    private interface Visitor {
        boolean descend(BoundExpression node) throws SqlException;

        void visit(BoundExpression node) throws SqlException;
    }

    private static class SqlWrapperException extends RuntimeException {

        final SqlException wrappedException;

        SqlWrapperException(SqlException wrappedException) {
            this.wrappedException = wrappedException;
        }
    }

    /**
     * Helper class for accumulating column and bind variable types information.
     */
    private static class TypesObserver implements Mutable {
        private static final int BINARY_HEADER_INDEX = 8;
        private static final int F4_INDEX = 3;
        private static final int F8_INDEX = 5;
        private static final int I16_INDEX = 6;
        private static final int I1_INDEX = 0;
        private static final int I2_INDEX = 1;
        private static final int I4_INDEX = 2;
        private static final int I8_INDEX = 4;
        private static final int STRING_HEADER_INDEX = 7;
        private static final int VARCHAR_HEADER_INDEX = 9;
        private static final int TYPES_COUNT = VARCHAR_HEADER_INDEX + 1;

        private final byte[] sizes = new byte[TYPES_COUNT];

        @Override
        public void clear() {
            Arrays.fill(sizes, (byte) 0);
        }

        /**
         * Returns the expected constant type calculated based on the "widest" observed column
         * or bind variable type. The result contains *_TYPE value or UNDEFINED_CODE value.
         */
        public int constantTypeCode() {
            for (int i = sizes.length - 1; i > -1; i--) {
                byte size = sizes[i];
                if (size > 0) {
                    // If floats are present, we need to cast longs to double.
                    if (i == I8_INDEX && sizes[F4_INDEX] > 0) {
                        return F8_TYPE;
                    }
                    return indexToTypeCode(i);
                }
            }
            return UNDEFINED_CODE;
        }

        public boolean hasFloat() {
            return sizes[F4_INDEX] != 0 || sizes[F8_INDEX] != 0;
        }

        public boolean hasI8() {
            return sizes[I8_INDEX] != 0;
        }

        public boolean hasMixedSizes() {
            byte prevSize = 0;
            for (byte size : sizes) {
                prevSize = prevSize == 0 ? size : prevSize;
                if (prevSize > 0) {
                    if (size > 0 && size != prevSize) {
                        return true;
                    }
                } else {
                    prevSize = size;
                }
            }
            return false;
        }

        public boolean hasNarrowInt() {
            return sizes[I1_INDEX] != 0 || sizes[I2_INDEX] != 0;
        }

        /**
         * Returns size in bytes of the "widest" observed column or bind variable type.
         */
        public int maxSize() {
            for (int i = sizes.length - 1; i > -1; i--) {
                byte size = sizes[i];
                if (size > 0) {
                    return size;
                }
            }
            return 0;
        }

        public void observe(int code) {
            int index = typeCodeToIndex(code);
            if (index >= 0) {
                sizes[index] = typeSizeBytes(code);
            }
        }

        private static int indexToTypeCode(int index) {
            return switch (index) {
                case I1_INDEX -> I1_TYPE;
                case I2_INDEX -> I2_TYPE;
                case I4_INDEX -> I4_TYPE;
                case F4_INDEX -> F4_TYPE;
                case I8_INDEX -> I8_TYPE;
                case F8_INDEX -> F8_TYPE;
                case I16_INDEX -> I16_TYPE;
                case STRING_HEADER_INDEX -> STRING_HEADER_TYPE;
                case BINARY_HEADER_INDEX -> BINARY_HEADER_TYPE;
                case VARCHAR_HEADER_INDEX -> VARCHAR_HEADER_TYPE;
                default -> UNDEFINED_CODE;
            };
        }

        private static int typeCodeToIndex(int code) {
            return switch (code) {
                case I1_TYPE -> I1_INDEX;
                case I2_TYPE -> I2_INDEX;
                case I4_TYPE -> I4_INDEX;
                case F4_TYPE -> F4_INDEX;
                case I8_TYPE -> I8_INDEX;
                case F8_TYPE -> F8_INDEX;
                case I16_TYPE -> I16_INDEX;
                case STRING_HEADER_TYPE -> STRING_HEADER_INDEX;
                case BINARY_HEADER_TYPE -> BINARY_HEADER_INDEX;
                case VARCHAR_HEADER_TYPE -> VARCHAR_HEADER_INDEX;
                default -> -1;
            };
        }

        /**
         * Returns the size in bytes for a given type code.
         */
        private static byte typeSizeBytes(int typeCode) {
            return switch (typeCode) {
                case I1_TYPE -> 1;
                case I2_TYPE -> 2;
                case I4_TYPE, F4_TYPE -> 4;
                case I8_TYPE, F8_TYPE, STRING_HEADER_TYPE, BINARY_HEADER_TYPE, VARCHAR_HEADER_TYPE -> 8;
                case I16_TYPE -> 16;
                default -> 0;
            };
        }
    }

    /**
     * Per-predicate pre-pass that reports whether the predicate has a FLOAT or DOUBLE source
     * anywhere - column, bind variable or numeric literal.
     * <p>
     * {@link #serializeUntypedNumber} reads it to keep an integer constant at I4 in that case: the
     * int-arithmetic subtree is consumed by {@code IntFunction#getDouble} / {@code #getFloat},
     * which call {@link io.questdb.cairo.sql.Function#getInt}, so the Java filter computes it at
     * int32 width and wraps modulo 2^32 on overflow. Widening the constant alone would let the JIT
     * preserve the full long product and diverge.
     */
    private class NarrowI64WidenDetector implements Visitor, Mutable {
        private boolean hasSymbolColumn;

        @Override
        public void clear() {
            detectorTypesObserver.clear();
            hasSymbolColumn = false;
        }

        @Override
        public boolean descend(BoundExpression node) {
            return !(node instanceof FunctionExpression call && isEmptyIntervalIn(call));
        }

        @Override
        public void visit(BoundExpression node) {
            switch (kind(node)) {
                case LITERAL: {
                    int columnIndex = columnIndex(node);
                    if (columnIndex != -1) {
                        final int columnTypeTag = ColumnType.tagOf(metadata.getColumnType(columnIndex));
                        hasSymbolColumn |= columnTypeTag == ColumnType.SYMBOL;
                        detectorTypesObserver.observe(columnTypeCode(columnTypeTag));
                    }
                    break;
                }
                case BIND_VARIABLE: {
                    // An unbound or UNDEFINED-typed bind variable is safe to skip here because
                    // serializeBindVariable consults the same BindVariableService in the same
                    // serialize() call and throws on either condition, aborting JIT compile and
                    // falling back to the Java filter.
                    Function bindFunction = lookupBindVariable(token(node));
                    if (bindFunction != null) {
                        int typeCode = bindVariableTypeCode(ColumnType.tagOf(bindFunction.getType()));
                        if (typeCode != UNDEFINED_CODE) {
                            detectorTypesObserver.observe(typeCode);
                        }
                    }
                    break;
                }
                case CONSTANT: {
                    // Observe FLOAT / DOUBLE numeric constants so a predicate whose only float
                    // source is a literal (e.g. c7 + 0.5) reports one.
                    int typeCode = floatConstantTypeCode(token(node));
                    if (typeCode != UNDEFINED_CODE) {
                        detectorTypesObserver.observe(typeCode);
                    }
                    break;
                }
            }
        }

        boolean hasFloat() {
            return detectorTypesObserver.hasFloat();
        }

        boolean hasSymbolColumn() {
            return hasSymbolColumn;
        }
    }

    /**
     * Helper class that tracks types and arithmetic operations in a predicate.
     * <p>
     * A "predicate" stands for any arithmetical expression or single boolean
     * column expression present in the filter. Predicates are combined with
     * each other via binary boolean operators (and, or).
     * <p>
     * For example, we consider the below filter:
     * <pre>
     * long_col - 42 > 0 and (not bool_col1 or bool_col2)
     * </pre>
     * to contain three predicates:
     * <pre>
     * long_col - 42 > 0
     * not bool_col1
     * bool_col2
     * </pre>
     */
    private class PredicateContext implements Mutable {
        static final int SC_AND = 1;   // AND chain short-circuit (scalar only)
        static final int SC_NONE = 0;  // not in short-circuit mode
        static final int SC_OR = 2;    // OR chain short-circuit (scalar only)

        final TypesObserver globalTypesObserver = new TypesObserver();
        final TypesObserver localTypesObserver = new TypesObserver();
        int columnType;
        // The first arithmetic operation the predicate holds, for the IPv4 / CHAR decline's
        // message. Null when the predicate has none, or only a pure-constant subtree descend()
        // folded.
        BoundExpression arithmeticNode;
        boolean hasArithmeticOperations;
        // The first unary minus the predicate holds, whether visited or stubbed by descend() over
        // a constant. Consulted by the IPv4 / CHAR decline only: isArithmeticOperation() skips a
        // unary minus, and hasArithmeticOperations must stay false for it so that a numeric
        // `-abyte > afloat` keeps the vectorised backend (see forceScalarMode in visit()).
        BoundExpression unaryMinusNode;
        // True when the predicate has at least one FLOAT / DOUBLE column,
        // bind variable, or numeric constant. Captured up front by
        // NarrowI64WidenDetector so other code paths (e.g. constant
        // typing in serializeUntypedNumber) can keep INT operands at i32
        // when the int-arithmetic subtree is consumed by IntFunction's
        // getDouble / getFloat, which call getInt() and wrap mod 2^32.
        boolean hasFloatInPredicate;
        boolean hasSymbolColumn;
        int shortCircuitMode = SC_NONE; // short-circuit evaluation mode
        boolean singleBooleanColumn;
        // whether symbolColumnIndex names a column and the cursor that runs the filter has its symbol table
        boolean hasSymbolTable;
        int symbolColumnIndex; // used for symbol deferred constants and bind variables
        private boolean currentInSerialization = false;
        private boolean handledShortCircuitExit = false; // true if predicate emitted its own AND_SC/OR_SC exit
        private BoundExpression inOperationNode = null;
        private BoundExpression rootNode;

        @Override
        public void clear() {
            reset();
            globalTypesObserver.clear();
        }

        public boolean isActive() {
            return rootNode != null;
        }

        public void onNodeDescended(final BoundExpression node) {
            if (rootNode == null) {
                boolean topLevelOperation = isTopLevelOperation(node);
                boolean topLevelBooleanColumn = isTopLevelBooleanColumn(node);
                if (topLevelOperation || topLevelBooleanColumn) {
                    // We entered a predicate.
                    reset();
                    rootNode = node;
                    // One walk per predicate. The verdict cannot be reached here - columnType is
                    // still UNDEFINED until the columns are VISITED - so record the node and judge
                    // it where the predicate is left.
                    columnFreeComparisonNode = findColumnFreeComparison(node);
                    // Unless this predicate holds ONE comparison and it is that one. The verdict
                    // exists because a constant takes its type from predicateContext.columnType,
                    // which every operand of the WHOLE predicate contributes to, while the Java
                    // filter types each comparison from its OWN operands. Where the predicate holds
                    // a single comparison those two are the same set: the type comes from that
                    // comparison's operands and from nothing else, so both engines type it the same
                    // way and there is nothing to diverge.
                    //
                    // What that readmits is the parameter-only guard conjunct - `:flag = true`,
                    // `:from < :to`, `:tv > '2020-01-01'` - which carries no column and takes its
                    // type from the bind variable, exactly where the Java filter takes it from.
                    // AND and OR are not top-level operations, so such a conjunct is its own
                    // predicate, and it sits beside the conjuncts that do the work: a decline in it
                    // costs the WHOLE filter its compiled form, co-conjuncts included, because
                    // visit() throws out of serialize(). isNumeric() already exempts the numeric
                    // spelling of the same shape (`:i > 5`); this extends that to the types a bind
                    // variable can carry into a predicate on its own.
                    //
                    // The SECOND comparison is what breaks it, which is why the count decides
                    // rather than the presence of a column:
                    // `(:tv > '2020-01-01') = ('2021-01-01' > '2020-06-01')` types the right-hand
                    // pair from the left-hand bind variable, and two spellings of an instant order
                    // differently as strings than as timestamps. A predicate that reaches a column
                    // never gets here anyway - the column sits in a comparison of its own, beside
                    // the column-free one - so this only ever fires for a predicate holding neither
                    // a column nor a second comparison. NOT rides along: `NOT (:flag = true)` is
                    // one comparison under a predicate root that is not itself one.
                    if (columnFreeComparisonNode != null
                            && !hasOtherComparison(node, columnFreeComparisonNode)) {
                        columnFreeComparisonNode = null;
                    }
                    // Pre-pass: remember whether any FLOAT / DOUBLE source or SYMBOL column is present
                    // anywhere in the predicate. See NarrowI64WidenDetector.
                    i64WidenConstants.clear();
                    i64FoldedArithRoots.clear();
                    i64WidenArithRoots.clear();
                    emittedI64WidenArithRoots.clear();
                    intWidthNullElements.clear();
                    i64WidenLeaves.clear();
                    narrowKeptConstants.clear();
                    hasI64WidenArithConstant = false;
                    // The type and wide-lane memo caches are NOT cleared here. They are pure
                    // functions of a node's subtree keyed by node identity, so an entry stays valid
                    // for every predicate of the same filter, and serialize()'s whole-tree wide-lane
                    // pre-pass has already filled them. Dropping them per predicate re-ran the type
                    // and fold analysis from scratch for each one. The node pool can hand the same
                    // objects to a LATER filter, and clear() already covers that boundary.
                    try {
                        narrowI64WidenDetector.clear();
                        traverse(node, narrowI64WidenDetector);
                        hasFloatInPredicate = narrowI64WidenDetector.hasFloat();
                        hasSymbolColumn = narrowI64WidenDetector.hasSymbolColumn();
                    } catch (SqlException ignore) {
                        // Detector does not throw; defensive only.
                        hasFloatInPredicate = false;
                    }
                    // One top-down pass installs every per-comparison leaf-promotion mark.
                    markWidthSemantics(node);
                }
                if (topLevelBooleanColumn) {
                    columnType = ColumnType.BOOLEAN;
                    singleBooleanColumn = true;
                }
            }

            if (SqlKeywords.isInKeyword(operator(node))) {
                inOperationNode = node;
            }
        }

        public boolean onNodeVisited(final BoundExpression node) throws SqlException {
            boolean predicateLeft = false;
            if (node == rootNode) {
                // We left the predicate.
                rootNode = null;
                predicateLeft = true;
            }

            if (node == inOperationNode) {
                inOperationNode = null;
                currentInSerialization = false;
            }

            switch (kind(node)) {
                case LITERAL:
                    handleColumn(node);
                    break;
                case BIND_VARIABLE:
                    handleBindVariable(node);
                    break;
                case OPERATION:
                    handleOperation(node);
                    break;
            }

            return predicateLeft;
        }

        private void handleBindVariable(BoundExpression node) throws SqlException {
            // We treat bind variables as columns here for the sake of simplicity
            final int columnType = bindVariableType(node.getPosition(), token(node));
            int columnTypeTag = ColumnType.tagOf(columnType);
            // Treat string bind variable to be of a symbol type
            if (columnTypeTag == ColumnType.STRING) {
                columnTypeTag = ColumnType.SYMBOL;
            }

            updateType(node.getPosition(), columnType == ColumnType.STRING ? ColumnType.SYMBOL : columnType);
            int code = columnTypeCode(columnTypeTag);
            localTypesObserver.observe(code);
            globalTypesObserver.observe(code);
        }

        private void handleColumn(BoundExpression node) throws SqlException {
            final int columnIndex = columnIndex(node);
            final int columnType = metadata.getColumnType(columnIndex);
            final int columnTypeTag = ColumnType.tagOf(columnType);
            if (columnTypeTag == ColumnType.SYMBOL) {
                if (symbolColumnIndex != -1 && symbolColumnIndex != columnIndex) {
                    throw SqlException.position(node.getPosition())
                            .put("operators on different symbol columns are not supported by JIT: ")
                            .put(token(node));
                }
                hasSymbolTable = metadata.isSymbolTableStatic(columnIndex);
                symbolColumnIndex = columnIndex;
            }

            updateType(node.getPosition(), columnType);

            int typeCode = columnTypeCode(columnTypeTag);
            localTypesObserver.observe(typeCode);
            globalTypesObserver.observe(typeCode);
        }

        private void handleOperation(BoundExpression node) {
            if (isArithmeticOperation(node)) {
                hasArithmeticOperations = true;
                if (arithmeticNode == null) {
                    arithmeticNode = node;
                }
            } else if (paramCount(node) == 1 && Chars.equals(operator(node), '-')) {
                markUnaryMinus(node);
            }
        }

        private void markUnaryMinus(BoundExpression node) {
            if (unaryMinusNode == null) {
                unaryMinusNode = node;
            }
        }

        private void reset() {
            rootNode = null;
            columnType = ColumnType.UNDEFINED;
            hasSymbolTable = false;
            symbolColumnIndex = -1;
            singleBooleanColumn = false;
            arithmeticNode = null;
            hasArithmeticOperations = false;
            unaryMinusNode = null;
            hasFloatInPredicate = false;
            hasSymbolColumn = false;
            localTypesObserver.clear();
            currentInSerialization = false;
            handledShortCircuitExit = false;
            inOperationNode = null;
            // Note: shortCircuitMode is NOT reset here; it's managed by serializePredicates*Sc methods
        }

        private void updateType(int position, int columnType0) throws SqlException {
            switch (ColumnType.tagOf(columnType0)) {
                case ColumnType.BOOLEAN:
                    if (this.columnType != ColumnType.UNDEFINED && this.columnType != columnType0) {
                        throw SqlException.position(position)
                                .put("non-boolean column in boolean expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
                case ColumnType.GEOBYTE:
                case ColumnType.GEOSHORT:
                case ColumnType.GEOINT:
                case ColumnType.GEOLONG:
                    if (columnType != ColumnType.UNDEFINED && !isGeoHash(columnType)) {
                        throw SqlException.position(position)
                                .put("non-geohash column in geohash expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
                case ColumnType.IPv4:
                    if (columnType != ColumnType.UNDEFINED && columnType != columnType0) {
                        throw SqlException.position(position)
                                .put("non-ipv4 column in ipv4 expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
                case ColumnType.CHAR:
                    if (columnType != ColumnType.UNDEFINED && columnType != columnType0) {
                        throw SqlException.position(position)
                                .put("non-char column in char expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
                case ColumnType.SYMBOL:
                    if (columnType != ColumnType.UNDEFINED && columnType != columnType0) {
                        throw SqlException.position(position)
                                .put("non-symbol column in symbol expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
                case ColumnType.UUID:
                    if (columnType != ColumnType.UNDEFINED && columnType != columnType0) {
                        throw SqlException.position(position)
                                .put("non-uuid column in uuid expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
                case ColumnType.TIMESTAMP:
                    if (columnType != ColumnType.UNDEFINED && columnType != columnType0) {
                        throw SqlException.position(position)
                                .put("non-timestamp column in timestamp expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
                case ColumnType.DATE:
                    if (columnType != ColumnType.UNDEFINED && columnType != columnType0) {
                        throw SqlException.position(position)
                                .put("non-date column in date expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
                default:
                    boolean numeric = isNumeric(columnType);
                    if ((columnType != ColumnType.UNDEFINED && !numeric) || (!isNumeric(columnType0) && numeric)) {
                        throw SqlException.position(position)
                                .put("non-numeric column in numeric expression: ")
                                .put(ColumnType.nameOf(columnType0));
                    }
                    columnType = columnType0;
                    break;
            }
        }

        /**
         * I4 counterpart of {@link #markFoldedI8Imm} for an overflowing constant
         * folded to a wrapped I4 IMM (INT-width comparison): flags arithmetic and
         * observes I4 so getExecHint() and the scalar-mode forcer see the operand.
         */
        void markFoldedI4Imm() {
            hasArithmeticOperations = true;
            localTypesObserver.observe(I4_TYPE);
            globalTypesObserver.observe(I4_TYPE);
        }

        /**
         * Records the side effects of emitting a single I8 IMM in place of a
         * folded integer-arithmetic subtree. Sets hasArithmeticOperations
         * unconditionally because the fold root may be a unary minus, which
         * {@link #isArithmeticOperation} would skip due to its paramCount
         * &gt;= 2 gate -- descend only reaches this call after evaluating an
         * integer arithmetic subtree, so the flag is always correct here.
         * Observes I8 in both type observers so getExecHint() sees the
         * predicate's true operand-size diversity. Without the observation,
         * a predicate like c5 (FLOAT) &lt; a_long_const_overflow - (708206 -
         * c5) looks single-size (only F4 from the column) and the backend
         * picks the AVX2 path, which has no convert from a 4-element i64
         * vector to an 8-element f32 vector and produces wrong results for
         * NULL c5.
         */
        void markFoldedI8Imm() {
            hasArithmeticOperations = true;
            localTypesObserver.observe(I8_TYPE);
            globalTypesObserver.observe(I8_TYPE);
        }
    }

    /**
     * A lightweight visitor that pre-scans the expression tree to detect if scalar mode
     * will be used by the JIT backend.
     * <p>
     * This detector is run BEFORE predicate reordering and short-circuit serialization
     * to determine if short-circuit optimizations can be safely applied. Short-circuit
     * evaluation (AND_SC, OR_SC opcodes) only works correctly in scalar mode because
     * SIMD processes multiple rows in parallel and cannot branch per-lane.
     * <p>
     * Scalar mode is guaranteed when columns of different sizes are found (mixed sizes),
     * which sets exec_hint to EXEC_HINT_MIXED_SIZE_TYPE, forcing the scalar code path.
     */
    private class ScalarModeDetector implements Visitor, Mutable {
        @Override
        public void clear() {
            detectorTypesObserver.clear();
        }

        @Override
        public boolean descend(BoundExpression node) {
            if (node instanceof FunctionExpression call && isEmptyIntervalIn(call)) {
                detectorTypesObserver.observe(I8_TYPE);
                return false;
            }
            // serializeIn() folds such an IN without reading its key, so the key's width never
            // reaches the emitted stream
            return !isNeverMatchingIn(node);
        }

        @Override
        public void visit(BoundExpression node) {
            if (kind(node) == LITERAL) {
                int columnIndex = columnIndex(node);
                if (columnIndex != -1) {
                    int columnType = metadata.getColumnType(columnIndex);
                    int typeCode = columnTypeCode(ColumnType.tagOf(columnType));
                    detectorTypesObserver.observe(typeCode);
                }
            }
        }

        boolean hasMixedSizes() {
            return detectorTypesObserver.hasMixedSizes();
        }
    }
}
