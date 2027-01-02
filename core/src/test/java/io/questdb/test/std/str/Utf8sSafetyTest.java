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

package io.questdb.test.std.str;

import io.questdb.ServerMain;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf16Sink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.classfile.CodeElement;
import java.lang.classfile.CodeModel;
import java.lang.classfile.Instruction;
import java.lang.classfile.Label;
import java.lang.classfile.MethodModel;
import java.lang.classfile.Opcode;
import java.lang.classfile.TypeKind;
import java.lang.classfile.attribute.CodeAttribute;
import java.lang.classfile.constantpool.ClassEntry;
import java.lang.classfile.constantpool.ConstantPool;
import java.lang.classfile.constantpool.NameAndTypeEntry;
import java.lang.classfile.constantpool.PoolEntry;
import java.lang.classfile.constantpool.Utf8Entry;
import java.lang.classfile.instruction.ArrayLoadInstruction;
import java.lang.classfile.instruction.ArrayStoreInstruction;
import java.lang.classfile.instruction.BranchInstruction;
import java.lang.classfile.instruction.ConstantInstruction;
import java.lang.classfile.instruction.ConvertInstruction;
import java.lang.classfile.instruction.DiscontinuedInstruction;
import java.lang.classfile.instruction.ExceptionCatch;
import java.lang.classfile.instruction.FieldInstruction;
import java.lang.classfile.instruction.IncrementInstruction;
import java.lang.classfile.instruction.InvokeDynamicInstruction;
import java.lang.classfile.instruction.InvokeInstruction;
import java.lang.classfile.instruction.LabelTarget;
import java.lang.classfile.instruction.LineNumber;
import java.lang.classfile.instruction.LoadInstruction;
import java.lang.classfile.instruction.LookupSwitchInstruction;
import java.lang.classfile.instruction.MonitorInstruction;
import java.lang.classfile.instruction.NewMultiArrayInstruction;
import java.lang.classfile.instruction.NewObjectInstruction;
import java.lang.classfile.instruction.NewPrimitiveArrayInstruction;
import java.lang.classfile.instruction.NewReferenceArrayInstruction;
import java.lang.classfile.instruction.NopInstruction;
import java.lang.classfile.instruction.OperatorInstruction;
import java.lang.classfile.instruction.ReturnInstruction;
import java.lang.classfile.instruction.StackInstruction;
import java.lang.classfile.instruction.StoreInstruction;
import java.lang.classfile.instruction.SwitchCase;
import java.lang.classfile.instruction.TableSwitchInstruction;
import java.lang.classfile.instruction.ThrowInstruction;
import java.lang.classfile.instruction.TypeCheckInstruction;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDesc;
import java.lang.constant.DirectMethodHandleDesc;
import java.lang.constant.DynamicCallSiteDesc;
import java.lang.constant.MethodTypeDesc;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

/**
 * Verifies via JDK 25 {@link ClassFile} intraprocedural CFG and stack/local dataflow analysis
 * that no active production class in {@code questdb/core}:
 * <ul>
 *     <li>discards the failure return value ({@code boolean} or {@code int}) of a fallible
 *     {@link Utf8s} decode, copy, or validation helper via {@code POP}, a dead local store,
 *     an {@code assert}-only check (which disappears under {@code -da}), or a void-returning
 *     lambda / method reference, or</li>
 *     <li>passes a byte offset derived from {@link Utf8Sequence#size()} into the character-indexed
 *     {@link Utf8s#strCpy(Utf8Sequence, int, int, Utf8Sink)} overload.</li>
 * </ul>
 * <p>
 * This scanner allowlists {@link Utf16Sink}'s fluent {@link io.questdb.std.str.CharSink} default
 * methods ({@code put(Utf8Sequence)}, {@code put(Utf8Sequence, int, int)},
 * {@code putNonAscii(long, long)}) because the fluent sink interface returns {@code this}.
 * <p>
 * The scanner skips classes under {@code io/questdb/legacy/} because the legacy planner takes no
 * fixes (see {@code io/questdb/legacy/package-info.java}).
 */
public class Utf8sSafetyTest {
    private static final Set<String> ALLOWLISTED_UTF16_SINK_METHODS = Set.of(
            "put(Lio/questdb/std/str/Utf8Sequence;)Lio/questdb/std/str/Utf16Sink;",
            "put(Lio/questdb/std/str/Utf8Sequence;II)Lio/questdb/std/str/Utf16Sink;",
            "putNonAscii(JJ)Lio/questdb/std/str/Utf16Sink;"
    );
    private static final ClassFile CLASS_FILE = ClassFile.of();
    private static final Set<String> FALLIBLE_UTF8S_METHODS = Set.of(
            "copyValidUtf8Bytes(Lio/questdb/std/str/Utf8Sequence;IILio/questdb/std/str/Utf8Sink;)Z",
            "strCpy(Lio/questdb/std/str/Utf8Sequence;IILio/questdb/std/str/Utf8Sink;)I",
            "utf8DecodeMultiByte(JJBLio/questdb/std/str/Utf16Sink;)I",
            "utf8ToUtf16(JJLio/questdb/std/str/Utf16Sink;)Z",
            "utf8ToUtf16(Lio/questdb/std/str/Utf8Sequence;IILio/questdb/std/str/Utf16Sink;)Z",
            "utf8ToUtf16(Lio/questdb/std/str/Utf8Sequence;Lio/questdb/std/str/Utf16Sink;)Z",
            "utf8ToUtf16(Lio/questdb/std/str/Utf8Sequence;Lio/questdb/std/str/Utf16Sink;B)I",
            "utf8ToUtf16Chunk(JJILio/questdb/std/str/Utf16Sink;)I",
            "utf8ToUtf16EscConsecutiveQuotes(JJLio/questdb/std/str/Utf16Sink;)Z",
            "utf8ToUtf16Z(JLio/questdb/std/str/Utf16Sink;)Z",
            "validateUtf8(Lio/questdb/std/str/Utf8Sequence;)I",
            "validateUtf8MultiByte(JJB)I"
    );
    private static final String LEGACY_PACKAGE_PREFIX = "io/questdb/legacy/";
    private static final String STR_CPY_CHAR_DESC = "(Lio/questdb/std/str/Utf8Sequence;IILio/questdb/std/str/Utf8Sink;)I";
    private static final String STR_CPY_NAME = "strCpy";
    // Abstract bitmask per stack/local slot:
    //   bit 63       : BYTE_OFFSET provenance (derived from Utf8Sequence.size())
    //   bits 0..62   : set of tracked fallible Utf8s call IDs flowing through this slot
    // Merging two CFG paths is exact bitwise OR (finite lattice height <= 64).
    private static final long TAG_BYTE_OFFSET = 1L << 63;
    private static final long TAG_CALL_MASK = ~TAG_BYTE_OFFSET;
    private static final long TAG_NONE = 0L;
    private static final String UTF16_SINK_OWNER = "io/questdb/std/str/Utf16Sink";
    private static final String UTF8S_OWNER = "io/questdb/std/str/Utf8s";
    private static final String UTF8_SEQUENCE_ROOT = "io/questdb/std/str/Utf8Sequence";
    private static final String VALIDATE_UTF8_DESC = "(Lio/questdb/std/str/Utf8Sequence;)I";
    private static final String VALIDATE_UTF8_NAME = "validateUtf8";

    @Test
    public void testAllowsValidFixtures() throws Exception {
        final List<String> violations = scanFixtureClasses(
                List.of(ValidFixtures.class, ValidValidatedStrCpyFixture.class)
        );
        Assert.assertTrue("expected no violations for valid fixtures, got: " + violations, violations.isEmpty());
    }

    @Test
    public void testProductionClassesEnforceUtf8sReturnAndUnitSafety() throws Exception {
        final Path codeLocation = codeSourcePath(ServerMain.class);
        final Map<String, List<String>> subTypes = new HashMap<>(2048);
        final List<ClassModel> candidateModels = new ArrayList<>(1024);
        final Set<String> outerClassesCallingValidateUtf8 = new HashSet<>();
        final int[] activeClassCount = new int[1];

        if (Files.isDirectory(codeLocation)) {
            loadClassHierarchyAndCandidates(codeLocation, subTypes, candidateModels, outerClassesCallingValidateUtf8, activeClassCount);
        } else {
            try (FileSystem jarFs = FileSystems.newFileSystem(codeLocation)) {
                for (Path root : jarFs.getRootDirectories()) {
                    loadClassHierarchyAndCandidates(root, subTypes, candidateModels, outerClassesCallingValidateUtf8, activeClassCount);
                }
            }
        }

        final Set<String> utf8SeqOwners = discoverSubtypes(subTypes, UTF8_SEQUENCE_ROOT);
        Assert.assertTrue(
                "expected to discover Utf8Sequence implementations, got: " + utf8SeqOwners,
                utf8SeqOwners.contains(UTF8_SEQUENCE_ROOT)
                        && utf8SeqOwners.contains("io/questdb/std/str/Utf8String")
                        && utf8SeqOwners.contains("io/questdb/std/str/DirectUtf8Sequence")
                        && utf8SeqOwners.contains("io/questdb/std/str/Utf8StringSink")
        );

        final List<String> violations = new ArrayList<>();
        for (int i = 0, n = candidateModels.size(); i < n; i++) {
            scanClassModel(candidateModels.get(i), utf8SeqOwners, outerClassesCallingValidateUtf8, violations);
        }

        Assert.assertTrue(
                "expected to scan questdb/core production classes at " + codeLocation + ", scanned=" + activeClassCount[0],
                activeClassCount[0] > 1000
        );
        if (!violations.isEmpty()) {
            Assert.fail(
                    "Found " + violations.size()
                            + " unsafe Utf8s call(s) in questdb/core:\n  "
                            + String.join("\n  ", violations)
            );
        }
    }

    @Test
    public void testRejectsInvalidFixtures() throws Exception {
        final List<String> violations = new ArrayList<>();
        violations.addAll(scanFixtureClasses(List.of(InvalidFixtures.class)));
        violations.addAll(scanFixtureClasses(List.of(InvalidAssertStrCpyWithoutValidateFixture.class)));

        final Map<String, List<String>> byKey = new HashMap<>();
        for (int i = 0, n = violations.size(); i < n; i++) {
            final String v = violations.get(i);
            final int space = v.indexOf(' ');
            final int bracket = v.indexOf(" [");
            Assert.assertTrue("malformed violation format: " + v, space > 0 && bracket > space);
            final int slash = v.lastIndexOf('/', space);
            final int dot = v.indexOf('.', Math.max(0, slash));
            final int colon = v.indexOf(':', dot + 1);
            Assert.assertTrue("malformed violation format: " + v, dot > 0 && colon > dot && colon < space);

            String ownerSimple = v.substring(slash + 1, dot);
            final int dollar = ownerSimple.lastIndexOf('$');
            if (dollar >= 0) {
                ownerSimple = ownerSimple.substring(dollar + 1);
            }
            final String methodName = v.substring(dot + 1, colon);
            final String tag = v.substring(bracket + 1);
            byKey.computeIfAbsent(ownerSimple + "." + methodName, k -> new ArrayList<>()).add(tag);
        }

        final Map<String, ExpectedViolation> expected = new LinkedHashMap<>();
        expected.put("InvalidFixtures.discardCopyValidUtf8Bytes", new ExpectedViolation(1, "[discarded-return=copyValidUtf8Bytes]"));
        expected.put("InvalidFixtures.discardStrCpy", new ExpectedViolation(1, "[discarded-return=strCpy]"));
        expected.put("InvalidFixtures.discardUtf8ToUtf16Chunk", new ExpectedViolation(1, "[discarded-return=utf8ToUtf16Chunk]"));
        expected.put("InvalidFixtures.discardUtf8ToUtf16Direct", new ExpectedViolation(1, "[discarded-return=utf8ToUtf16]"));
        expected.put("InvalidFixtures.discardUtf8ToUtf16EscQuotes", new ExpectedViolation(1, "[discarded-return=utf8ToUtf16EscConsecutiveQuotes]"));
        expected.put("InvalidFixtures.discardUtf8ToUtf16Range", new ExpectedViolation(1, "[discarded-return=utf8ToUtf16]"));
        expected.put("InvalidFixtures.discardUtf8ToUtf16Seq", new ExpectedViolation(1, "[discarded-return=utf8ToUtf16]"));
        expected.put("InvalidFixtures.discardUtf8ToUtf16Z", new ExpectedViolation(1, "[discarded-return=utf8ToUtf16Z]"));
        expected.put("InvalidFixtures.discardValidateUtf8", new ExpectedViolation(1, "[discarded-return=validateUtf8]"));
        expected.put("InvalidFixtures.deadLocalUtf8ToUtf16", new ExpectedViolation(1, "[discarded-return=utf8ToUtf16]"));
        expected.put("InvalidFixtures.overwrittenLocalUtf8ToUtf16", new ExpectedViolation(1, "[discarded-return=utf8ToUtf16]"));
        expected.put("InvalidFixtures.assertOnlyUtf8ToUtf16", new ExpectedViolation(1, "[assert-only-return=utf8ToUtf16]"));
        expected.put("InvalidFixtures.assertOnlyUtf8ToUtf16InWhileLoop", new ExpectedViolation(1, "[assert-only-return=utf8ToUtf16]"));
        expected.put("InvalidFixtures.voidMethodRefUtf8ToUtf16", new ExpectedViolation(1, "[void-adapted-ref=utf8ToUtf16]"));
        expected.put("InvalidFixtures.byteOffsetCharLoInStrCpy", new ExpectedViolation(1, "[byte-offset-in-char-strCpy]"));
        expected.put("InvalidFixtures.byteOffsetCharHiInStrCpy", new ExpectedViolation(1, "[byte-offset-in-char-strCpy]"));
        expected.put("InvalidFixtures.derivedByteOffsetInStrCpy", new ExpectedViolation(1, "[byte-offset-in-char-strCpy]"));
        expected.put("InvalidAssertStrCpyWithoutValidateFixture.assertOnlyStrCpyWithoutValidate", new ExpectedViolation(1, "[assert-only-return=strCpy]"));

        for (Map.Entry<String, ExpectedViolation> e : expected.entrySet()) {
            final List<String> actual = byKey.remove(e.getKey());
            Assert.assertNotNull("missing expected violation for " + e.getKey() + "; all=" + violations, actual);
            Assert.assertEquals("unexpected violation count for " + e.getKey() + ": " + actual, e.getValue().count, actual.size());
            for (int i = 0, n = actual.size(); i < n; i++) {
                Assert.assertTrue(
                        "unexpected tag for " + e.getKey() + ": " + actual.get(i),
                        actual.get(i).startsWith(e.getValue().tagPrefix)
                );
            }
        }
        Assert.assertTrue("unexpected extra fixture violations: " + byKey, byKey.isEmpty());
    }

    private static void analyzeMethod(
            String owner,
            MethodModel method,
            CodeModel code,
            Set<String> utf8SeqOwners,
            boolean hasValidateUtf8,
            List<String> violations
    ) {
        final List<Instruction> insns = new ArrayList<>();
        final int[] lineAt = new int[code.elementList().size() + 1];
        final Map<Label, Integer> labelToIndex = new HashMap<>();
        final List<ExceptionCatch> catches = new ArrayList<>();

        int currentLine = -1;
        for (CodeElement el : code.elementList()) {
            if (el instanceof LineNumber ln) {
                currentLine = ln.line();
            } else if (el instanceof LabelTarget lt) {
                labelToIndex.put(lt.label(), insns.size());
            } else if (el instanceof ExceptionCatch ec) {
                catches.add(ec);
            } else if (el instanceof Instruction insn) {
                lineAt[insns.size()] = currentLine;
                insns.add(insn);
            }
        }
        if (insns.isEmpty()) {
            return;
        }

        // Identify fallible Utf8s calls and map each to a sequential callId (0..callCount-1).
        final int n = insns.size();
        final int[] callIdAt = new int[n];
        Arrays.fill(callIdAt, -1);
        final List<TrackedCall> trackedCalls = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            final Instruction insn = insns.get(i);
            if (insn instanceof InvokeInstruction inv
                    && inv.opcode() == Opcode.INVOKESTATIC
                    && UTF8S_OWNER.equals(inv.owner().asInternalName())) {
                final String sig = inv.name().stringValue() + inv.type().stringValue();
                if (FALLIBLE_UTF8S_METHODS.contains(sig)) {
                    callIdAt[i] = trackedCalls.size();
                    trackedCalls.add(new TrackedCall(
                            i,
                            lineAt[i],
                            inv.name().stringValue(),
                            inv.type().stringValue(),
                            STR_CPY_NAME.equals(inv.name().stringValue()) && STR_CPY_CHAR_DESC.equals(inv.type().stringValue())
                    ));
                }
            } else if (insn instanceof InvokeDynamicInstruction indy) {
                checkInvokeDynamic(owner, method, lineAt[i], indy, violations);
            }
        }

        if (trackedCalls.isEmpty()) {
            return;
        }
        Assert.assertTrue(
                "too many fallible Utf8s calls in single method " + owner + "." + method.methodName().stringValue()
                        + ": " + trackedCalls.size(),
                trackedCalls.size() <= 63
        );

        // Mark instructions unreachable when $assertionsDisabled == true (-da) via exact CFG
        // reachability, handling javac branch-to-goto folding in loops and if/else blocks.
        final boolean[] inAssertBlock = findAssertOnlyInstructions(insns, labelToIndex, catches);

        final int maxLocals = (code instanceof CodeAttribute ca) ? ca.maxLocals() : 64;
        final int maxStack = (code instanceof CodeAttribute ca) ? ca.maxStack() : 64;

        final Frame[] entryFrames = new Frame[n];
        final Deque<Integer> worklist = new ArrayDeque<>();

        final Frame initial = new Frame(maxLocals, Math.max(maxStack, 16));
        entryFrames[0] = initial;
        worklist.add(0);

        final boolean[] usedNonAssert = new boolean[trackedCalls.size()];
        final boolean[] usedInAssert = new boolean[trackedCalls.size()];
        final boolean[] byteOffsetInStrCpy = new boolean[trackedCalls.size()];

        while (!worklist.isEmpty()) {
            final int pc = worklist.removeFirst();
            final Frame frame = entryFrames[pc].copy();
            final Instruction insn = insns.get(pc);
            final boolean isAssert = inAssertBlock[pc];

            // Record consumption of tracked call results BEFORE mutating the frame.
            recordUses(insn, pc, callIdAt, isAssert, frame, usedNonAssert, usedInAssert, byteOffsetInStrCpy);

            // Step the abstract interpreter.
            final boolean isFallThrough = stepInstruction(insn, pc, callIdAt, utf8SeqOwners, frame);

            // Propagate to normal successors.
            if (insn instanceof BranchInstruction br) {
                final Integer target = labelToIndex.get(br.target());
                if (target != null && target < n) {
                    mergeInto(target, frame, entryFrames, worklist);
                }
                if (isFallThrough && pc + 1 < n) {
                    mergeInto(pc + 1, frame, entryFrames, worklist);
                }
            } else if (insn instanceof TableSwitchInstruction ts) {
                propagateSwitch(ts.defaultTarget(), ts.cases(), labelToIndex, n, frame, entryFrames, worklist);
            } else if (insn instanceof LookupSwitchInstruction ls) {
                propagateSwitch(ls.defaultTarget(), ls.cases(), labelToIndex, n, frame, entryFrames, worklist);
            } else if (isFallThrough && pc + 1 < n) {
                mergeInto(pc + 1, frame, entryFrames, worklist);
            }

            // Propagate locals to matching exception handlers.
            for (int c = 0, cn = catches.size(); c < cn; c++) {
                final ExceptionCatch ec = catches.get(c);
                final Integer tryStart = labelToIndex.get(ec.tryStart());
                final Integer tryEnd = labelToIndex.get(ec.tryEnd());
                final Integer handler = labelToIndex.get(ec.handler());
                if (tryStart != null && tryEnd != null && handler != null && pc >= tryStart && pc < tryEnd && handler < n) {
                    final Frame handlerFrame = frame.forExceptionHandler();
                    mergeInto(handler, handlerFrame, entryFrames, worklist);
                }
            }
        }

        final String methodName = method.methodName().stringValue();
        final String methodDesc = method.methodType().stringValue();
        for (int id = 0, cn = trackedCalls.size(); id < cn; id++) {
            final TrackedCall call = trackedCalls.get(id);
            if (byteOffsetInStrCpy[id]) {
                violations.add(owner + "." + methodName + ":" + call.line + " " + methodDesc + " [byte-offset-in-char-strCpy]");
            }
            if (!usedNonAssert[id]) {
                if (usedInAssert[id]) {
                    if (!(call.isCharStrCpy && hasValidateUtf8)) {
                        violations.add(owner + "." + methodName + ":" + call.line + " " + methodDesc + " [assert-only-return=" + call.name + "]");
                    }
                } else {
                    violations.add(owner + "." + methodName + ":" + call.line + " " + methodDesc + " [discarded-return=" + call.name + "]");
                }
            }
        }
    }

    private static void checkInvokeDynamic(
            String owner,
            MethodModel method,
            int line,
            InvokeDynamicInstruction indy,
            List<String> violations
    ) {
        final DynamicCallSiteDesc desc = indy.invokedynamic().asSymbol();
        if (!(desc.bootstrapMethod() instanceof DirectMethodHandleDesc bsm)
                || !"java/lang/invoke/LambdaMetafactory".equals(toInternalName(bsm.owner()))) {
            return;
        }
        final ConstantDesc[] args = desc.bootstrapArgs();
        if (args.length < 2) {
            return;
        }
        if (!(args[0] instanceof MethodTypeDesc samType) || !(args[1] instanceof DirectMethodHandleDesc impl)) {
            return;
        }
        if (!"V".equals(samType.returnType().descriptorString())) {
            return;
        }
        if (UTF8S_OWNER.equals(toInternalName(impl.owner()))) {
            final String sig = impl.methodName() + impl.lookupDescriptor();
            if (FALLIBLE_UTF8S_METHODS.contains(sig)) {
                violations.add(
                        owner + "." + method.methodName().stringValue() + ":" + line + " "
                                + method.methodType().stringValue()
                                + " [void-adapted-ref=" + impl.methodName() + "]"
                );
            }
        }
    }

    private static Path codeSourcePath(Class<?> clazz) throws URISyntaxException {
        final CodeSource cs = clazz.getProtectionDomain().getCodeSource();
        Assert.assertNotNull("missing CodeSource for " + clazz.getName(), cs);
        final URL location = cs.getLocation();
        Assert.assertNotNull("missing CodeSource URL for " + clazz.getName(), location);
        return Path.of(location.toURI());
    }

    private static Set<String> discoverSubtypes(Map<String, List<String>> subTypes, String root) {
        final Set<String> result = new HashSet<>();
        final Deque<String> queue = new ArrayDeque<>();
        result.add(root);
        queue.add(root);
        while (!queue.isEmpty()) {
            final String cur = queue.removeFirst();
            final List<String> children = subTypes.get(cur);
            if (children != null) {
                for (int i = 0, n = children.size(); i < n; i++) {
                    final String child = children.get(i);
                    if (result.add(child)) {
                        queue.add(child);
                    }
                }
            }
        }
        return result;
    }

    private static void enqueueReachable(int target, int n, boolean[] reachable, Deque<Integer> queue) {
        if (target >= 0 && target < n && !reachable[target]) {
            reachable[target] = true;
            queue.add(target);
        }
    }

    private static boolean[] findAssertOnlyInstructions(
            List<Instruction> insns,
            Map<Label, Integer> labelToIndex,
            List<ExceptionCatch> catches
    ) {
        final int n = insns.size();
        final boolean[] reachableUnderDa = new boolean[n];
        final Deque<Integer> queue = new ArrayDeque<>();
        enqueueReachable(0, n, reachableUnderDa, queue);

        while (!queue.isEmpty()) {
            final int pc = queue.removeFirst();
            final Instruction insn = insns.get(pc);
            final boolean isAssertBranch = pc > 0 && isAssertionsDisabledLoad(insns.get(pc - 1));

            if (insn instanceof BranchInstruction br) {
                final Integer target = labelToIndex.get(br.target());
                if (isAssertBranch && br.opcode() == Opcode.IFNE) {
                    // Under -da ($assertionsDisabled == true), IFNE always jumps to target.
                    if (target != null) {
                        enqueueReachable(target, n, reachableUnderDa, queue);
                    }
                } else if (isAssertBranch && br.opcode() == Opcode.IFEQ) {
                    // Under -da ($assertionsDisabled == true), IFEQ never jumps to target.
                    enqueueReachable(pc + 1, n, reachableUnderDa, queue);
                } else {
                    if (target != null) {
                        enqueueReachable(target, n, reachableUnderDa, queue);
                    }
                    if (br.opcode() != Opcode.GOTO && br.opcode() != Opcode.GOTO_W) {
                        enqueueReachable(pc + 1, n, reachableUnderDa, queue);
                    }
                }
            } else if (insn instanceof TableSwitchInstruction ts) {
                final Integer defIdx = labelToIndex.get(ts.defaultTarget());
                if (defIdx != null) {
                    enqueueReachable(defIdx, n, reachableUnderDa, queue);
                }
                for (int i = 0, cn = ts.cases().size(); i < cn; i++) {
                    final Integer caseIdx = labelToIndex.get(ts.cases().get(i).target());
                    if (caseIdx != null) {
                        enqueueReachable(caseIdx, n, reachableUnderDa, queue);
                    }
                }
            } else if (insn instanceof LookupSwitchInstruction ls) {
                final Integer defIdx = labelToIndex.get(ls.defaultTarget());
                if (defIdx != null) {
                    enqueueReachable(defIdx, n, reachableUnderDa, queue);
                }
                for (int i = 0, cn = ls.cases().size(); i < cn; i++) {
                    final Integer caseIdx = labelToIndex.get(ls.cases().get(i).target());
                    if (caseIdx != null) {
                        enqueueReachable(caseIdx, n, reachableUnderDa, queue);
                    }
                }
            } else if (!(insn instanceof ReturnInstruction || insn instanceof ThrowInstruction || insn instanceof DiscontinuedInstruction)) {
                enqueueReachable(pc + 1, n, reachableUnderDa, queue);
            }

            for (int c = 0, cn = catches.size(); c < cn; c++) {
                final ExceptionCatch ec = catches.get(c);
                final Integer tryStart = labelToIndex.get(ec.tryStart());
                final Integer tryEnd = labelToIndex.get(ec.tryEnd());
                final Integer handler = labelToIndex.get(ec.handler());
                if (tryStart != null && tryEnd != null && handler != null && pc >= tryStart && pc < tryEnd) {
                    enqueueReachable(handler, n, reachableUnderDa, queue);
                }
            }
        }

        final boolean[] assertOnly = new boolean[n];
        for (int i = 0; i < n; i++) {
            assertOnly[i] = !reachableUnderDa[i];
        }
        return assertOnly;
    }

    private static boolean hasUtf8sReference(ConstantPool cp) {
        for (int i = 1, n = cp.size(); i < n; ) {
            final PoolEntry entry = cp.entryByIndex(i);
            if (entry instanceof ClassEntry ce && UTF8S_OWNER.equals(ce.asInternalName())) {
                return true;
            }
            if (entry instanceof Utf8Entry ue && UTF8S_OWNER.equals(ue.stringValue())) {
                return true;
            }
            i += entry.width();
        }
        return false;
    }

    private static boolean hasValidateUtf8Call(ConstantPool cp) {
        boolean hasUtf8s = false;
        boolean hasValidate = false;
        for (int i = 1, n = cp.size(); i < n; ) {
            final PoolEntry entry = cp.entryByIndex(i);
            if (entry instanceof ClassEntry ce && UTF8S_OWNER.equals(ce.asInternalName())) {
                hasUtf8s = true;
            } else if (entry instanceof NameAndTypeEntry nat
                    && VALIDATE_UTF8_NAME.equals(nat.name().stringValue())
                    && VALIDATE_UTF8_DESC.equals(nat.type().stringValue())) {
                hasValidate = true;
            }
            i += entry.width();
        }
        return hasUtf8s && hasValidate;
    }

    private static boolean isAssertionsDisabledLoad(Instruction insn) {
        return insn instanceof FieldInstruction fi
                && fi.opcode() == Opcode.GETSTATIC
                && "$assertionsDisabled".equals(fi.name().stringValue())
                && "Z".equals(fi.type().stringValue());
    }

    private static void loadClassHierarchyAndCandidates(
            Path root,
            Map<String, List<String>> subTypes,
            List<ClassModel> candidateModels,
            Set<String> outerClassesCallingValidateUtf8,
            int[] activeClassCount
    ) throws IOException {
        try (Stream<Path> walk = Files.walk(root)) {
            walk.filter(p -> p.toString().endsWith(".class")).forEach(path -> {
                try {
                    final byte[] bytes = Files.readAllBytes(path);
                    final ClassModel cm = CLASS_FILE.parse(bytes);
                    final String internalName = cm.thisClass().asInternalName();
                    if (internalName.startsWith(LEGACY_PACKAGE_PREFIX)) {
                        return;
                    }
                    activeClassCount[0]++;
                    cm.superclass().ifPresent(sc ->
                            subTypes.computeIfAbsent(sc.asInternalName(), k -> new ArrayList<>()).add(internalName));
                    for (ClassEntry iface : cm.interfaces()) {
                        subTypes.computeIfAbsent(iface.asInternalName(), k -> new ArrayList<>()).add(internalName);
                    }
                    if (hasValidateUtf8Call(cm.constantPool())) {
                        outerClassesCallingValidateUtf8.add(outerClassName(internalName));
                    }
                    if (hasUtf8sReference(cm.constantPool())) {
                        candidateModels.add(cm);
                    }
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
        }
    }

    private static void loadClassHierarchyOnly(Path root, Map<String, List<String>> subTypes) throws IOException {
        try (Stream<Path> walk = Files.walk(root)) {
            walk.filter(p -> p.toString().endsWith(".class")).forEach(path -> {
                try {
                    final ClassModel cm = CLASS_FILE.parse(Files.readAllBytes(path));
                    final String internalName = cm.thisClass().asInternalName();
                    if (internalName.startsWith(LEGACY_PACKAGE_PREFIX)) {
                        return;
                    }
                    cm.superclass().ifPresent(sc ->
                            subTypes.computeIfAbsent(sc.asInternalName(), k -> new ArrayList<>()).add(internalName));
                    for (ClassEntry iface : cm.interfaces()) {
                        subTypes.computeIfAbsent(iface.asInternalName(), k -> new ArrayList<>()).add(internalName);
                    }
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            });
        }
    }

    private static void markConsumed(long tag, boolean isAssert, boolean[] usedNonAssert, boolean[] usedInAssert) {
        long calls = tag & TAG_CALL_MASK;
        while (calls != 0L) {
            final int id = Long.numberOfTrailingZeros(calls);
            if (isAssert) {
                usedInAssert[id] = true;
            } else {
                usedNonAssert[id] = true;
            }
            calls &= calls - 1L;
        }
    }

    private static void mergeInto(int target, Frame frame, Frame[] entryFrames, Deque<Integer> worklist) {
        final Frame existing = entryFrames[target];
        if (existing == null) {
            entryFrames[target] = frame.copy();
            worklist.add(target);
        } else if (existing.mergeFrom(frame)) {
            worklist.add(target);
        }
    }

    private static String outerClassName(String internalName) {
        final int dollar = internalName.indexOf('$');
        return dollar >= 0 ? internalName.substring(0, dollar) : internalName;
    }

    private static void propagateSwitch(
            Label defaultTarget,
            List<SwitchCase> cases,
            Map<Label, Integer> labelToIndex,
            int n,
            Frame frame,
            Frame[] entryFrames,
            Deque<Integer> worklist
    ) {
        final Integer defIdx = labelToIndex.get(defaultTarget);
        if (defIdx != null && defIdx < n) {
            mergeInto(defIdx, frame, entryFrames, worklist);
        }
        for (int i = 0, cn = cases.size(); i < cn; i++) {
            final Integer caseIdx = labelToIndex.get(cases.get(i).target());
            if (caseIdx != null && caseIdx < n) {
                mergeInto(caseIdx, frame, entryFrames, worklist);
            }
        }
    }

    private static void recordUses(
            Instruction insn,
            int pc,
            int[] callIdAt,
            boolean isAssert,
            Frame frame,
            boolean[] usedNonAssert,
            boolean[] usedInAssert,
            boolean[] byteOffsetInStrCpy
    ) {
        if (insn instanceof StackInstruction || insn instanceof StoreInstruction || insn instanceof LoadInstruction || insn instanceof NopInstruction) {
            // Stack shuffling and local moves do not inspect or consume a return value.
            return;
        }
        if (insn instanceof BranchInstruction br) {
            switch (br.opcode()) {
                case IFEQ, IFNE, IFLT, IFGE, IFGT, IFLE, IFNULL, IFNONNULL ->
                        markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
                case IF_ICMPEQ, IF_ICMPNE, IF_ICMPLT, IF_ICMPGE, IF_ICMPGT, IF_ICMPLE, IF_ACMPEQ, IF_ACMPNE -> {
                    markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
                    markConsumed(frame.peek(1), isAssert, usedNonAssert, usedInAssert);
                }
                default -> {
                    // GOTO / GOTO_W consume nothing.
                }
            }
        } else if (insn instanceof TableSwitchInstruction || insn instanceof LookupSwitchInstruction) {
            markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
        } else if (insn instanceof ReturnInstruction ret) {
            if (ret.typeKind() != TypeKind.VOID) {
                markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
            }
        } else if (insn instanceof FieldInstruction fi) {
            if (fi.opcode() == Opcode.PUTSTATIC || fi.opcode() == Opcode.PUTFIELD) {
                final int slots = slotCount(fi.typeSymbol());
                markConsumed(frame.peek(slots - 1), isAssert, usedNonAssert, usedInAssert);
            }
        } else if (insn instanceof InvokeInstruction inv) {
            final MethodTypeDesc mtd = inv.typeSymbol();
            final int paramCount = mtd.parameterCount();
            int offset = 0;
            for (int p = paramCount - 1; p >= 0; p--) {
                final int slots = slotCount(mtd.parameterType(p));
                final long tag = frame.peek(offset + slots - 1);
                markConsumed(tag, isAssert, usedNonAssert, usedInAssert);
                if (callIdAt[pc] >= 0
                        && STR_CPY_NAME.equals(inv.name().stringValue())
                        && STR_CPY_CHAR_DESC.equals(inv.type().stringValue())
                        && (p == 1 || p == 2)
                        && (tag & TAG_BYTE_OFFSET) != 0L) {
                    byteOffsetInStrCpy[callIdAt[pc]] = true;
                }
                offset += slots;
            }
        } else if (insn instanceof InvokeDynamicInstruction indy) {
            final MethodTypeDesc mtd = indy.typeSymbol();
            int offset = 0;
            for (int p = mtd.parameterCount() - 1; p >= 0; p--) {
                final int slots = slotCount(mtd.parameterType(p));
                markConsumed(frame.peek(offset + slots - 1), isAssert, usedNonAssert, usedInAssert);
                offset += slots;
            }
        } else if (insn instanceof OperatorInstruction op) {
            switch (op.opcode()) {
                case INEG -> markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
                case IADD, ISUB, IMUL, IDIV, IREM, ISHL, ISHR, IUSHR, IAND, IOR, IXOR -> {
                    markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
                    markConsumed(frame.peek(1), isAssert, usedNonAssert, usedInAssert);
                }
                default -> {
                    // Long/float/double operators never take boolean/int return values directly.
                }
            }
        } else if (insn instanceof ConvertInstruction conv) {
            if (conv.fromType() == TypeKind.INT) {
                markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
            }
        } else if (insn instanceof ArrayStoreInstruction as) {
            final int valSlots = slotCount(as.typeKind());
            markConsumed(frame.peek(valSlots - 1), isAssert, usedNonAssert, usedInAssert);
            markConsumed(frame.peek(valSlots), isAssert, usedNonAssert, usedInAssert);
        } else if (insn instanceof ArrayLoadInstruction) {
            markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
        } else if (insn instanceof IncrementInstruction inc) {
            markConsumed(frame.getLocal(inc.slot()), isAssert, usedNonAssert, usedInAssert);
        } else if (insn instanceof NewPrimitiveArrayInstruction || insn instanceof NewReferenceArrayInstruction) {
            markConsumed(frame.peek(0), isAssert, usedNonAssert, usedInAssert);
        } else if (insn instanceof NewMultiArrayInstruction nma) {
            for (int d = 0; d < nma.dimensions(); d++) {
                markConsumed(frame.peek(d), isAssert, usedNonAssert, usedInAssert);
            }
        }
    }

    private static void scanClassModel(
            ClassModel cm,
            Set<String> utf8SeqOwners,
            Set<String> outerClassesCallingValidateUtf8,
            List<String> violations
    ) {
        final String owner = cm.thisClass().asInternalName();
        final boolean hasValidateUtf8 = outerClassesCallingValidateUtf8.contains(outerClassName(owner));
        for (MethodModel method : cm.methods()) {
            if (UTF16_SINK_OWNER.equals(owner)
                    && ALLOWLISTED_UTF16_SINK_METHODS.contains(method.methodName().stringValue() + method.methodType().stringValue())) {
                continue;
            }
            final Optional<CodeModel> codeOpt = method.code();
            if (codeOpt.isPresent()) {
                analyzeMethod(owner, method, codeOpt.get(), utf8SeqOwners, hasValidateUtf8, violations);
            }
        }
    }

    private static List<String> scanFixtureClasses(List<Class<?>> fixtureClasses) throws Exception {
        final Map<String, List<String>> subTypes = new HashMap<>();
        // Register the production Utf8Sequence hierarchy needed by fixtures.
        final Path prodRoot = codeSourcePath(ServerMain.class);
        if (Files.isDirectory(prodRoot)) {
            loadClassHierarchyOnly(prodRoot, subTypes);
        } else {
            try (FileSystem jarFs = FileSystems.newFileSystem(prodRoot)) {
                for (Path root : jarFs.getRootDirectories()) {
                    loadClassHierarchyOnly(root, subTypes);
                }
            }
        }

        final List<ClassModel> models = new ArrayList<>();
        final Set<String> outerClassesCallingValidateUtf8 = new HashSet<>();
        for (int i = 0, n = fixtureClasses.size(); i < n; i++) {
            final Class<?> cls = fixtureClasses.get(i);
            final Path root = codeSourcePath(cls);
            final String rel = cls.getName().replace('.', File.separatorChar) + ".class";
            final byte[] bytes = Files.readAllBytes(root.resolve(rel));
            final ClassModel cm = CLASS_FILE.parse(bytes);
            models.add(cm);
            if (hasValidateUtf8Call(cm.constantPool())) {
                outerClassesCallingValidateUtf8.add(outerClassName(cm.thisClass().asInternalName()));
            }
        }

        final Set<String> utf8SeqOwners = discoverSubtypes(subTypes, UTF8_SEQUENCE_ROOT);
        final List<String> violations = new ArrayList<>();
        for (int i = 0, n = models.size(); i < n; i++) {
            scanClassModel(models.get(i), utf8SeqOwners, outerClassesCallingValidateUtf8, violations);
        }
        return violations;
    }

    private static int slotCount(ClassDesc desc) {
        final String d = desc.descriptorString();
        return ("J".equals(d) || "D".equals(d)) ? 2 : 1;
    }

    private static int slotCount(TypeKind tk) {
        return (tk == TypeKind.LONG || tk == TypeKind.DOUBLE) ? 2 : 1;
    }

    private static boolean stepInstruction(
            Instruction insn,
            int pc,
            int[] callIdAt,
            Set<String> utf8SeqOwners,
            Frame frame
    ) {
        switch (insn) {
            case ConstantInstruction ci -> {
                final int slots = slotCount(ci.typeKind());
                frame.pushSlots(slots, TAG_NONE);
                return true;
            }
            case LoadInstruction li -> {
                final int slots = slotCount(li.typeKind());
                if (slots == 1) {
                    frame.push(frame.getLocal(li.slot()));
                } else {
                    frame.pushSlots(2, TAG_NONE);
                }
                return true;
            }
            case StoreInstruction si -> {
                final int slots = slotCount(si.typeKind());
                if (slots == 1) {
                    frame.setLocal(si.slot(), frame.pop());
                } else {
                    frame.popSlots(2);
                    frame.setLocal(si.slot(), TAG_NONE);
                    frame.setLocal(si.slot() + 1, TAG_NONE);
                }
                return true;
            }
            case IncrementInstruction inc -> {
                // IINC preserves BYTE_OFFSET provenance and clears tracked call bits (already marked consumed).
                frame.setLocal(inc.slot(), frame.getLocal(inc.slot()) & TAG_BYTE_OFFSET);
                return true;
            }
            case ArrayLoadInstruction al -> {
                frame.popSlots(2);
                frame.pushSlots(slotCount(al.typeKind()), TAG_NONE);
                return true;
            }
            case ArrayStoreInstruction as -> {
                frame.popSlots(2 + slotCount(as.typeKind()));
                return true;
            }
            case StackInstruction st -> {
                switch (st.opcode()) {
                    case POP -> frame.pop();
                    case POP2 -> frame.popSlots(2);
                    case DUP -> {
                        final long v = frame.peek(0);
                        frame.push(v);
                    }
                    case DUP_X1 -> {
                        final long v1 = frame.pop();
                        final long v2 = frame.pop();
                        frame.push(v1);
                        frame.push(v2);
                        frame.push(v1);
                    }
                    case DUP_X2 -> {
                        final long v1 = frame.pop();
                        final long v2 = frame.pop();
                        final long v3 = frame.pop();
                        frame.push(v1);
                        frame.push(v3);
                        frame.push(v2);
                        frame.push(v1);
                    }
                    case DUP2 -> {
                        final long v1 = frame.peek(0);
                        final long v2 = frame.peek(1);
                        frame.push(v2);
                        frame.push(v1);
                    }
                    case DUP2_X1 -> {
                        final long v1 = frame.pop();
                        final long v2 = frame.pop();
                        final long v3 = frame.pop();
                        frame.push(v2);
                        frame.push(v1);
                        frame.push(v3);
                        frame.push(v2);
                        frame.push(v1);
                    }
                    case DUP2_X2 -> {
                        final long v1 = frame.pop();
                        final long v2 = frame.pop();
                        final long v3 = frame.pop();
                        final long v4 = frame.pop();
                        frame.push(v2);
                        frame.push(v1);
                        frame.push(v4);
                        frame.push(v3);
                        frame.push(v2);
                        frame.push(v1);
                    }
                    case SWAP -> {
                        final long v1 = frame.pop();
                        final long v2 = frame.pop();
                        frame.push(v1);
                        frame.push(v2);
                    }
                    default -> {
                        // Unreachable for StackInstruction.
                    }
                }
                return true;
            }
            case OperatorInstruction op -> {
                switch (op.opcode()) {
                    case INEG -> {
                        final long v = frame.pop();
                        frame.push(v & TAG_BYTE_OFFSET);
                    }
                    case IADD, ISUB, IMUL, IDIV, IREM, ISHL, ISHR, IUSHR, IAND, IOR, IXOR -> {
                        final long b = frame.pop();
                        final long a = frame.pop();
                        frame.push((a | b) & TAG_BYTE_OFFSET);
                    }
                    case LNEG, DNEG -> {
                        frame.popSlots(2);
                        frame.pushSlots(2, TAG_NONE);
                    }
                    case FNEG, ARRAYLENGTH -> {
                        frame.pop();
                        frame.push(TAG_NONE);
                    }
                    case LADD, LSUB, LMUL, LDIV, LREM, LAND, LOR, LXOR, DADD, DSUB, DMUL, DDIV, DREM -> {
                        frame.popSlots(4);
                        frame.pushSlots(2, TAG_NONE);
                    }
                    case LSHL, LSHR, LUSHR -> {
                        frame.popSlots(3);
                        frame.pushSlots(2, TAG_NONE);
                    }
                    case FADD, FSUB, FMUL, FDIV, FREM, FCMPL, FCMPG -> {
                        frame.popSlots(2);
                        frame.push(TAG_NONE);
                    }
                    case LCMP, DCMPL, DCMPG -> {
                        frame.popSlots(4);
                        frame.push(TAG_NONE);
                    }
                    default -> {
                        // Other operators do not apply.
                    }
                }
                return true;
            }
            case ConvertInstruction conv -> {
                frame.popSlots(slotCount(conv.fromType()));
                frame.pushSlots(slotCount(conv.toType()), TAG_NONE);
                return true;
            }
            case BranchInstruction br -> {
                switch (br.opcode()) {
                    case IFEQ, IFNE, IFLT, IFGE, IFGT, IFLE, IFNULL, IFNONNULL -> {
                        frame.pop();
                        return true;
                    }
                    case IF_ICMPEQ, IF_ICMPNE, IF_ICMPLT, IF_ICMPGE, IF_ICMPGT, IF_ICMPLE, IF_ACMPEQ, IF_ACMPNE -> {
                        frame.popSlots(2);
                        return true;
                    }
                    case GOTO, GOTO_W -> {
                        return false;
                    }
                    default -> {
                        return true;
                    }
                }
            }
            case TableSwitchInstruction ignored -> {
                frame.pop();
                return false;
            }
            case LookupSwitchInstruction ignored -> {
                frame.pop();
                return false;
            }
            case ReturnInstruction ret -> {
                if (ret.typeKind() != TypeKind.VOID) {
                    frame.popSlots(slotCount(ret.typeKind()));
                }
                return false;
            }
            case ThrowInstruction ignored -> {
                frame.pop();
                return false;
            }
            case FieldInstruction fi -> {
                final int slots = slotCount(fi.typeSymbol());
                switch (fi.opcode()) {
                    case GETSTATIC -> frame.pushSlots(slots, TAG_NONE);
                    case PUTSTATIC -> frame.popSlots(slots);
                    case GETFIELD -> {
                        frame.pop();
                        frame.pushSlots(slots, TAG_NONE);
                    }
                    case PUTFIELD -> frame.popSlots(1 + slots);
                    default -> {
                        // Unreachable.
                    }
                }
                return true;
            }
            case InvokeInstruction inv -> {
                final MethodTypeDesc mtd = inv.typeSymbol();
                int argSlots = inv.opcode() == Opcode.INVOKESTATIC ? 0 : 1;
                for (int i = 0, pn = mtd.parameterCount(); i < pn; i++) {
                    argSlots += slotCount(mtd.parameterType(i));
                }
                frame.popSlots(argSlots);
                final ClassDesc ret = mtd.returnType();
                if (!"V".equals(ret.descriptorString())) {
                    final int retSlots = slotCount(ret);
                    if (callIdAt[pc] >= 0) {
                        frame.push(1L << callIdAt[pc]);
                    } else if (inv.opcode() != Opcode.INVOKESTATIC
                            && "size".equals(inv.name().stringValue())
                            && "()I".equals(inv.type().stringValue())
                            && utf8SeqOwners.contains(inv.owner().asInternalName())) {
                        frame.push(TAG_BYTE_OFFSET);
                    } else {
                        frame.pushSlots(retSlots, TAG_NONE);
                    }
                }
                return true;
            }
            case InvokeDynamicInstruction indy -> {
                final MethodTypeDesc mtd = indy.typeSymbol();
                int argSlots = 0;
                for (int i = 0, pn = mtd.parameterCount(); i < pn; i++) {
                    argSlots += slotCount(mtd.parameterType(i));
                }
                frame.popSlots(argSlots);
                final ClassDesc ret = mtd.returnType();
                if (!"V".equals(ret.descriptorString())) {
                    frame.pushSlots(slotCount(ret), TAG_NONE);
                }
                return true;
            }
            case NewObjectInstruction ignored -> {
                frame.push(TAG_NONE);
                return true;
            }
            case NewPrimitiveArrayInstruction ignored -> {
                frame.pop();
                frame.push(TAG_NONE);
                return true;
            }
            case NewReferenceArrayInstruction ignored -> {
                frame.pop();
                frame.push(TAG_NONE);
                return true;
            }
            case NewMultiArrayInstruction nma -> {
                frame.popSlots(nma.dimensions());
                frame.push(TAG_NONE);
                return true;
            }
            case TypeCheckInstruction ignored -> {
                frame.pop();
                frame.push(TAG_NONE);
                return true;
            }
            case MonitorInstruction ignored -> {
                frame.pop();
                return true;
            }
            case NopInstruction ignored -> {
                return true;
            }
            case DiscontinuedInstruction di -> {
                if (di instanceof DiscontinuedInstruction.JsrInstruction) {
                    frame.push(TAG_NONE);
                }
                return false;
            }
            default -> {
                return true;
            }
        }
    }

    private static String toInternalName(ClassDesc desc) {
        final String d = desc.descriptorString();
        if (d.startsWith("L") && d.endsWith(";")) {
            return d.substring(1, d.length() - 1);
        }
        return d;
    }

    private record ExpectedViolation(int count, String tagPrefix) {
    }

    private static final class Frame {
        private long[] locals;
        private int sp;
        private long[] stack;

        private Frame(int maxLocals, int maxStack) {
            this.locals = new long[Math.max(maxLocals, 4)];
            this.stack = new long[Math.max(maxStack, 8)];
            this.sp = 0;
        }

        private Frame copy() {
            final Frame f = new Frame(locals.length, stack.length);
            System.arraycopy(locals, 0, f.locals, 0, locals.length);
            System.arraycopy(stack, 0, f.stack, 0, sp);
            f.sp = sp;
            return f;
        }

        private Frame forExceptionHandler() {
            final Frame f = new Frame(locals.length, stack.length);
            System.arraycopy(locals, 0, f.locals, 0, locals.length);
            f.stack[0] = TAG_NONE;
            f.sp = 1;
            return f;
        }

        private long getLocal(int slot) {
            return slot < locals.length ? locals[slot] : TAG_NONE;
        }

        private boolean mergeFrom(Frame other) {
            boolean isChanged = false;
            if (other.locals.length > locals.length) {
                locals = Arrays.copyOf(locals, other.locals.length);
            }
            for (int i = 0, n = other.locals.length; i < n; i++) {
                final long merged = locals[i] | other.locals[i];
                if (merged != locals[i]) {
                    locals[i] = merged;
                    isChanged = true;
                }
            }
            final int common = Math.min(sp, other.sp);
            for (int i = 0; i < common; i++) {
                final long merged = stack[i] | other.stack[i];
                if (merged != stack[i]) {
                    stack[i] = merged;
                    isChanged = true;
                }
            }
            return isChanged;
        }

        private long peek(int depthFromTop) {
            final int idx = sp - 1 - depthFromTop;
            return idx >= 0 ? stack[idx] : TAG_NONE;
        }

        private long pop() {
            if (sp <= 0) {
                return TAG_NONE;
            }
            return stack[--sp];
        }

        private void popSlots(int count) {
            sp = Math.max(0, sp - count);
        }

        private void push(long val) {
            if (sp == stack.length) {
                stack = Arrays.copyOf(stack, stack.length * 2);
            }
            stack[sp++] = val;
        }

        private void pushSlots(int count, long val) {
            for (int i = 0; i < count; i++) {
                push(val);
            }
        }

        private void setLocal(int slot, long val) {
            if (slot >= locals.length) {
                locals = Arrays.copyOf(locals, Math.max(slot + 1, locals.length * 2));
            }
            locals[slot] = val;
        }
    }

    @SuppressWarnings("unused")
    private static final class InvalidAssertStrCpyWithoutValidateFixture {
        static void assertOnlyStrCpyWithoutValidate(Utf8Sequence seq, Utf8Sink sink) {
            final int copied = Utf8s.strCpy(seq, 0, 1, sink);
            assert copied >= 0;
        }
    }

    @SuppressWarnings("unused")
    private static final class InvalidFixtures {
        static void assertOnlyUtf8ToUtf16(Utf8Sequence seq, Utf16Sink sink) {
            final boolean isValid = Utf8s.utf8ToUtf16(seq, sink);
            assert isValid;
        }

        static void assertOnlyUtf8ToUtf16InWhileLoop(int count, Utf8Sequence seq, Utf16Sink sink) {
            while (count-- > 0) {
                final boolean isValid = Utf8s.utf8ToUtf16(seq, sink);
                assert isValid;
            }
        }

        static boolean byteOffsetCharHiInStrCpy(Utf8Sequence seq, Utf8Sink sink) {
            return Utf8s.strCpy(seq, 0, seq.size(), sink) >= 0;
        }

        static boolean byteOffsetCharLoInStrCpy(Utf8Sequence seq, Utf8String prefix, Utf8Sink sink) {
            return Utf8s.strCpy(seq, prefix.size(), 10, sink) >= 0;
        }

        static void deadLocalUtf8ToUtf16(Utf8Sequence seq, Utf16Sink sink) {
            final boolean isUnused = Utf8s.utf8ToUtf16(seq, sink);
        }

        static boolean derivedByteOffsetInStrCpy(DirectUtf8Sequence seq, Utf8StringSink prefix, Utf8Sink sink) {
            final int start = prefix.size() + 1;
            return Utf8s.strCpy(seq, start, 5, sink) >= 0;
        }

        static void discardCopyValidUtf8Bytes(Utf8Sequence seq, Utf8Sink sink) {
            Utf8s.copyValidUtf8Bytes(seq, 0, seq.size(), sink);
        }

        static void discardStrCpy(Utf8Sequence seq, Utf8Sink sink) {
            Utf8s.strCpy(seq, 0, 1, sink);
        }

        static void discardUtf8ToUtf16Chunk(long lo, long hi, Utf16Sink sink) {
            Utf8s.utf8ToUtf16Chunk(lo, hi, 0, sink);
        }

        static void discardUtf8ToUtf16Direct(long lo, long hi, Utf16Sink sink) {
            Utf8s.utf8ToUtf16(lo, hi, sink);
        }

        static void discardUtf8ToUtf16EscQuotes(long lo, long hi, Utf16Sink sink) {
            Utf8s.utf8ToUtf16EscConsecutiveQuotes(lo, hi, sink);
        }

        static void discardUtf8ToUtf16Range(Utf8Sequence seq, Utf16Sink sink) {
            Utf8s.utf8ToUtf16(seq, 0, seq.size(), sink);
        }

        static void discardUtf8ToUtf16Seq(Utf8Sequence seq, Utf16Sink sink) {
            Utf8s.utf8ToUtf16(seq, sink);
        }

        static void discardUtf8ToUtf16Z(long ptr, Utf16Sink sink) {
            Utf8s.utf8ToUtf16Z(ptr, sink);
        }

        static void discardValidateUtf8(Utf8Sequence seq) {
            Utf8s.validateUtf8(seq);
        }

        static boolean overwrittenLocalUtf8ToUtf16(Utf8Sequence seq, Utf16Sink sink) {
            boolean isValid = Utf8s.utf8ToUtf16(seq, sink);
            isValid = true;
            return isValid;
        }

        static BiConsumer<Utf8Sequence, Utf16Sink> voidMethodRefUtf8ToUtf16() {
            return Utf8s::utf8ToUtf16;
        }
    }

    private record TrackedCall(int pc, int line, String name, String desc, boolean isCharStrCpy) {
    }

    @SuppressWarnings("unused")
    private static final class ValidFixtures {
        static boolean checkedCopyValidUtf8Bytes(Utf8Sequence seq, Utf8Sequence prefix, Utf8Sink sink) {
            return Utf8s.copyValidUtf8Bytes(seq, prefix.size(), seq.size(), sink);
        }

        static boolean checkedStrCpyWithCharCounts(Utf8Sequence seq, int charLo, int charHi, Utf8Sink sink) {
            return Utf8s.strCpy(seq, charLo, charHi, sink) >= 0;
        }

        static CharSequence checkedUtf8ToUtf16(Utf8Sequence seq, StringSink sink) {
            return Utf8s.utf8ToUtf16(seq, sink) ? sink : null;
        }

        static boolean checkedUtf8ToUtf16InElseAfterAssert(boolean isFlag, Utf8Sequence seq, StringSink sink) {
            if (isFlag) {
                assert seq != null;
                return true;
            } else {
                return Utf8s.utf8ToUtf16(seq, sink);
            }
        }

        static int checkedValidateUtf8(Utf8Sequence seq) {
            final int len = Utf8s.validateUtf8(seq);
            return Math.max(len, 0);
        }
    }

    @SuppressWarnings("unused")
    private static final class ValidValidatedStrCpyFixture {
        static Utf8Sink validatedThenAssertStrCpy(Utf8Sequence seq, int count, Utf8Sink sink) {
            final int len = Utf8s.validateUtf8(seq);
            if (len < 0) {
                return null;
            }
            final int copied = Utf8s.strCpy(seq, 0, Math.min(len, count), sink);
            assert copied >= 0;
            return sink;
        }
    }
}
