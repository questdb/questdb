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

package io.questdb.test.log;

import io.questdb.ServerMain;
import io.questdb.cairo.TimestampDriver;
import io.questdb.log.Log;
import io.questdb.log.LogRecord;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8Sink;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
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
import java.lang.classfile.constantpool.IntegerEntry;
import java.lang.classfile.constantpool.MethodHandleEntry;
import java.lang.classfile.constantpool.StringEntry;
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
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Verifies via JDK 25 {@link ClassFile} CFG + dataflow abstract interpretation that no active
 * production class in {@code questdb/core}:
 * <ul>
 *     <li>passes a dynamic or non-ASCII {@link CharSequence} to {@link LogRecord#$(CharSequence)}
 *     (on {@link LogRecord} or any discovered subtype/subinterface),</li>
 *     <li>invokes ASCII-truncating {@link Utf8Sink}/{@link CharSink} helpers
 *     ({@code putAscii}, {@code putAsciiQuoted}, {@code fillAscii}) on a {@link LogRecord}
 *     directly, through an upcast to {@link Utf8Sink}/{@link CharSink}/{@link Object}, through
 *     a fluent {@link Utf8Sink}/{@link CharSink} chain, or via a method reference/lambda, or</li>
 *     <li>invokes {@code putAscii}/{@code putAsciiQuoted}/{@code fillAscii} with a dynamic or
 *     non-ASCII argument on an internal sink inside a {@link LogRecord} implementation (other
 *     than {@code AsyncLogRecord.$(CharSequence)} itself).</li>
 * </ul>
 * <p>
 * {@link LogRecord#$(CharSequence)} truncates every UTF-16 {@code char} to its low byte without
 * UTF-8 encoding. Passing a non-ASCII value silently corrupts logs in production and throws
 * {@link io.questdb.log.LogError} under test paranoia mode whenever a low byte is {@code >= 0x80}.
 * Dynamic {@link CharSequence} values and non-ASCII literals must use
 * {@link LogRecord#$safe(CharSequence)} instead.
 * <p>
 * Classes under {@code io/questdb/legacy/} are excluded because the legacy planner takes no fixes
 * (see {@code io/questdb/legacy/package-info.java}).
 */
public class LogRecordUtf8SafetyTest {
    private static final String ASYNC_LOG_RECORD = "io/questdb/log/AsyncLogRecord";
    private static final String CHAR_SEQ_DESC = "Ljava/lang/CharSequence;";
    private static final String CHAR_SEQ_DOLLAR_DESC = "(Ljava/lang/CharSequence;)Lio/questdb/log/LogRecord;";
    private static final Set<String> CHAR_SEQ_SUPERS = Set.of(
            "java/lang/CharSequence",
            "java/lang/Object",
            "java/lang/String"
    );
    private static final String LEGACY_PACKAGE_PREFIX = "io/questdb/legacy/";
    private static final String LOG_RECORD_ROOT = "io/questdb/log/LogRecord";
    private static final Set<String> SINK_ASCII_METHODS = Set.of(
            "fillAscii",
            "putAscii",
            "putAsciiQuoted"
    );
    private static final Set<String> SINK_SUPER_OWNERS = Set.of(
            "io/questdb/std/str/CharSink",
            "io/questdb/std/str/Utf8Sink"
    );

    // Abstract value domain for operand stack slots and local variable slots.
    private static final byte VAL_UNDEF = 0;
    private static final byte VAL_ASCII_CONST = 1;
    private static final byte VAL_ASCII_CHAR_CONST = 2;
    private static final byte VAL_NON_ASCII_CONST = 3;
    private static final byte VAL_DELEGATED_PARAM = 4;
    private static final byte VAL_LOG_RECORD = 5;
    private static final byte VAL_LOG_RECORD_ARRAY = 6;
    private static final byte VAL_OTHER = 7;
    private static final byte VAL_TOP = 8;

    @Test
    public void testAllowsSafeAndAsciiConstantCalls() throws Exception {
        final List<String> violations = scanFixtureClasses(ValidFixtures.class, ValidDelegatingLogRecord.class);
        Assert.assertTrue("expected no violations for valid fixtures, got: " + violations, violations.isEmpty());
    }

    @Test
    public void testProductionClassesHaveNoUnsafeLogRecordCharSequenceCalls() throws Exception {
        final Path codeLocation = codeSourcePath(ServerMain.class);
        final List<ClassModel> models = new ArrayList<>(8192);

        if (Files.isDirectory(codeLocation)) {
            loadClassModels(codeLocation, models);
        } else {
            try (FileSystem jarFs = FileSystems.newFileSystem(codeLocation)) {
                for (Path root : jarFs.getRootDirectories()) {
                    loadClassModels(root, models);
                }
            }
        }

        final Set<String> logRecordOwners = discoverLogRecordOwners(models);
        Assert.assertTrue(
                "expected to discover LogRecord implementations, got: " + logRecordOwners,
                logRecordOwners.contains(ASYNC_LOG_RECORD)
                        && logRecordOwners.contains("io/questdb/log/NullLogRecord")
                        && logRecordOwners.contains("io/questdb/cairo/lv/LiveViewEventLogRecord")
        );

        final List<String> violations = new ArrayList<>();
        int scannedClasses = 0;
        for (int i = 0, n = models.size(); i < n; i++) {
            final ClassModel cm = models.get(i);
            final String className = cm.thisClass().asInternalName();
            if (className.startsWith(LEGACY_PACKAGE_PREFIX)) {
                continue;
            }
            scannedClasses++;
            scanClassModel(cm, logRecordOwners, violations);
        }

        Assert.assertTrue(
                "expected to scan questdb/core production classes at " + codeLocation + ", scanned=" + scannedClasses,
                scannedClasses > 1000
        );
        if (!violations.isEmpty()) {
            Assert.fail(
                    "Found " + violations.size()
                            + " unsafe LogRecord.$(CharSequence) / ASCII sink call(s) in questdb/core "
                            + "(use $safe(...) for dynamic or non-ASCII CharSequence values):\n  "
                            + String.join("\n  ", violations)
            );
        }
    }

    @Test
    public void testRejectsDynamicAndNonAsciiCalls() throws Exception {
        final List<String> violations = scanFixtureClasses(
                InvalidFixtures.class,
                CustomLogRecord.class,
                InvalidDelegatingLogRecord.class
        );
        final Set<String> flaggedMethods = new HashSet<>();
        for (int i = 0, n = violations.size(); i < n; i++) {
            final String v = violations.get(i);
            final int dot = v.indexOf('.');
            final int colon = v.indexOf(':');
            if (dot >= 0 && colon > dot) {
                String name = v.substring(dot + 1, colon);
                if (name.startsWith("lambda$")) {
                    final int secondDollar = name.indexOf('$', "lambda$".length());
                    if (secondDollar > 0) {
                        name = name.substring("lambda$".length(), secondDollar);
                    }
                }
                flaggedMethods.add(name);
            }
        }

        final List<String> expectedMethods = List.of(
                "$",
                "customSubtypeDynamic",
                "dynamicField",
                "dynamicLocal",
                "fillAscii",
                "internalSinkDynamicChar",
                "internalSinkDynamicCharSeq",
                "lambdaDynamic",
                "localConstString",
                "methodRefBound",
                "methodRefPutAsciiBound",
                "methodRefPutAsciiBoundUpcast",
                "methodRefPutAsciiUnbound",
                "methodRefUnbound",
                "methodReturn",
                "nonAsciiBoundaryLiteral",
                "nonAsciiLiteral",
                "putAsciiAfterFluentPut",
                "putAsciiChained",
                "putAsciiChar",
                "putAsciiCharArray",
                "putAsciiDynamic",
                "putAsciiInCatchBlock",
                "putAsciiQuoted",
                "putAsciiRange",
                "putAsciiUpcastCharSink",
                "putAsciiUpcastObject",
                "putAsciiUpcastUtf8Sink",
                "stringConcat",
                "switchDynamicBranch",
                "switchNonAsciiBranch",
                "ternaryDynamicBranch",
                "ternaryNonAsciiBranch",
                "ternaryNullBranch"
        );
        for (int i = 0, n = expectedMethods.size(); i < n; i++) {
            final String expected = expectedMethods.get(i);
            Assert.assertTrue(
                    "scanner must reject " + expected + "; violations=" + violations,
                    flaggedMethods.contains(expected)
            );
        }
        Assert.assertEquals(
                "expected exact violation count matching invalid fixtures; violations=" + violations,
                expectedMethods.size(),
                flaggedMethods.size()
        );
    }

    private static void analyzeMethod(
            String className,
            MethodModel mm,
            CodeModel code,
            Set<String> logRecordOwners,
            List<String> violations
    ) {
        final List<CodeElement> elements = code.elementList();
        if (!hasCandidateInstruction(elements)) {
            return;
        }

        final List<Instruction> insns = new ArrayList<>(elements.size());
        final int[] lines = new int[elements.size() + 1];
        final Map<Label, Integer> labelToIdx = new HashMap<>();
        int currentLine = -1;

        for (int i = 0, n = elements.size(); i < n; i++) {
            final CodeElement el = elements.get(i);
            if (el instanceof LineNumber ln) {
                currentLine = ln.line();
            } else if (el instanceof LabelTarget lt) {
                labelToIdx.put(lt.label(), insns.size());
            } else if (el instanceof Instruction insn) {
                lines[insns.size()] = currentLine;
                insns.add(insn);
            }
        }

        final int n = insns.size();
        if (n == 0) {
            return;
        }

        final CodeAttribute codeAttr = (CodeAttribute) code;
        final int maxLocals = Math.max(codeAttr.maxLocals(), 1);
        final int maxStack = Math.max(codeAttr.maxStack(), 1);

        final List<ExceptionCatch> rawHandlers = code.exceptionHandlers();
        final List<HandlerRange> handlers = rawHandlers.isEmpty() ? List.of() : new ArrayList<>(rawHandlers.size());
        for (int i = 0, hn = rawHandlers.size(); i < hn; i++) {
            final ExceptionCatch ec = rawHandlers.get(i);
            final Integer s = labelToIdx.get(ec.tryStart());
            final Integer e = labelToIdx.get(ec.tryEnd());
            final Integer h = labelToIdx.get(ec.handler());
            if (s != null && e != null && h != null && h < n) {
                handlers.add(new HandlerRange(s, e, h));
            }
        }

        final String methodName = mm.methodName().stringValue();
        final String methodDesc = mm.methodType().stringValue();
        final MethodTypeDesc mtd = mm.methodTypeSymbol();
        final boolean isStatic = (mm.flags().flagsMask() & ClassFile.ACC_STATIC) != 0;
        final boolean isLogRecordOwnerClass = logRecordOwners.contains(className);
        final boolean isLogRecordDollarImpl = isLogRecordOwnerClass
                && !isStatic
                && "$".equals(methodName)
                && CHAR_SEQ_DOLLAR_DESC.equals(methodDesc);

        final Frame entry = new Frame(maxLocals, maxStack);
        int slot = 0;
        if (!isStatic) {
            entry.locals[slot++] = isLogRecordOwnerClass ? VAL_LOG_RECORD : VAL_OTHER;
        }
        for (int p = 0, pc = mtd.parameterCount(); p < pc; p++) {
            final ClassDesc pt = mtd.parameterType(p);
            final int sz = slotSize(pt);
            final byte v = (isLogRecordDollarImpl && p == 0)
                    ? VAL_DELEGATED_PARAM
                    : valueForType(pt, logRecordOwners);
            entry.locals[slot++] = v;
            if (sz == 2) {
                entry.locals[slot++] = VAL_TOP;
            }
        }

        final Frame[] inFrames = new Frame[n];
        inFrames[0] = entry;
        final Deque<Integer> work = new ArrayDeque<>();
        final boolean[] inQueue = new boolean[n];
        work.add(0);
        inQueue[0] = true;

        final String ctx = className + "." + methodName + methodDesc;

        while (!work.isEmpty()) {
            final int idx = work.poll();
            inQueue[idx] = false;
            final Frame cur = inFrames[idx];

            for (int hIdx = 0, hn = handlers.size(); hIdx < hn; hIdx++) {
                final HandlerRange h = handlers.get(hIdx);
                if (idx >= h.start && idx < h.end) {
                    final Frame catchFrame = new Frame(maxLocals, maxStack);
                    System.arraycopy(cur.locals, 0, catchFrame.locals, 0, maxLocals);
                    catchFrame.push1(VAL_OTHER);
                    enqueue(h.target, catchFrame, inFrames, work, inQueue, ctx + "@" + h.target);
                }
            }

            final Frame next = cur.copy();
            final Instruction insn = insns.get(idx);
            final boolean hasFallThrough = step(insn, next, logRecordOwners, ctx + ":" + lines[idx]);

            if (insn instanceof BranchInstruction br) {
                final Integer t = labelToIdx.get(br.target());
                if (t != null && t < n) {
                    enqueue(t, next, inFrames, work, inQueue, ctx + "@" + t);
                }
            } else if (insn instanceof LookupSwitchInstruction sw) {
                final Integer d = labelToIdx.get(sw.defaultTarget());
                if (d != null && d < n) {
                    enqueue(d, next, inFrames, work, inQueue, ctx + "@" + d);
                }
                for (SwitchCase sc : sw.cases()) {
                    final Integer t = labelToIdx.get(sc.target());
                    if (t != null && t < n) {
                        enqueue(t, next, inFrames, work, inQueue, ctx + "@" + t);
                    }
                }
            } else if (insn instanceof TableSwitchInstruction sw) {
                final Integer d = labelToIdx.get(sw.defaultTarget());
                if (d != null && d < n) {
                    enqueue(d, next, inFrames, work, inQueue, ctx + "@" + d);
                }
                for (SwitchCase sc : sw.cases()) {
                    final Integer t = labelToIdx.get(sc.target());
                    if (t != null && t < n) {
                        enqueue(t, next, inFrames, work, inQueue, ctx + "@" + t);
                    }
                }
            } else if (insn instanceof DiscontinuedInstruction.JsrInstruction jsr) {
                final Integer t = labelToIdx.get(jsr.target());
                if (t != null && t < n) {
                    enqueue(t, next, inFrames, work, inQueue, ctx + "@" + t);
                }
            }
            if (hasFallThrough && idx + 1 < n) {
                enqueue(idx + 1, next, inFrames, work, inQueue, ctx + "@" + (idx + 1));
            }
        }

        final boolean isAsyncDollarImpl = ASYNC_LOG_RECORD.equals(className)
                && !isStatic
                && "$".equals(methodName)
                && CHAR_SEQ_DOLLAR_DESC.equals(methodDesc);

        for (int i = 0; i < n; i++) {
            final Frame f = inFrames[i];
            if (f == null) {
                continue;
            }
            final Instruction insn = insns.get(i);

            if (insn instanceof ConstantInstruction.LoadConstantInstruction ldc
                    && ldc.constantEntry() instanceof MethodHandleEntry mhe) {
                final String owner = mhe.reference().owner().asInternalName();
                final String targetName = mhe.reference().name().stringValue();
                final String targetDesc = mhe.reference().type().stringValue();
                if (isDirectUnsafeLogRecordTarget(owner, targetName, targetDesc, logRecordOwners)) {
                    violations.add(className + "." + methodName + ":" + lines[i]
                            + " [method-handle=" + owner + "." + targetName + "]");
                }
                continue;
            }

            if (insn instanceof InvokeDynamicInstruction indy) {
                final MethodTypeDesc csType = indy.typeSymbol();
                boolean hasBoundLogRecord = false;
                if (csType.parameterCount() > 0) {
                    int totalArgWords = 0;
                    for (int p = 0, pc = csType.parameterCount(); p < pc; p++) {
                        totalArgWords += slotSize(csType.parameterType(p));
                    }
                    final int firstArgIdx = f.sp - totalArgWords;
                    if (firstArgIdx >= 0 && f.stack[firstArgIdx] == VAL_LOG_RECORD) {
                        hasBoundLogRecord = true;
                    }
                }
                for (ConstantDesc arg : indy.bootstrapArgs()) {
                    if (arg instanceof DirectMethodHandleDesc dmhd) {
                        final String owner = descriptorToInternalName(dmhd.owner().descriptorString());
                        final String targetName = dmhd.methodName();
                        final boolean isDirect = isDirectUnsafeLogRecordTarget(
                                owner,
                                targetName,
                                dmhd.lookupDescriptor(),
                                logRecordOwners
                        );
                        final boolean isInheritedSinkRef = SINK_SUPER_OWNERS.contains(owner)
                                && SINK_ASCII_METHODS.contains(targetName)
                                && (hasLogRecordReceiver(indy, logRecordOwners) || hasBoundLogRecord);
                        if (isDirect || isInheritedSinkRef) {
                            violations.add(className + "." + methodName + ":" + lines[i]
                                    + " [method-ref=" + owner + "." + targetName + "]");
                        }
                    }
                }
                continue;
            }

            if (!(insn instanceof InvokeInstruction inv)) {
                continue;
            }

            final String owner = inv.owner().asInternalName();
            final String targetName = inv.name().stringValue();
            final String targetDesc = inv.type().stringValue();
            final MethodTypeDesc invType = inv.typeSymbol();
            final boolean isInvStatic = inv.opcode() == Opcode.INVOKESTATIC;
            int argWords = 0;
            for (int p = 0, pc = invType.parameterCount(); p < pc; p++) {
                argWords += slotSize(invType.parameterType(p));
            }
            final byte receiverVal = isInvStatic ? VAL_OTHER : f.stack[f.sp - argWords - 1];

            if (SINK_ASCII_METHODS.contains(targetName)) {
                if (logRecordOwners.contains(owner) || receiverVal == VAL_LOG_RECORD) {
                    violations.add(className + "." + methodName + ":" + lines[i]
                            + " [unsafe-sink-call=" + owner + "." + targetName + targetDesc + "]");
                    continue;
                }
                if (isLogRecordOwnerClass && !isAsyncDollarImpl && invType.parameterCount() >= 1) {
                    final String firstParamDesc = invType.parameterType(0).descriptorString();
                    final byte firstArg = f.stack[f.sp - argWords];
                    if (CHAR_SEQ_DESC.equals(firstParamDesc) && firstArg != VAL_ASCII_CONST) {
                        violations.add(className + "." + methodName + ":" + lines[i]
                                + " [internal-sink-putAscii=" + owner + "." + targetName + targetDesc + "]");
                    } else if ("C".equals(firstParamDesc) && firstArg != VAL_ASCII_CHAR_CONST) {
                        violations.add(className + "." + methodName + ":" + lines[i]
                                + " [internal-sink-putAscii-char=" + owner + "." + targetName + targetDesc + "]");
                    } else if ("[C".equals(firstParamDesc)) {
                        violations.add(className + "." + methodName + ":" + lines[i]
                                + " [internal-sink-putAscii-array=" + owner + "." + targetName + targetDesc + "]");
                    }
                }
                continue;
            }

            if (logRecordOwners.contains(owner)
                    && "$".equals(targetName)
                    && CHAR_SEQ_DOLLAR_DESC.equals(targetDesc)) {
                final byte argVal = f.stack[f.sp - 1];
                if (argVal == VAL_ASCII_CONST || argVal == VAL_DELEGATED_PARAM) {
                    continue;
                }
                final String reason = (argVal == VAL_NON_ASCII_CONST) ? "non-ascii-literal" : "dynamic-arg";
                violations.add(className + "." + methodName + ":" + lines[i] + " [" + reason + "]");
            }
        }
    }

    private static Path codeSourcePath(Class<?> cls) throws URISyntaxException {
        final CodeSource cs = cls.getProtectionDomain().getCodeSource();
        Assert.assertNotNull("missing CodeSource for " + cls.getName(), cs);
        final URL location = cs.getLocation();
        Assert.assertNotNull("missing CodeSource location for " + cls.getName(), location);
        return Path.of(location.toURI());
    }

    private static String descriptorToInternalName(String descriptor) {
        if (descriptor.length() > 2
                && descriptor.charAt(0) == 'L'
                && descriptor.charAt(descriptor.length() - 1) == ';') {
            return descriptor.substring(1, descriptor.length() - 1);
        }
        return descriptor;
    }

    private static Set<String> discoverLogRecordOwners(List<ClassModel> models) {
        final Map<String, List<String>> subTypes = new HashMap<>();
        for (int i = 0, n = models.size(); i < n; i++) {
            final ClassModel cm = models.get(i);
            final String name = cm.thisClass().asInternalName();
            cm.superclass().ifPresent(
                    sc -> subTypes.computeIfAbsent(sc.asInternalName(), k -> new ArrayList<>()).add(name)
            );
            for (ClassEntry iface : cm.interfaces()) {
                subTypes.computeIfAbsent(iface.asInternalName(), k -> new ArrayList<>()).add(name);
            }
        }
        final Set<String> owners = new HashSet<>();
        final Deque<String> queue = new ArrayDeque<>();
        owners.add(LOG_RECORD_ROOT);
        queue.add(LOG_RECORD_ROOT);
        while (!queue.isEmpty()) {
            final String cur = queue.poll();
            final List<String> children = subTypes.get(cur);
            if (children != null) {
                for (int i = 0, n = children.size(); i < n; i++) {
                    final String child = children.get(i);
                    if (owners.add(child)) {
                        queue.add(child);
                    }
                }
            }
        }
        return owners;
    }

    private static void enqueue(
            int target,
            Frame frame,
            Frame[] inFrames,
            Deque<Integer> work,
            boolean[] inQueue,
            String ctx
    ) {
        final Frame existing = inFrames[target];
        if (existing == null) {
            inFrames[target] = frame.copy();
            work.add(target);
            inQueue[target] = true;
        } else if (existing.mergeFrom(frame, ctx) && !inQueue[target]) {
            work.add(target);
            inQueue[target] = true;
        }
    }

    private static boolean hasCandidateInstruction(List<CodeElement> elements) {
        for (int i = 0, n = elements.size(); i < n; i++) {
            final CodeElement el = elements.get(i);
            if (el instanceof InvokeInstruction inv) {
                final String name = inv.name().stringValue();
                if (SINK_ASCII_METHODS.contains(name)
                        || ("$".equals(name) && CHAR_SEQ_DOLLAR_DESC.equals(inv.type().stringValue()))) {
                    return true;
                }
            } else if (el instanceof InvokeDynamicInstruction indy) {
                for (ConstantDesc arg : indy.bootstrapArgs()) {
                    if (arg instanceof DirectMethodHandleDesc dmhd) {
                        final String name = dmhd.methodName();
                        if (SINK_ASCII_METHODS.contains(name)
                                || ("$".equals(name) && CHAR_SEQ_DOLLAR_DESC.equals(dmhd.lookupDescriptor()))) {
                            return true;
                        }
                    }
                }
            } else if (el instanceof ConstantInstruction.LoadConstantInstruction ldc
                    && ldc.constantEntry() instanceof MethodHandleEntry) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasLogRecordReceiver(InvokeDynamicInstruction indy, Set<String> logRecordOwners) {
        final MethodTypeDesc callSiteType = indy.typeSymbol();
        if (callSiteType.parameterCount() > 0
                && logRecordOwners.contains(descriptorToInternalName(callSiteType.parameterType(0).descriptorString()))) {
            return true;
        }
        for (ConstantDesc arg : indy.bootstrapArgs()) {
            if (arg instanceof MethodTypeDesc mtd
                    && mtd.parameterCount() > 0
                    && logRecordOwners.contains(descriptorToInternalName(mtd.parameterType(0).descriptorString()))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isDirectUnsafeLogRecordTarget(
            String owner,
            String targetName,
            String targetDesc,
            Set<String> logRecordOwners
    ) {
        if (!logRecordOwners.contains(owner)) {
            return false;
        }
        return SINK_ASCII_METHODS.contains(targetName)
                || ("$".equals(targetName) && CHAR_SEQ_DOLLAR_DESC.equals(targetDesc));
    }

    private static boolean isPureAscii(String value) {
        for (int i = 0, n = value.length(); i < n; i++) {
            if (value.charAt(i) >= 128) {
                return false;
            }
        }
        return true;
    }

    private static byte join(byte a, byte b) {
        if (a == VAL_UNDEF) {
            return b;
        }
        if (b == VAL_UNDEF) {
            return a;
        }
        if (a == b) {
            return a;
        }
        if (a == VAL_LOG_RECORD || b == VAL_LOG_RECORD) {
            return VAL_LOG_RECORD;
        }
        if (a == VAL_LOG_RECORD_ARRAY || b == VAL_LOG_RECORD_ARRAY) {
            return VAL_LOG_RECORD_ARRAY;
        }
        if (a == VAL_NON_ASCII_CONST || b == VAL_NON_ASCII_CONST) {
            return VAL_NON_ASCII_CONST;
        }
        return VAL_OTHER;
    }

    private static void loadClassModels(Path root, List<ClassModel> out) throws IOException {
        final ClassFile cf = ClassFile.of();
        try (Stream<Path> stream = Files.walk(root)) {
            final List<Path> classFiles = stream
                    .filter(p -> p.getFileName() != null && p.getFileName().toString().endsWith(".class"))
                    .sorted()
                    .toList();
            for (int i = 0, n = classFiles.size(); i < n; i++) {
                out.add(cf.parse(Files.readAllBytes(classFiles.get(i))));
            }
        }
    }

    private static void scanClassModel(ClassModel cm, Set<String> logRecordOwners, List<String> violations) {
        final String className = cm.thisClass().asInternalName();
        for (MethodModel mm : cm.methods()) {
            final Optional<CodeModel> codeOpt = mm.code();
            if (codeOpt.isPresent()) {
                analyzeMethod(className, mm, codeOpt.get(), logRecordOwners, violations);
            }
        }
    }

    private static List<String> scanFixtureClasses(Class<?>... classes) throws IOException {
        final ClassFile cf = ClassFile.of();
        final List<ClassModel> models = new ArrayList<>(classes.length);
        for (Class<?> cls : classes) {
            final String resource = cls.getName().replace('.', '/') + ".class";
            try (var in = cls.getClassLoader().getResourceAsStream(resource)) {
                Assert.assertNotNull("class bytecode resource not found: " + resource, in);
                models.add(cf.parse(in.readAllBytes()));
            }
        }
        final Set<String> owners = discoverLogRecordOwners(models);
        final List<String> violations = new ArrayList<>();
        for (int i = 0, n = models.size(); i < n; i++) {
            scanClassModel(models.get(i), owners, violations);
        }
        return violations;
    }

    private static int slotSize(ClassDesc desc) {
        return TypeKind.from(desc).slotSize();
    }

    private static boolean step(Instruction insn, Frame f, Set<String> logRecordOwners, String ctx) {
        if (insn instanceof LoadInstruction ld) {
            if (ld.typeKind().slotSize() == 2) {
                f.push2(VAL_OTHER);
            } else {
                final byte v = f.locals[ld.slot()];
                f.push1(v == VAL_UNDEF ? VAL_OTHER : v);
            }
            return true;
        }
        if (insn instanceof StoreInstruction st) {
            if (st.typeKind().slotSize() == 2) {
                f.popN(2);
                f.locals[st.slot()] = VAL_OTHER;
                f.locals[st.slot() + 1] = VAL_TOP;
            } else {
                final byte v = f.pop1();
                // Storing into a local drops compile-time literal status so variables must use $safe,
                // while preserving LogRecord / LogRecord[] taint so upcast putAscii calls are still caught.
                f.locals[st.slot()] = (v == VAL_LOG_RECORD || v == VAL_LOG_RECORD_ARRAY) ? v : VAL_OTHER;
            }
            return true;
        }
        if (insn instanceof ConstantInstruction ci) {
            if (ci instanceof ConstantInstruction.LoadConstantInstruction ldc) {
                if (ldc.constantEntry() instanceof StringEntry se) {
                    f.push1(isPureAscii(se.stringValue()) ? VAL_ASCII_CONST : VAL_NON_ASCII_CONST);
                } else if (ldc.constantEntry() instanceof IntegerEntry ie) {
                    final int iv = ie.intValue();
                    f.push1(iv >= 0 && iv < 128 ? VAL_ASCII_CHAR_CONST : VAL_OTHER);
                } else if (ldc.typeKind().slotSize() == 2) {
                    f.push2(VAL_OTHER);
                } else {
                    f.push1(VAL_OTHER);
                }
            } else if (ci instanceof ConstantInstruction.ArgumentConstantInstruction aci) {
                final int iv = aci.constantValue();
                f.push1(iv >= 0 && iv < 128 ? VAL_ASCII_CHAR_CONST : VAL_OTHER);
            } else if (ci instanceof ConstantInstruction.IntrinsicConstantInstruction ici) {
                if (ici.typeKind().slotSize() == 2) {
                    f.push2(VAL_OTHER);
                } else if (ici.constantValue() instanceof Integer iv && iv >= 0 && iv < 128) {
                    f.push1(VAL_ASCII_CHAR_CONST);
                } else {
                    f.push1(VAL_OTHER);
                }
            } else if (ci.typeKind().slotSize() == 2) {
                f.push2(VAL_OTHER);
            } else {
                f.push1(VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof StackInstruction si) {
            switch (si.opcode()) {
                case POP -> f.popN(1);
                case POP2 -> f.popN(2);
                case DUP -> f.push1(f.stack[f.sp - 1]);
                case DUP_X1 -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    f.push1(a);
                    f.push1(b);
                    f.push1(a);
                }
                case DUP_X2 -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    final byte c = f.pop1();
                    f.push1(a);
                    f.push1(c);
                    f.push1(b);
                    f.push1(a);
                }
                case DUP2 -> {
                    final byte a = f.stack[f.sp - 1];
                    final byte b = f.stack[f.sp - 2];
                    f.push1(b);
                    f.push1(a);
                }
                case DUP2_X1 -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    final byte c = f.pop1();
                    f.push1(b);
                    f.push1(a);
                    f.push1(c);
                    f.push1(b);
                    f.push1(a);
                }
                case DUP2_X2 -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    final byte c = f.pop1();
                    final byte d = f.pop1();
                    f.push1(b);
                    f.push1(a);
                    f.push1(d);
                    f.push1(c);
                    f.push1(b);
                    f.push1(a);
                }
                case SWAP -> {
                    final byte a = f.pop1();
                    final byte b = f.pop1();
                    f.push1(a);
                    f.push1(b);
                }
                default -> throw new AssertionError("Unhandled stack opcode " + si.opcode() + " at " + ctx);
            }
            return true;
        }
        if (insn instanceof ArrayLoadInstruction ali) {
            f.popN(1); // index
            final byte arr = f.pop1();
            if (ali.typeKind().slotSize() == 2) {
                f.push2(VAL_OTHER);
            } else {
                f.push1(arr == VAL_LOG_RECORD_ARRAY ? VAL_LOG_RECORD : VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof ArrayStoreInstruction asi) {
            f.popN(asi.typeKind().slotSize() + 2);
            return true;
        }
        if (insn instanceof OperatorInstruction oi) {
            switch (oi.opcode()) {
                case ARRAYLENGTH, INEG, FNEG -> {
                    f.popN(1);
                    f.push1(VAL_OTHER);
                }
                case LNEG, DNEG -> {
                    f.popN(2);
                    f.push2(VAL_OTHER);
                }
                case IADD, ISUB, IMUL, IDIV, IREM, ISHL, ISHR, IUSHR, IAND, IOR, IXOR,
                        FADD, FSUB, FMUL, FDIV, FREM, FCMPL, FCMPG -> {
                    f.popN(2);
                    f.push1(VAL_OTHER);
                }
                case LADD, LSUB, LMUL, LDIV, LREM, LAND, LOR, LXOR,
                        DADD, DSUB, DMUL, DDIV, DREM -> {
                    f.popN(4);
                    f.push2(VAL_OTHER);
                }
                case LSHL, LSHR, LUSHR -> {
                    f.popN(3);
                    f.push2(VAL_OTHER);
                }
                case LCMP, DCMPL, DCMPG -> {
                    f.popN(4);
                    f.push1(VAL_OTHER);
                }
                default -> throw new AssertionError("Unhandled operator opcode " + oi.opcode() + " at " + ctx);
            }
            return true;
        }
        if (insn instanceof ConvertInstruction cv) {
            f.popN(cv.fromType().slotSize());
            if (cv.toType().slotSize() == 2) {
                f.push2(VAL_OTHER);
            } else {
                f.push1(VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof IncrementInstruction ii) {
            f.locals[ii.slot()] = VAL_OTHER;
            return true;
        }
        if (insn instanceof BranchInstruction br) {
            return switch (br.opcode()) {
                case GOTO, GOTO_W -> false;
                case IFEQ, IFNE, IFLT, IFGE, IFGT, IFLE, IFNULL, IFNONNULL -> {
                    f.popN(1);
                    yield true;
                }
                case IF_ICMPEQ, IF_ICMPNE, IF_ICMPLT, IF_ICMPGE, IF_ICMPGT, IF_ICMPLE, IF_ACMPEQ, IF_ACMPNE -> {
                    f.popN(2);
                    yield true;
                }
                default -> throw new AssertionError("Unhandled branch opcode " + br.opcode() + " at " + ctx);
            };
        }
        if (insn instanceof LookupSwitchInstruction || insn instanceof TableSwitchInstruction) {
            f.popN(1);
            return false;
        }
        if (insn instanceof ReturnInstruction ri) {
            f.popN(ri.typeKind().slotSize());
            return false;
        }
        if (insn instanceof ThrowInstruction) {
            f.popN(1);
            return false;
        }
        if (insn instanceof FieldInstruction fi) {
            final ClassDesc ft = fi.typeSymbol();
            final int sz = slotSize(ft);
            switch (fi.opcode()) {
                case GETSTATIC -> {
                    if (sz == 2) {
                        f.push2(VAL_OTHER);
                    } else {
                        f.push1(valueForType(ft, logRecordOwners));
                    }
                }
                case PUTSTATIC -> f.popN(sz);
                case GETFIELD -> {
                    f.popN(1);
                    if (sz == 2) {
                        f.push2(VAL_OTHER);
                    } else {
                        f.push1(valueForType(ft, logRecordOwners));
                    }
                }
                case PUTFIELD -> f.popN(sz + 1);
                default -> throw new AssertionError("Unhandled field opcode " + fi.opcode() + " at " + ctx);
            }
            return true;
        }
        if (insn instanceof InvokeInstruction inv) {
            final MethodTypeDesc mt = inv.typeSymbol();
            int argWords = 0;
            for (int p = 0, pc = mt.parameterCount(); p < pc; p++) {
                argWords += slotSize(mt.parameterType(p));
            }
            f.popN(argWords);
            final byte receiverVal = inv.opcode() == Opcode.INVOKESTATIC ? VAL_OTHER : f.pop1();
            final ClassDesc ret = mt.returnType();
            final int retSz = slotSize(ret);
            if (retSz == 2) {
                f.push2(VAL_OTHER);
            } else if (retSz == 1) {
                byte rv = valueForType(ret, logRecordOwners);
                if (rv == VAL_OTHER
                        && receiverVal == VAL_LOG_RECORD
                        && ret.isClassOrInterface()
                        && SINK_SUPER_OWNERS.contains(descriptorToInternalName(ret.descriptorString()))) {
                    rv = VAL_LOG_RECORD;
                }
                f.push1(rv);
            }
            return true;
        }
        if (insn instanceof InvokeDynamicInstruction indy) {
            final MethodTypeDesc mt = indy.typeSymbol();
            int argWords = 0;
            for (int p = 0, pc = mt.parameterCount(); p < pc; p++) {
                argWords += slotSize(mt.parameterType(p));
            }
            f.popN(argWords);
            final ClassDesc ret = mt.returnType();
            final int retSz = slotSize(ret);
            if (retSz == 2) {
                f.push2(VAL_OTHER);
            } else if (retSz == 1) {
                f.push1(valueForType(ret, logRecordOwners));
            }
            return true;
        }
        if (insn instanceof NewObjectInstruction noi) {
            f.push1(logRecordOwners.contains(noi.className().asInternalName()) ? VAL_LOG_RECORD : VAL_OTHER);
            return true;
        }
        if (insn instanceof NewPrimitiveArrayInstruction) {
            f.popN(1);
            f.push1(VAL_OTHER);
            return true;
        }
        if (insn instanceof NewReferenceArrayInstruction nra) {
            f.popN(1);
            f.push1(logRecordOwners.contains(nra.componentType().asInternalName()) ? VAL_LOG_RECORD_ARRAY : VAL_OTHER);
            return true;
        }
        if (insn instanceof NewMultiArrayInstruction nma) {
            f.popN(nma.dimensions());
            f.push1(VAL_OTHER);
            return true;
        }
        if (insn instanceof TypeCheckInstruction tci) {
            final byte v = f.pop1();
            if (tci.opcode() == Opcode.CHECKCAST) {
                final String target = tci.type().asInternalName();
                if (logRecordOwners.contains(target)) {
                    f.push1(VAL_LOG_RECORD);
                } else if (v == VAL_LOG_RECORD || v == VAL_LOG_RECORD_ARRAY) {
                    f.push1(v);
                } else if ((v == VAL_ASCII_CONST || v == VAL_NON_ASCII_CONST || v == VAL_DELEGATED_PARAM)
                        && CHAR_SEQ_SUPERS.contains(target)) {
                    f.push1(v);
                } else {
                    f.push1(VAL_OTHER);
                }
            } else {
                f.push1(VAL_OTHER);
            }
            return true;
        }
        if (insn instanceof MonitorInstruction) {
            f.popN(1);
            return true;
        }
        if (insn instanceof NopInstruction) {
            return true;
        }
        if (insn instanceof DiscontinuedInstruction.JsrInstruction) {
            f.push1(VAL_OTHER);
            return true;
        }
        if (insn instanceof DiscontinuedInstruction.RetInstruction) {
            return false;
        }
        throw new AssertionError("Unhandled instruction " + insn + " at " + ctx);
    }

    private static byte valueForType(ClassDesc desc, Set<String> logRecordOwners) {
        if (desc.isClassOrInterface()) {
            if (logRecordOwners.contains(descriptorToInternalName(desc.descriptorString()))) {
                return VAL_LOG_RECORD;
            }
        } else if (desc.isArray()) {
            final ClassDesc comp = desc.componentType();
            if (comp.isClassOrInterface()
                    && logRecordOwners.contains(descriptorToInternalName(comp.descriptorString()))) {
                return VAL_LOG_RECORD_ARRAY;
            }
        }
        return VAL_OTHER;
    }

    private interface CustomLogRecord extends LogRecord {
    }

    private static final class Frame {
        final byte[] locals;
        final byte[] stack;
        int sp;

        Frame(int maxLocals, int maxStack) {
            this.locals = new byte[maxLocals];
            this.stack = new byte[maxStack];
        }

        Frame copy() {
            final Frame f = new Frame(locals.length, stack.length);
            System.arraycopy(locals, 0, f.locals, 0, locals.length);
            System.arraycopy(stack, 0, f.stack, 0, sp);
            f.sp = sp;
            return f;
        }

        boolean mergeFrom(Frame src, String ctx) {
            if (sp != src.sp) {
                throw new AssertionError("Stack height mismatch at " + ctx + ": " + sp + " vs " + src.sp);
            }
            boolean isChanged = false;
            for (int i = 0; i < locals.length; i++) {
                final byte j = join(locals[i], src.locals[i]);
                if (j != locals[i]) {
                    locals[i] = j;
                    isChanged = true;
                }
            }
            for (int i = 0; i < sp; i++) {
                final byte j = join(stack[i], src.stack[i]);
                if (j != stack[i]) {
                    stack[i] = j;
                    isChanged = true;
                }
            }
            return isChanged;
        }

        byte pop1() {
            return stack[--sp];
        }

        void popN(int count) {
            sp -= count;
        }

        void push1(byte v) {
            stack[sp++] = v;
        }

        void push2(byte v) {
            stack[sp++] = v;
            stack[sp++] = VAL_TOP;
        }
    }

    private record HandlerRange(int start, int end, int target) {
    }

    @SuppressWarnings("unused")
    private static final class InvalidDelegatingLogRecord implements LogRecord {
        private final LogRecord delegate;
        private final Utf8StringSink internalSink = new Utf8StringSink();

        InvalidDelegatingLogRecord(LogRecord delegate) {
            this.delegate = delegate;
        }

        @Override
        public void $() {
            delegate.$();
        }

        @Override
        public LogRecord $(@Nullable CharSequence sequence) {
            // Reassigning parameter or passing another dynamic value must be rejected.
            delegate.$(String.valueOf(sequence));
            return this;
        }

        @Override
        public LogRecord $(@Nullable Utf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $(int x) {
            return this;
        }

        @Override
        public LogRecord $(double x) {
            return this;
        }

        @Override
        public LogRecord $(long l) {
            return this;
        }

        @Override
        public LogRecord $(boolean x) {
            return this;
        }

        @Override
        public LogRecord $(char c) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Throwable e) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable File x) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Object x) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Sinkable x) {
            return this;
        }

        @Override
        public LogRecord $256(long a, long b, long c, long d) {
            return this;
        }

        @Override
        public LogRecord $hex(long value) {
            return this;
        }

        @Override
        public LogRecord $hexPadded(long value) {
            return this;
        }

        @Override
        public LogRecord $ip(long ip) {
            return this;
        }

        @Override
        public LogRecord $safe(@NotNull CharSequence sequence, int lo, int hi) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable Utf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $safe(long lo, long hi) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable CharSequence sequence) {
            return this;
        }

        @Override
        public LogRecord $size(long memoryBytes) {
            return this;
        }

        @Override
        public LogRecord $substr(int from, @Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $ts(long x) {
            return this;
        }

        @Override
        public LogRecord $ts(TimestampDriver driver, long x) {
            return this;
        }

        @Override
        public LogRecord $uuid(long lo, long hi) {
            return this;
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public LogRecord microTime(long x) {
            return this;
        }

        @Override
        public Utf8Sink put(byte b) {
            return this;
        }

        @Override
        public LogRecord put(char c) {
            return this;
        }

        @Override
        public Utf8Sink put(@Nullable Utf8Sequence us) {
            return this;
        }

        @Override
        public Utf8Sink putNonAscii(long lo, long hi) {
            return this;
        }

        @Override
        public int[] ryuScratch() {
            return new int[1];
        }

        @Override
        public LogRecord ts() {
            return this;
        }

        void internalSinkDynamicChar(char c) {
            internalSink.putAscii(c);
        }

        void internalSinkDynamicCharSeq(CharSequence value) {
            internalSink.putAscii(value);
        }
    }

    @SuppressWarnings("unused")
    private static final class InvalidFixtures {
        private String fieldValue;

        void customSubtypeDynamic(CustomLogRecord rec, String value) {
            rec.$(value).$();
        }

        void dynamicField(Log log) {
            log.info().$(fieldValue).$();
        }

        void dynamicLocal(Log log, String value) {
            log.info().$(value).$();
        }

        void fillAscii(LogRecord rec, char ch) {
            rec.fillAscii(ch, 1);
        }

        Consumer<CharSequence> lambdaDynamic(Log log) {
            return s -> log.info().$(s).$();
        }

        void localConstString(Log log) {
            String msg = "ascii";
            log.info().$(msg).$();
        }

        Function<CharSequence, LogRecord> methodRefBound(LogRecord rec) {
            return rec::$;
        }

        Function<CharSequence, Utf8Sink> methodRefPutAsciiBound(LogRecord rec) {
            return rec::putAscii;
        }

        Function<CharSequence, Utf8Sink> methodRefPutAsciiBoundUpcast(Log log) {
            Utf8Sink sink = log.info();
            return sink::putAscii;
        }

        BiFunction<LogRecord, CharSequence, Utf8Sink> methodRefPutAsciiUnbound() {
            return LogRecord::putAscii;
        }

        BiFunction<LogRecord, CharSequence, LogRecord> methodRefUnbound() {
            return LogRecord::$;
        }

        void methodReturn(Log log) {
            log.info().$(supply()).$();
        }

        void nonAsciiBoundaryLiteral(Log log) {
            log.info().$("\u0080").$();
        }

        void nonAsciiLiteral(Log log) {
            log.info().$("t\u00e4ble").$();
        }

        void putAsciiAfterFluentPut(Log log, CharSequence value) {
            log.info().put("prefix=").putAscii(value);
        }

        void putAsciiChained(LogRecord rec, CharSequence value) {
            rec.putAscii("a").putAscii(value);
        }

        void putAsciiChar(LogRecord rec, char ch) {
            rec.putAscii(ch);
        }

        void putAsciiCharArray(LogRecord rec, char[] chars) {
            rec.putAscii(chars, 0, 1);
        }

        void putAsciiDynamic(LogRecord rec, CharSequence value) {
            rec.putAscii(value);
        }

        void putAsciiInCatchBlock(Log log, CharSequence value) {
            Utf8Sink sink = log.info();
            try {
                supply();
            } catch (RuntimeException e) {
                sink.putAscii(value);
            }
        }

        void putAsciiQuoted(LogRecord rec, CharSequence value) {
            rec.putAsciiQuoted(value);
        }

        void putAsciiRange(LogRecord rec, CharSequence value) {
            rec.putAscii(value, 0, 1);
        }

        void putAsciiUpcastCharSink(Log log, CharSequence value) {
            CharSink<?> sink = log.info();
            sink.putAscii(value);
        }

        void putAsciiUpcastObject(Log log, CharSequence value) {
            Object obj = log.info();
            ((Utf8Sink) obj).putAscii(value);
        }

        void putAsciiUpcastUtf8Sink(Log log, CharSequence value) {
            Utf8Sink sink = log.info();
            sink.putAscii(value);
        }

        void stringConcat(Log log, String value) {
            log.info().$("prefix=" + value).$();
        }

        void switchDynamicBranch(Log log, int kind, String value) {
            log.info().$(switch (kind) {
                case 0 -> "zero";
                default -> value;
            }).$();
        }

        void switchNonAsciiBranch(Log log, int kind) {
            log.info().$(switch (kind) {
                case 0 -> "zero";
                default -> "t\u00e4ble";
            }).$();
        }

        void ternaryDynamicBranch(Log log, boolean isFlag, String value) {
            log.info().$(isFlag ? value : "ascii").$();
        }

        void ternaryNonAsciiBranch(Log log, boolean isFlag) {
            log.info().$(isFlag ? "t\u00e4ble" : "ascii").$();
        }

        void ternaryNullBranch(Log log, boolean isFlag) {
            log.info().$(isFlag ? "ascii" : null).$();
        }

        private String supply() {
            return "x";
        }
    }

    @SuppressWarnings("unused")
    private static final class ValidDelegatingLogRecord implements LogRecord {
        private final LogRecord delegate;
        private final Utf8StringSink internalSink = new Utf8StringSink();

        ValidDelegatingLogRecord(LogRecord delegate) {
            this.delegate = delegate;
        }

        @Override
        public void $() {
            delegate.$();
        }

        @Override
        public LogRecord $(@Nullable CharSequence sequence) {
            delegate.$(sequence);
            internalSink.putAscii("ok").putAscii('!');
            return this;
        }

        @Override
        public LogRecord $(@Nullable Utf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $(int x) {
            return this;
        }

        @Override
        public LogRecord $(double x) {
            return this;
        }

        @Override
        public LogRecord $(long l) {
            return this;
        }

        @Override
        public LogRecord $(boolean x) {
            return this;
        }

        @Override
        public LogRecord $(char c) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Throwable e) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable File x) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Object x) {
            return this;
        }

        @Override
        public LogRecord $(@Nullable Sinkable x) {
            return this;
        }

        @Override
        public LogRecord $256(long a, long b, long c, long d) {
            return this;
        }

        @Override
        public LogRecord $hex(long value) {
            return this;
        }

        @Override
        public LogRecord $hexPadded(long value) {
            return this;
        }

        @Override
        public LogRecord $ip(long ip) {
            return this;
        }

        @Override
        public LogRecord $safe(@NotNull CharSequence sequence, int lo, int hi) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable Utf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $safe(long lo, long hi) {
            return this;
        }

        @Override
        public LogRecord $safe(@Nullable CharSequence sequence) {
            return this;
        }

        @Override
        public LogRecord $size(long memoryBytes) {
            return this;
        }

        @Override
        public LogRecord $substr(int from, @Nullable DirectUtf8Sequence sequence) {
            return this;
        }

        @Override
        public LogRecord $ts(long x) {
            return this;
        }

        @Override
        public LogRecord $ts(TimestampDriver driver, long x) {
            return this;
        }

        @Override
        public LogRecord $uuid(long lo, long hi) {
            return this;
        }

        @Override
        public boolean isEnabled() {
            return true;
        }

        @Override
        public LogRecord microTime(long x) {
            return this;
        }

        @Override
        public Utf8Sink put(byte b) {
            return this;
        }

        @Override
        public LogRecord put(char c) {
            return this;
        }

        @Override
        public Utf8Sink put(@Nullable Utf8Sequence us) {
            return this;
        }

        @Override
        public Utf8Sink putNonAscii(long lo, long hi) {
            return this;
        }

        @Override
        public int[] ryuScratch() {
            return new int[1];
        }

        @Override
        public LogRecord ts() {
            return this;
        }
    }

    @SuppressWarnings("unused")
    private static final class ValidFixtures {
        private static final String COMPILE_TIME_ASCII = "compile-time-ascii";

        void asciiConstant(Log log) {
            log.info().$("pure ascii\u007f").$(COMPILE_TIME_ASCII).$();
        }

        void asciiNestedTernary(Log log, boolean isFirst, boolean isSecond) {
            log.info().$(isFirst ? "one" : (isSecond ? "two" : "three")).$();
        }

        void asciiSwitch(Log log, int kind) {
            log.info().$(switch (kind) {
                case 0 -> "zero";
                case 1 -> "one";
                default -> "other";
            }).$();
        }

        void asciiTernary(Log log, boolean isFlag) {
            log.info().$(isFlag ? "yes" : "no").$();
        }

        void nonLogRecordSinkPutAscii(Utf8StringSink sink, CharSequence value) {
            sink.putAscii(value);
        }

        void safeDynamicAndNonAscii(Log log, CharSequence value) {
            log.info().$safe(value).$safe("t\u00e4ble").$();
        }
    }
}
