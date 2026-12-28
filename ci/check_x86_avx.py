#!/usr/bin/env python3
"""Verify that x86-64 AVX2 and AVX-512 kernel functions in libquestdbr are not compiled as SSE2.

Checks four invariants on an x86-64 release build of libquestdbr:
1. Coverage: both AVX2 and AVX-512 tier entry points exist in the binary.
2. Stub entry points: loop-free `simd::avx2` / `simd::avx512` `run` or
   `call_out_of_line` entry points do not jump or call into a non-AVX
   `kernel::` function containing a loop with zero VEX/EVEX (`v*`) instructions.
3. Lost target features: no `simd::avx2` / `simd::avx512` symbol contains
   legacy non-VEX SSE instructions (`xmmN` operand with an opcode not starting
   with `v`).
4. SSE2 helpers called from AVX code: no `simd::avx2` / `simd::avx512` function
   (looped or not) calls or jumps to a guarded non-AVX, non-dispatching
   `kernel::` helper containing a loop with legacy SSE instructions (`v == 0`).
   Guarded helpers include every module that uses `Simd::call` (`call_out_of_line`)
   plus the hot SIMD helper namespaces; pass `--all-sse-helpers` to audit every
   `kernel::` callee crate-wide (including cold/error/setup helpers).
"""

import argparse
import collections
import os
import re
import shutil
import subprocess
import sys
import zlib

HEADER_RE = re.compile(r"^([0-9a-f]+) <(.+)>:$")
INSN_RE = re.compile(r"^\s*([0-9a-f]+):\s+(.+?)\s*$")
TARGET_RE = re.compile(r"(?:0x)?([0-9a-f]+)(?:\s|<|$)")
COMMENT_ADDR_RE = re.compile(r"^#*\s*(?:0x)?([0-9a-f]+)(?:\s|<|$)")
LEGACY_XMM_RE = re.compile(r"\bxmm\d+\b")
REG_RE = re.compile(r"^[a-z][a-z0-9]*$")
TIER_AVX2_ENTRY_RE = re.compile(r"simd::avx2::(?:run(?:_\w+)?|call_out_of_line)::<")
TIER_AVX512_ENTRY_RE = re.compile(r"simd::avx512::(?:run(?:_\w+)?|call_out_of_line)::<")
TIER_ENTRY_RE = re.compile(r"simd::avx(2|512)::(?:run(?:_\w+)?|call_out_of_line)::<")
CALL_OOL_RE = re.compile(r"simd::avx(?:2|512)::call_out_of_line::<")
TIER_ANY_RE = re.compile(r"simd::avx(2|512)")
MOD_RE = re.compile(r"kernel::(?!simd)((?:\w+::)*\w+)")
GUARDED_HELPER_RE = re.compile(
    r"kernel::(?:"
    r"expr::ops::(?:pattern|sets|text::replace)::"
    r"|sort::"
    r"|time::(?:asof|kept|horizon|markout|table|window::frames)::"
    r")"
)
TERMINATORS_OR_NOP = frozenset(
    {"ret", "retq", "jmp", "jmpq", "ud2", "int3", "nop", "nopl", "nopw"}
)
JT_LOOKAHEAD = 12


def find_objdump(requested):
    if requested:
        return requested
    for candidate in (
        "/opt/homebrew/opt/llvm@22/bin/llvm-objdump",
        "/opt/homebrew/opt/llvm/bin/llvm-objdump",
        shutil.which("llvm-objdump"),
        shutil.which("objdump"),
    ):
        if candidate and os.path.isfile(candidate):
            return candidate
    raise SystemExit("error: could not find llvm-objdump or objdump")


def split_comment(ar):
    if "#" in ar:
        operands, comment = ar.split("#", 1)
        return operands.strip(), comment.strip()
    return ar.strip(), ""


def parse_branch_target(ar):
    operands, _ = split_comment(ar)
    m = TARGET_RE.match(operands)
    return int(m.group(1), 16) if m else None


def count_loops(insns):
    ix = {int(ad, 16): idx for idx, (ad, _, _) in enumerate(insns)}
    count = 0
    for idx, (_, op, ar) in enumerate(insns):
        if op.startswith("j"):
            target = parse_branch_target(ar)
            if target is not None and target in ix and ix[target] <= idx:
                count += 1
    return count


def count_legacy_sse(insns):
    return sum(
        1
        for _, op, ar in insns
        if not op.startswith("v") and LEGACY_XMM_RE.search(split_comment(ar)[0])
    )


def short_name(name):
    return re.sub(
        r"questdbr::kernel::|core::iter::[a-z:]*|core::ops::function::",
        "",
        name,
    )


def _is_jt_dispatch(insns, start_idx, reg):
    """Return True if a jump-table lookup + indirect jmp using `reg` follows `start_idx`."""
    reg_pat = re.compile(rf"\b{re.escape(reg)}\b")
    indexed_pat = re.compile(
        rf"\[[^\]]*(?:\b{re.escape(reg)}\b[^\]]*4\*|4\*[^\]]*\b{re.escape(reg)}\b)"
    )
    has_table_op = False
    for _, op, ar in insns[start_idx + 1 : start_idx + 1 + JT_LOOKAHEAD]:
        if op in ("ret", "retq", "ud2"):
            break
        operands, _ = split_comment(ar)
        if indexed_pat.search(operands) or (op == "add" and reg_pat.search(operands)):
            has_table_op = True
        if has_table_op and op in ("jmp", "jmpq") and parse_branch_target(ar) is None:
            return True
    return False


def strip_jump_tables(insns):
    """Trim trailing in-function switch jump tables placed in __TEXT on Mach-O.

    A candidate base address from `lea <reg>, [rip + ...]` is accepted only if:
    1. A jump-table lookup/add using `<reg>` followed by an indirect `jmp`
       appears shortly after the `lea`.
    2. The instruction immediately preceding the cut is a terminator or nop.
    3. No instruction before the cut branches or calls to an address at or
       after the cut (so real code placed after an embedded table is kept).
    """
    if len(insns) < 2:
        return insns
    addrs = [int(ad, 16) for ad, _, _ in insns]
    start, end = addrs[0], addrs[-1]

    candidates = set()
    for idx, (_, op, ar) in enumerate(insns):
        if op != "lea":
            continue
        operands, comment = split_comment(ar)
        if "[rip" not in operands or "," not in operands or not comment:
            continue
        reg = operands.split(",", 1)[0].strip()
        if not REG_RE.match(reg):
            continue
        m = COMMENT_ADDR_RE.search(comment)
        if not m:
            continue
        target = int(m.group(1), 16)
        if start < target <= end and _is_jt_dispatch(insns, idx, reg):
            candidates.add(target)

    for cand in sorted(candidates):
        cut_idx = next((i for i, a in enumerate(addrs) if a >= cand), None)
        if cut_idx is None or cut_idx == 0:
            continue
        prev_op = insns[cut_idx - 1][1]
        if prev_op not in TERMINATORS_OR_NOP:
            continue
        has_reachable_after = False
        for _, op, ar in insns[:cut_idx]:
            if op.startswith("j") or op.startswith("call"):
                t = parse_branch_target(ar)
                if t is not None and cand <= t <= end:
                    has_reachable_after = True
                    break
        if not has_reachable_after:
            return insns[:cut_idx]
    return insns


def parse_lines(lines, index_dir=None, is_macho=False):
    funcs_bin = None
    names_tsv = None
    if index_dir:
        os.makedirs(index_dir, exist_ok=True)
        funcs_bin = open(os.path.join(index_dir, "funcs.bin"), "wb")
        names_tsv = open(os.path.join(index_dir, "names.tsv"), "w")

    entries = []
    cur_name = None
    cur_insns = []

    def flush():
        nonlocal cur_name, cur_insns
        if cur_name is None or not cur_insns:
            cur_name = None
            cur_insns = []
            return
        if is_macho:
            cur_insns = strip_jump_tables(cur_insns)
        if not cur_insns:
            cur_name = None
            cur_insns = []
            return
        start_addr = int(cur_insns[0][0], 16)
        count = len(cur_insns)
        if funcs_bin is not None:
            raw = "\n".join(
                f"{ad}\t{op}\t{ar.replace(chr(9), ' ')}" for ad, op, ar in cur_insns
            ).encode()
            blob = zlib.compress(raw, level=1)
            off = funcs_bin.tell()
            funcs_bin.write(blob)
            names_tsv.write(f"{off}\t{len(blob)}\t{count}\t{cur_name}\n")
        if "kernel::" in cur_name:
            entries.append((start_addr, cur_name, count, cur_insns))
        else:
            entries.append((start_addr, cur_name, count, None))
        cur_name = None
        cur_insns = []

    try:
        for line in lines:
            if cur_name is None and "file format" in line:
                if "mach-o" in line.lower():
                    is_macho = True
                continue
            m = HEADER_RE.match(line)
            if m:
                flush()
                cur_name = m.group(2)
                continue
            if cur_name is None:
                continue
            m = INSN_RE.match(line)
            if not m:
                continue
            addr = m.group(1)
            rest = m.group(2)
            if "\t" in rest:
                op, ar = rest.split("\t", 1)
            elif " " in rest:
                op, ar = rest.split(" ", 1)
            else:
                op, ar = rest, ""
            cur_insns.append((addr, op.strip(), ar.strip()))
        flush()
    finally:
        if funcs_bin is not None:
            funcs_bin.close()
        if names_tsv is not None:
            names_tsv.close()

    return entries


def parse_disassembly(binary, objdump, index_dir=None):
    cmd = [
        objdump,
        "-d",
        "--demangle",
        "-M",
        "intel",
        "--no-show-raw-insn",
        binary,
    ]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True, bufsize=1 << 20)
    assert proc.stdout is not None
    entries = parse_lines(proc.stdout, index_dir=index_dir)
    rc = proc.wait()
    if rc != 0:
        raise SystemExit(f"error: {objdump} exited with status {rc}")
    return entries


def _module_prefix(name):
    """Return the module path before the final type/function segment inside `kernel::`."""
    m = MOD_RE.search(name)
    if not m:
        return None
    parts = m.group(1).split("::")
    return "::".join(parts[:-1]) if len(parts) > 1 else parts[0]


def check(entries, top=0, stream=None, all_sse_helpers=False):
    if stream is None:
        stream = sys.stdout
    by_addr = {addr: (name, count, insns) for addr, name, count, insns in entries}

    # Any module that defines a `call_out_of_line` (`Simd::call`) tier helper is
    # automatically guarded against direct non-AVX SSE2 helper regressions.
    ool_modules = set()
    for _, name, _, _ in entries:
        if CALL_OOL_RE.search(name):
            mod = _module_prefix(name)
            if mod:
                ool_modules.add(mod)

    # Precompute non-AVX kernel function properties and detect runtime tier dispatchers
    # (functions that themselves dispatch into `simd::avx2` / `simd::avx512`).
    callee_info = {}
    for addr, name, count, insns in entries:
        if insns is None or TIER_ANY_RE.search(name):
            continue
        has_avx_dispatch = False
        for _, op, ar in insns:
            if op in ("jmp", "jmpq") or op.startswith("call"):
                target = parse_branch_target(ar)
                if target is not None and target in by_addr:
                    if TIER_ANY_RE.search(by_addr[target][0]):
                        has_avx_dispatch = True
                        break
        loops = count_loops(insns)
        vex = sum(1 for _, op, _ in insns if op.startswith("v"))
        legacy = count_legacy_sse(insns)
        mod = _module_prefix(name)
        is_guarded = (
            all_sse_helpers
            or GUARDED_HELPER_RE.search(name) is not None
            or (mod is not None and any(mod == m or mod.startswith(m + "::") for m in ool_modules))
        )
        callee_info[addr] = (name, count, loops, vex, legacy, has_avx_dispatch, is_guarded)

    avx2_entries = 0
    avx512_entries = 0
    stubs = collections.defaultdict(list)
    lost = {}
    sse_helpers = collections.defaultdict(set)

    for addr, name, count, insns in entries:
        if insns is None:
            continue

        if TIER_AVX2_ENTRY_RE.search(name):
            avx2_entries += 1
        elif TIER_AVX512_ENTRY_RE.search(name):
            avx512_entries += 1

        is_avx = TIER_ANY_RE.search(name) is not None
        if not is_avx:
            continue

        leg = count_legacy_sse(insns)
        if leg:
            lost[addr] = (name, count, leg)

        is_loop_free_entry = TIER_ENTRY_RE.search(name) is not None and count_loops(insns) == 0

        for _, op, ar in insns:
            if op not in ("jmp", "jmpq") and not op.startswith("call"):
                continue
            target = parse_branch_target(ar)
            if target is None or target not in callee_info:
                continue
            g, c2, l2, v2, p2, has_avx_dispatch, is_guarded = callee_info[target]
            if has_avx_dispatch:
                continue
            if is_loop_free_entry and l2 > 0 and v2 == 0:
                mm = MOD_RE.search(g)
                key = mm.group(1) if mm else "?"
                stubs[key].append((name, g, c2, l2, p2))
            if is_guarded and l2 > 0 and p2 > 0 and v2 == 0:
                sse_helpers[target].add(name)

    print(f"avx2_entries: {avx2_entries}", file=stream)
    print(f"avx512_entries: {avx512_entries}", file=stream)
    if avx2_entries == 0 or avx512_entries == 0:
        print(
            "error: expected non-zero AVX2 and AVX-512 entry points in binary",
            file=stream,
        )

    stub_count = sum(len(v) for v in stubs.values())
    print(f"stubs: {stub_count}", file=stream)
    for key, vals in sorted(stubs.items(), key=lambda t: -len(t[1])):
        lo = min(x[2] for x in vals)
        hi = max(x[2] for x in vals)
        sse = max(x[4] for x in vals)
        print(
            f"  {key}: {len(vals)} entry points, body {lo}-{hi} ins, "
            f"legacy sse {sse} | {short_name(vals[0][1])[:140]}",
            file=stream,
        )

    print(f"lost: {len(lost)}", file=stream)
    if lost:
        callers = collections.defaultdict(collections.Counter)
        for _, name, _, insns in entries:
            if insns is None:
                continue
            for _, op, ar in insns:
                if op.startswith("call") or op in ("jmp", "jmpq"):
                    target = parse_branch_target(ar)
                    if target is not None and target in lost and lost[target][0] != name:
                        callers[target][name] += 1
        grouped = collections.defaultdict(list)
        for ad, (name, count, leg) in lost.items():
            mm = MOD_RE.search(name)
            grouped[mm.group(1) if mm else "?"].append((name, count, leg, ad))
        for key, vals in sorted(grouped.items(), key=lambda t: -sum(x[1] for x in t[1])):
            t = collections.Counter("512" if "avx512" in x[0] else "2" for x in vals)
            print(
                f"  == {key}: {len(vals)} functions "
                f"(avx2 {t['2']}, avx512 {t['512']}), {sum(x[1] for x in vals)} ins",
                file=stream,
            )
            for name, count, leg, ad in sorted(vals, key=lambda x: -x[1])[:3]:
                print(
                    f"     {count} ins, {leg} legacy sse: {short_name(name)[:200]}",
                    file=stream,
                )
                for caller, ncalls in callers[ad].most_common(2):
                    print(f"          <- {ncalls}x {short_name(caller)[:180]}", file=stream)

    print(f"sse_helpers: {len(sse_helpers)}", file=stream)
    for target, who in sorted(sse_helpers.items(), key=lambda t: -len(t[1])):
        g, c2, l2, _, p2, _, _ = callee_info[target]
        print(
            f"  {len(who):4} callers | {c2} ins, {l2} loops, {p2} legacy sse | "
            f"{short_name(g)[:140]}",
            file=stream,
        )
        for caller in sorted(who)[:2]:
            print(f"        <- {short_name(caller)[:160]}", file=stream)

    if top > 0:
        total_ins = sum(c for _, _, c, _ in entries)
        kernel_ins = sum(c for _, n, c, _ in entries if "kernel::" in n)
        print(f"\ntotal instructions: {total_ins:,} (kernel: {kernel_ins:,})", file=stream)
        by_mod = collections.Counter()
        for _, n, c, _ in entries:
            if "kernel::" in n:
                mm = MOD_RE.search(n)
                mod = "::".join(mm.group(1).split("::")[:2]) if mm else "other"
                by_mod[mod] += c
        print(f"top {min(top, len(by_mod))} kernel modules by instruction count:", file=stream)
        for mod, c in by_mod.most_common(top):
            print(f"  {c:10,} ins  {mod}", file=stream)
        print(f"top {top} largest functions:", file=stream)
        for _, n, c, _ in sorted(entries, key=lambda x: -x[2])[:top]:
            print(f"  {c:10,} ins  {short_name(n)[:160]}", file=stream)

    is_ok = (
        avx2_entries > 0
        and avx512_entries > 0
        and stub_count == 0
        and len(lost) == 0
        and len(sse_helpers) == 0
    )
    return 0 if is_ok else 1


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("binary", help="Path to x86-64 libquestdbr.dylib or libquestdbr.so")
    ap.add_argument("--objdump", help="Path to llvm-objdump or objdump")
    ap.add_argument(
        "--index-dir",
        help="Optional directory to write compressed disassembly index (names.tsv and funcs.bin)",
    )
    ap.add_argument(
        "--top",
        type=int,
        default=0,
        help="Print top N largest kernel modules and functions by instruction count",
    )
    ap.add_argument(
        "--all-sse-helpers",
        action="store_true",
        help="Flag every non-AVX kernel callee with a legacy-SSE loop, including cold/setup helpers",
    )
    args = ap.parse_args()
    objdump = find_objdump(args.objdump)
    entries = parse_disassembly(args.binary, objdump, args.index_dir)
    sys.exit(check(entries, top=args.top, all_sse_helpers=args.all_sse_helpers))


if __name__ == "__main__":
    main()
