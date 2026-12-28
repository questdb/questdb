#!/usr/bin/env python3
"""Unit tests for ci/check_x86_avx.py."""

import io
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_x86_avx as chk


def _clean_avx_pair():
    """Minimal valid ELF (elf64-x86-64) disassembly with both AVX2 and AVX-512 entries."""
    return [
        "libquestdbr.so:     file format elf64-x86-64",
        "",
        "0000000000001000 <questdbr::kernel::simd::avx2::run::<questdbr::kernel::sort::run::Radix>>:",
        "    1000:\tvmovdqu\tymm0, ymmword ptr [rdi]",
        "    1004:\tdec\trsi",
        "    1007:\tjne\t1000 <questdbr::kernel::simd::avx2::run::<questdbr::kernel::sort::run::Radix>>",
        "    1009:\tvzeroupper",
        "    100c:\tret",
        "",
        "0000000000002000 <questdbr::kernel::simd::avx512::run::<questdbr::kernel::sort::run::Radix>>:",
        "    2000:\tvmovdqu64\tzmm0, zmmword ptr [rdi]",
        "    2006:\tdec\trsi",
        "    2009:\tjne\t2000 <questdbr::kernel::simd::avx512::run::<questdbr::kernel::sort::run::Radix>>",
        "    200b:\tvzeroupper",
        "    200e:\tret",
    ]


class CheckX86AvxTest(unittest.TestCase):
    def test_count_loops_gnu_bare_hex_and_llvm_0x_and_no_register_false_positive(self):
        insns = [
            ("1000", "vmovdqu", "ymm0, ymmword ptr [rdi]"),
            ("1004", "jmp", "eax"),
            ("1006", "jmp", "edx"),
            ("1008", "jmp", "qword ptr [rax]"),
            ("100b", "jne", "1000 <foo>"),
            ("100d", "jb", "0x1000 <foo>"),
            ("1010", "ret", ""),
        ]
        self.assertEqual(chk.count_loops(insns), 2)
        self.assertIsNone(chk.parse_branch_target("eax"))
        self.assertIsNone(chk.parse_branch_target("edx"))
        self.assertIsNone(chk.parse_branch_target("rcx"))
        self.assertEqual(chk.parse_branch_target("1000 <foo>"), 0x1000)
        self.assertEqual(chk.parse_branch_target("0x1000 <foo>"), 0x1000)

    def test_strip_jump_tables_trims_valid_macho_tail(self):
        insns = [
            ("2000", "lea", "r11, [rip + 0x20] ## 0x2030 <foo+0x30>"),
            ("2007", "movsxd", "rax, dword ptr [r11 + 4*rax]"),
            ("200b", "add", "rax, r11"),
            ("200e", "jmp", "rax"),
            ("2010", "vmovdqu", "ymm0, ymmword ptr [rdi]"),
            ("2014", "vzeroupper", ""),
            ("2017", "ret", ""),
            ("2018", "nop", "dword ptr [rax]"),
            # Tail jump table bytes falsely decoded as legacy SSE:
            ("2030", "cvtpi2ps", "xmm7, mm7"),
            ("2034", "<unknown>", ""),
        ]
        trimmed = chk.strip_jump_tables(insns)
        self.assertEqual([a for a, _, _ in trimmed], ["2000", "2007", "200b", "200e", "2010", "2014", "2017", "2018"])
        self.assertEqual(chk.count_legacy_sse(trimmed), 0)

    def test_strip_jump_tables_keeps_real_sse_code_after_embedded_table(self):
        insns = [
            ("2000", "test", "rdi, rdi"),
            ("2003", "je", "0x2040 <foo+0x40>"),
            ("2005", "lea", "r11, [rip + 0x24] ## 0x2030 <foo+0x30>"),
            ("200c", "movsxd", "rax, dword ptr [r11 + 4*rax]"),
            ("2010", "add", "rax, r11"),
            ("2013", "jmp", "rax"),
            ("2015", "ret", ""),
            # Embedded jump table at 0x2030 followed by real code at 0x2040!
            ("2030", "<unknown>", ""),
            ("2040", "movapd", "xmm0, xmm1"),
            ("2044", "ret", ""),
        ]
        kept = chk.strip_jump_tables(insns)
        self.assertEqual(len(kept), len(insns))
        self.assertEqual(chk.count_legacy_sse(kept), 1)

    def test_strip_jump_tables_rejects_non_dispatch_lea_and_non_terminator(self):
        # LEA not paired with jump-table dispatch -> must NOT strip.
        non_jt = [
            ("2000", "lea", "rax, [rip + 0x10] ## 0x2020 <foo+0x20>"),
            ("2007", "ret", ""),
            ("2020", "movapd", "xmm0, xmm1"),
        ]
        self.assertEqual(len(chk.strip_jump_tables(non_jt)), 3)

        # Paired LEA, but instruction before cut is NOT a terminator/nop -> must NOT strip.
        fallthrough = [
            ("2000", "lea", "r11, [rip + 0x20] ## 0x2030 <foo+0x30>"),
            ("2007", "movsxd", "rax, dword ptr [r11 + 4*rax]"),
            ("200b", "add", "rax, r11"),
            ("200e", "jmp", "rax"),
            ("202c", "mov", "eax, 1"),
            ("2030", "movapd", "xmm0, xmm1"),
        ]
        self.assertEqual(len(chk.strip_jump_tables(fallthrough)), 6)

    def test_comment_addr_re_anchors_at_start_and_ignores_literal_pool_text(self):
        # Anchored comment regex must ignore embedded numbers in descriptive comments,
        # while parsing both llvm-objdump (`## 0x2030`) and GNU objdump (`# 2030`).
        literal_pool = [
            ("2000", "lea", 'r11, [rip + 0x20] ## literal pool for: "2030"'),
            ("2007", "movsxd", "rax, dword ptr [r11 + 4*rax]"),
            ("200b", "add", "rax, r11"),
            ("200e", "jmp", "rax"),
            ("2010", "ret", ""),
            ("2030", "movapd", "xmm0, xmm1"),
        ]
        self.assertEqual(len(chk.strip_jump_tables(literal_pool)), 6)

        for comment in ("## 0x2030 <foo+0x30>", "# 2030 <foo+0x30>"):
            with self.subTest(comment=comment):
                insns = [
                    ("2000", "lea", f"r11, [rip + 0x20] {comment}"),
                    ("2007", "movsxd", "rax, dword ptr [r11 + 4*rax]"),
                    ("200b", "add", "rax, r11"),
                    ("200e", "jmp", "rax"),
                    ("2010", "ret", ""),
                    ("2030", "cvtpi2ps", "xmm7, mm7"),
                ]
                trimmed = chk.strip_jump_tables(insns)
                self.assertEqual(len(trimmed), 5)
                self.assertEqual(chk.count_legacy_sse(trimmed), 0)

    def test_parse_lines_strips_jump_tables_only_for_macho(self):
        body = [
            "",
            "0000000000002000 <questdbr::kernel::simd::avx2::run::<questdbr::kernel::expr::ops::Print>>:",
            "    2000:\tlea\tr11, [rip + 0x20] ## 0x2030 <foo+0x30>",
            "    2007:\tmovsxd\trax, dword ptr [r11 + 4*rax]",
            "    200b:\tadd\trax, r11",
            "    200e:\tjmp\trax",
            "    2010:\tret",
            "    2030:\tcvtpi2ps\txmm7, mm7",
        ]
        macho = chk.parse_lines(["libquestdbr.dylib:\tfile format mach-o 64-bit x86-64"] + body)
        elf = chk.parse_lines(["libquestdbr.so:     file format elf64-x86-64"] + body)
        self.assertEqual(macho[0][2], 5)
        self.assertEqual(chk.count_legacy_sse(macho[0][3]), 0)
        self.assertEqual(elf[0][2], 6)
        self.assertEqual(chk.count_legacy_sse(elf[0][3]), 1)

    def test_legacy_sse_ignores_comments_and_requires_xmm_register(self):
        insns = [
            ("1000", "lea", "rdi, [rip + 0x10] # symbol_xmm_helper"),
            ("1007", "vmovdqu", "xmm0, xmmword ptr [rdi]"),
            ("100b", "movdqu", "xmm1, xmmword ptr [rsi] # legacy"),
        ]
        self.assertEqual(chk.count_legacy_sse(insns), 1)

    def test_clean_elf_passes(self):
        buf = io.StringIO()
        entries = chk.parse_lines(_clean_avx_pair())
        rc = chk.check(entries, stream=buf)
        self.assertEqual(rc, 0, buf.getvalue())
        self.assertIn("avx2_entries: 1", buf.getvalue())
        self.assertIn("avx512_entries: 1", buf.getvalue())
        self.assertIn("stubs: 0", buf.getvalue())
        self.assertIn("lost: 0", buf.getvalue())
        self.assertIn("sse_helpers: 0", buf.getvalue())

    def test_fails_when_zero_avx_entries(self):
        # Missing AVX-512 entries.
        lines = _clean_avx_pair()[:8]
        buf = io.StringIO()
        rc = chk.check(chk.parse_lines(lines), stream=buf)
        self.assertEqual(rc, 1)
        self.assertIn("avx512_entries: 0", buf.getvalue())

    def test_detects_stub_even_over_60_insns(self):
        lines = _clean_avx_pair() + [
            "",
            "0000000000003000 <questdbr::kernel::simd::avx2::run::<questdbr::kernel::join::lay::BigStub>>:",
        ]
        # 65 loop-free setup instructions followed by a jump to an SSE2 looped body.
        for i in range(65):
            lines.append(f"    {0x3000 + i * 2:x}:\tmov\trax, rdi")
        lines.append("    3090:\tjmp\t4000 <questdbr::kernel::join::lay::sse_body>")
        lines += [
            "",
            "0000000000004000 <questdbr::kernel::join::lay::sse_body>:",
            "    4000:\tadd\trax, 1",
            "    4004:\tdec\trsi",
            "    4007:\tjne\t4000 <questdbr::kernel::join::lay::sse_body>",
            "    4009:\tret",
        ]
        buf = io.StringIO()
        rc = chk.check(chk.parse_lines(lines), stream=buf)
        self.assertEqual(rc, 1)
        self.assertIn("stubs: 1", buf.getvalue())

    def test_detects_lost_features(self):
        lines = _clean_avx_pair() + [
            "",
            "0000000000005000 <questdbr::kernel::simd::avx2::run::<questdbr::kernel::expr::ops::Bad>>:",
            "    5000:\tmovdqu\txmm0, xmmword ptr [rdi]",
            "    5004:\tret",
        ]
        buf = io.StringIO()
        rc = chk.check(chk.parse_lines(lines), stream=buf)
        self.assertEqual(rc, 1)
        self.assertIn("lost: 1", buf.getvalue())

    def test_detects_regressed_sse_helper_called_from_avx_loop_and_allows_scalar_and_dispatch(self):
        lines = _clean_avx_pair() + [
            "",
            "0000000000006000 <questdbr::kernel::simd::avx2::run::<questdbr::kernel::expr::ops::pattern::like::Scan>>:",
            "    6000:\tvmovdqu\tymm0, ymmword ptr [rdi]",
            "    6004:\tcall\t7000 <questdbr::kernel::expr::ops::pattern::search::Needle::find>",
            "    6009:\tcall\t8000 <questdbr::kernel::expr::errors::cold_scalar_loop>",
            "    600e:\tcall\t9000 <questdbr::kernel::expr::ops::text::utf::is_utf8>",
            "    6013:\tdec\trsi",
            "    6016:\tjne\t6000 <questdbr::kernel::simd::avx2::run::<questdbr::kernel::expr::ops::pattern::like::Scan>>",
            "    6018:\tvzeroupper",
            "    601b:\tret",
            "",
            # Regressed SSE2 helper (loop + legacy SSE, v == 0) -> MUST FAIL.
            "0000000000007000 <questdbr::kernel::expr::ops::pattern::search::Needle::find>:",
            "    7000:\tpcmpeqb\txmm0, xmm1",
            "    7004:\tdec\trsi",
            "    7007:\tjne\t7000 <questdbr::kernel::expr::ops::pattern::search::Needle::find>",
            "    7009:\tret",
            "",
            # Cold scalar error helper (loop, p == 0) -> ALLOWED.
            "0000000000008000 <questdbr::kernel::expr::errors::cold_scalar_loop>:",
            "    8000:\tadd\trax, 1",
            "    8004:\tdec\trsi",
            "    8007:\tjne\t8000 <questdbr::kernel::expr::errors::cold_scalar_loop>",
            "    8009:\tret",
            "",
            # Runtime tier dispatcher (calls avx2::run) -> ALLOWED.
            "0000000000009000 <questdbr::kernel::expr::ops::text::utf::is_utf8>:",
            "    9000:\tcall\t1000 <questdbr::kernel::simd::avx2::run::<questdbr::kernel::sort::run::Radix>>",
            "    9005:\tpcmpeqb\txmm0, xmm1",
            "    9009:\tdec\trsi",
            "    900c:\tjne\t9005 <questdbr::kernel::expr::ops::text::utf::is_utf8+0x5>",
            "    900e:\tret",
        ]
        buf = io.StringIO()
        rc = chk.check(chk.parse_lines(lines), stream=buf)
        self.assertEqual(rc, 1)
        self.assertIn("sse_helpers: 1", buf.getvalue())
        self.assertIn("Needle::find", buf.getvalue())
        self.assertNotIn("cold_scalar_loop", buf.getvalue())
        self.assertNotIn("utf::is_utf8", buf.getvalue())

    def test_auto_guards_call_out_of_line_modules_and_supports_all_sse_helpers(self):
        lines = _clean_avx_pair() + [
            "",
            # Declares `call_out_of_line` in `custom::mod`, which auto-guards `custom::mod::*`
            # including non-generic struct methods like `custom::mod::Helper::regressed_sse`,
            # while NOT matching sibling prefix `custom::mod2::foo`.
            "0000000000006000 <questdbr::kernel::simd::avx2::call_out_of_line::<questdbr::kernel::custom::mod::Fast>>:",
            "    6000:\tvmovdqu\tymm0, ymmword ptr [rdi]",
            "    6004:\tcall\t7000 <questdbr::kernel::custom::mod::regressed_sse>",
            "    6009:\tcall\t7100 <questdbr::kernel::custom::mod::Helper::regressed_sse>",
            "    600e:\tcall\t7200 <questdbr::kernel::custom::mod2::foo>",
            "    6013:\tcall\t8000 <questdbr::kernel::expr::arena::next_chunk>",
            "    6018:\tdec\trdx",
            "    601b:\tjne\t6000 <questdbr::kernel::simd::avx2::call_out_of_line::<questdbr::kernel::custom::mod::Fast>>",
            "    601d:\tvzeroupper",
            "    6020:\tret",
            "",
            "0000000000007000 <questdbr::kernel::custom::mod::regressed_sse>:",
            "    7000:\tpcmpeqb\txmm0, xmm1",
            "    7004:\tdec\trsi",
            "    7007:\tjne\t7000 <questdbr::kernel::custom::mod::regressed_sse>",
            "    7009:\tret",
            "",
            "0000000000007100 <questdbr::kernel::custom::mod::Helper::regressed_sse>:",
            "    7100:\tpcmpeqb\txmm0, xmm1",
            "    7104:\tdec\trsi",
            "    7107:\tjne\t7100 <questdbr::kernel::custom::mod::Helper::regressed_sse>",
            "    7109:\tret",
            "",
            # Sibling prefix `custom::mod2` must NOT match `custom::mod`.
            "0000000000007200 <questdbr::kernel::custom::mod2::foo>:",
            "    7200:\tpcmpeqb\txmm0, xmm1",
            "    7204:\tdec\trsi",
            "    7207:\tjne\t7200 <questdbr::kernel::custom::mod2::foo>",
            "    7209:\tret",
            "",
            # Unrelated cold allocator helper outside guarded scope.
            "0000000000008000 <questdbr::kernel::expr::arena::next_chunk>:",
            "    8000:\tmovups\txmm0, xmmword ptr [rdi]",
            "    8004:\tdec\trsi",
            "    8007:\tjne\t8000 <questdbr::kernel::expr::arena::next_chunk>",
            "    8009:\tret",
        ]
        entries = chk.parse_lines(lines)
        buf_default = io.StringIO()
        self.assertEqual(chk.check(entries, stream=buf_default), 1)
        self.assertIn("sse_helpers: 2", buf_default.getvalue())
        self.assertIn("custom::mod::regressed_sse", buf_default.getvalue())
        self.assertIn("custom::mod::Helper::regressed_sse", buf_default.getvalue())
        self.assertNotIn("custom::mod2::foo", buf_default.getvalue())
        self.assertNotIn("next_chunk", buf_default.getvalue())

        buf_all = io.StringIO()
        self.assertEqual(chk.check(entries, stream=buf_all, all_sse_helpers=True), 1)
        self.assertIn("sse_helpers: 4", buf_all.getvalue())
        self.assertIn("custom::mod2::foo", buf_all.getvalue())
        self.assertIn("next_chunk", buf_all.getvalue())


if __name__ == "__main__":
    unittest.main()
