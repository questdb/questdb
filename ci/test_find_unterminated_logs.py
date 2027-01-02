#!/usr/bin/env python3

import bisect
import contextlib
import importlib.util
import io
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest import mock


REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT_PATH = REPO_ROOT / "find_unterminated_logs.py"
SPEC = importlib.util.spec_from_file_location("find_unterminated_logs", SCRIPT_PATH)
LINT = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LINT)

CORE_SRC = REPO_ROOT / "core" / "src"

# The level methods of LiveViewEvent (LiveViewEvent.java). Each takes the logger
# and returns its LogRecord, so a call to one of them starts a log chain.
LIVE_VIEW_EVENT_LEVELS = ("advisory", "critical", "debug", "error", "info")

# A parameter, field or local of type LiveViewEvent: its name is followed by an
# initializer, the end of the declaration, the next parameter, the end of the
# parameter list or the colon of a for-each loop.
LIVE_VIEW_EVENT_DECLARATION_RE = re.compile(r"\bLiveViewEvent\s+(\w+)\s*[=;,):]")


def scan(java_source):
    """Return the (line, end_line) of each statement the lint reports in a Java source file."""
    with tempfile.TemporaryDirectory() as temporary_directory:
        path = Path(temporary_directory) / "A.java"
        path.write_text(java_source, encoding="utf-8")
        return [(issue["line"], issue["end_line"]) for issue in LINT.scan_file(str(path))]


def live_view_event_calls(java_source):
    """
    Return (line, is_chain_start) for each call of a LiveViewEvent level method
    in a Java source text, outside comments and strings. The receiver is a
    constant, such as LiveViewEvent.TIMELINE_RESTORED, or a name the source
    declares as a LiveViewEvent, and the call may span lines. The line is the
    one that holds the dot of the level method, and is_chain_start tells whether
    the lint's LOG_START_RE matches the call there, which the lint needs before
    it checks the chain.
    """
    declared_names = sorted(set(LIVE_VIEW_EVENT_DECLARATION_RE.findall(java_source)))
    receivers = [r"LiveViewEvent\s*\.\s*[A-Z][A-Z0-9_]*"] + [re.escape(name) for name in declared_names]
    call_re = re.compile(
        rf"\b(?:{'|'.join(receivers)})\s*(\.)\s*(?:{'|'.join(LIVE_VIEW_EVENT_LEVELS)})\s*\("
    )
    # Lines end at \n alone, as the lines the lint reads with readlines() do.
    lines = java_source.split("\n")
    line_starts = [0]
    for line in lines:
        line_starts.append(line_starts[-1] + len(line) + 1)

    calls = []
    for m in call_re.finditer(java_source):
        call_line = bisect.bisect_right(line_starts, m.start()) - 1
        call_text = lines[call_line]
        call_col = m.start() - line_starts[call_line]
        if LINT._is_comment_line(call_text.strip()) or LINT._prefix_is_in_comment_or_string(call_text, call_col):
            continue
        dot_line = bisect.bisect_right(line_starts, m.start(1)) - 1
        dot_col = m.start(1) - line_starts[dot_line]
        calls.append((dot_line + 1, LINT.LOG_START_RE.match(lines[dot_line], dot_col) is not None))
    return calls


class FindUnterminatedLogsTest(unittest.TestCase):
    def test_reports_an_unterminated_chain_started_by_a_live_view_event(self):
        source = """\
class A {
    void f(CharSequence view) {
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=").$(view);
    }
}
"""

        self.assertEqual([(3, 3)], scan(source))

    def test_reports_each_live_view_event_level(self):
        source = """\
class A {
    void f() {
        LiveViewEvent.TIMELINE_RESTORED.advisory(LOG).$("x");
        LiveViewEvent.TIMELINE_RESTORED.critical(LOG).$("x");
        LiveViewEvent.TIMELINE_RESTORED.debug(LOG).$("x");
        LiveViewEvent.TIMELINE_RESTORED.error(LOG).$("x");
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
    }
}
"""

        self.assertEqual([(3, 3), (4, 4), (5, 5), (6, 6), (7, 7)], scan(source))

    def test_reports_a_chain_started_by_an_event_variable(self):
        source = """\
class A {
    void f(LiveViewEvent event) {
        event.critical(LOG).$("x");
    }
}
"""

        self.assertEqual([(3, 3)], scan(source))

    def test_reports_each_logger_argument_form(self):
        source = """\
class A {
    void f(Log logger) {
        LiveViewEvent.TIMELINE_RESTORED.info(log).$("x");
        LiveViewEvent.TIMELINE_RESTORED.info(logger).$("x");
        LiveViewEvent.TIMELINE_RESTORED.info(log.log).$("x");
        LiveViewEvent.TIMELINE_RESTORED.info(this.log).$("x");
        LiveViewEvent.TIMELINE_RESTORED.info(LiveViewRefreshJob.LOG).$("x");
        LiveViewEvent.TIMELINE_RESTORED.info( LOG ).$("x");
    }
}
"""

        self.assertEqual([(3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8)], scan(source))

    def test_reports_an_event_chain_spanning_lines(self):
        source = """\
class A {
    void f(CharSequence view) {
        LiveViewEvent.TIMELINE_RESTORED
                .info(LOG).$("restored [view=")
                .$(view);
    }
}
"""

        self.assertEqual([(4, 5)], scan(source))

    def test_reports_an_event_chain_that_ends_in_put(self):
        source = """\
class A {
    void f() {
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x").put(']');
    }
}
"""

        self.assertEqual([(3, 3)], scan(source))

    def test_accepts_terminated_event_chains(self):
        # The last chain lacks its terminator: the lint reports it and no other.
        source = """\
class A {
    void f(CharSequence view) {
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x").$();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x").I$();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=")
                .$(view)
                .I$();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x").
                $();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
    }
}
"""

        self.assertEqual([(10, 10)], scan(source))

    def test_skips_event_records_that_terminate_elsewhere(self):
        # The last chain lacks its terminator: the lint reports it and no other.
        source = """\
class A {
    LogRecord g() {
        return LiveViewEvent.TIMELINE_RESTORED.info(LOG);
    }

    void f(LiveViewEvent event) {
        final LogRecord record = LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
        record.$();
        LogRecord next;
        next = event.info(LOG);
        next.$("y").$();
        consume(LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x"));
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
    }
}
"""

        self.assertEqual([(13, 13)], scan(source))

    def test_skips_event_calls_in_comments_and_strings(self):
        # The last chain lacks its terminator: the lint reports it and no other.
        source = """\
class A {
    /**
     * Starts a chain with {@code LiveViewEvent.TIMELINE_RESTORED.info(LOG)}.
     */
    void f() {
        // LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
        run(); // LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
        use("LiveViewEvent.TIMELINE_RESTORED.info(LOG).$(");
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
    }
}
"""

        self.assertEqual([(9, 9)], scan(source))

    def test_suppress_marker_exempts_an_event_chain(self):
        # The same chain without the marker: the lint reports it.
        source = """\
class A {
    void f() {
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x"); // unterminated-log-ok
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
    }
}
"""

        self.assertEqual([(4, 4)], scan(source))

    def test_ignores_level_named_calls_without_a_logger_argument(self):
        # The event chain lacks its terminator: the lint reports it and no other.
        source = """\
class A {
    void f(int errno, CairoException e, int catalog, int logErrno, Sink x, CharSequence msg) {
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
        x.error(e, msg).put("y");
        switch (errno) {
            case 0 -> throw CairoException.critical(0).put("x");
            case 1 -> throw CairoException.critical(errno).put("x");
            case 2 -> throw CairoException.critical(e.errno).put("x");
            case 3 -> throw CairoException.critical(CairoException.METADATA_VALIDATION).put("x");
            case 4 -> throw CairoException.critical(false).put("x");
            case 5 -> throw CairoException.critical(catalog).put("x");
            default -> throw CairoException.critical(logErrno).put("x");
        }
    }
}
"""

        self.assertEqual([(3, 3)], scan(source))

    def test_reports_an_unterminated_log_interface_chain(self):
        # The lint reports a chain started by a Log level method as it reports
        # one started by an event.
        source = """\
class A {
    void f() {
        LOG.info().$("x");
        LOG.info().$("x").$();
        LOG.xErrorW().$("x");
        LOG.xErrorW().$("x").$();
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("x");
    }
}
"""

        self.assertEqual([(3, 3), (5, 5), (7, 7)], scan(source))

    def test_core_src_has_no_unterminated_logs_without_exclusions(self):
        argv = ["find_unterminated_logs.py", str(CORE_SRC)]
        stdout = io.StringIO()
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(stdout):
            LINT.main()
        self.assertEqual("No unterminated log statements found.\n", stdout.getvalue())

    def test_log_levels_cover_all_public_log_methods(self):
        log_method_re = re.compile(r"^\s*(?:public\s+)?LogRecord\s+(\w+)\s*\(\s*\)", re.MULTILINE)
        log_src = (CORE_SRC / "main/java/io/questdb/log/Log.java").read_text(encoding="utf-8")
        abstract_src = (CORE_SRC / "main/java/io/questdb/log/AbstractLogRecord.java").read_text(encoding="utf-8")
        public_abstract_re = re.compile(r"^\s*public\s+LogRecord\s+(\w+)\s*\(\s*\)", re.MULTILINE)
        expected_levels = set(log_method_re.findall(log_src)) | set(public_abstract_re.findall(abstract_src))
        self.assertTrue(expected_levels, "expected to parse Log level methods")
        missing = sorted(expected_levels - set(LINT.LOG_LEVELS))
        self.assertEqual([], missing, f"LOG_LEVELS in find_unterminated_logs.py is missing: {missing}")

    def test_java_lint_template_has_no_log_paranoia_exclusion(self):
        lint_yml = (REPO_ROOT / "ci/templates/java-lint.yml").read_text(encoding="utf-8")
        cmd_lines = [line.strip() for line in lint_yml.splitlines() if " find_unterminated_logs.py" in line]
        self.assertEqual(["- bash: python3 find_unterminated_logs.py core/src"], cmd_lines)

    def test_ci_run_fails_on_an_unterminated_event_chain(self):
        unterminated = """\
class A {
    void f(CharSequence view) {
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=").$(view);
    }
}
"""
        terminated = """\
class A {
    void f(CharSequence view) {
        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$("restored [view=").$(view).I$();
    }
}
"""
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            source_file = root / "A.java"
            source_file.write_text(unterminated, encoding="utf-8")
            (root / "LogParanoiaTest.java").write_text(
                "class LogParanoiaTest {\n"
                "    void f() {\n"
                "        LiveViewEvent.TIMELINE_RESTORED.info(LOG).$(\"abandoned\");\n"
                "    }\n"
                "}\n",
                encoding="utf-8",
            )
            argv = ["find_unterminated_logs.py", str(root), "--exclude=LogParanoiaTest.java"]

            stdout = io.StringIO()
            with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(stdout):
                with self.assertRaises(SystemExit) as raised:
                    LINT.main()
            self.assertEqual(1, raised.exception.code)
            self.assertEqual(
                "Found 1 unterminated log statement(s):\n"
                "\n"
                "A.java:3\n"
                "  .info(LOG).$(\"restored [view=\").$(view);\n"
                "\n",
                stdout.getvalue(),
            )

            source_file.write_text(terminated, encoding="utf-8")
            stdout = io.StringIO()
            with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(stdout):
                LINT.main()
            self.assertEqual("No unterminated log statements found.\n", stdout.getvalue())

    def test_every_live_view_event_call_starts_a_checked_chain(self):
        call_count = 0
        unchecked = []
        for path in sorted(CORE_SRC.rglob("*.java")):
            source = path.read_text(encoding="utf-8", errors="replace")
            if "LiveViewEvent" not in source:
                continue
            for line, is_chain_start in live_view_event_calls(source):
                call_count += 1
                if not is_chain_start:
                    unchecked.append(f"{path.relative_to(CORE_SRC)}:{line}")

        self.assertGreater(call_count, 100)
        self.assertEqual(
            [],
            unchecked,
            "the lint never checks the chains these calls start: pass the logger"
            " by a name in LOGGER_NAMES, on the line of the level method",
        )

    def test_live_view_event_call_scan_reaches_declared_receivers_and_split_calls(self):
        # sharedPoolLog is no logger name the lint knows, so the lint checks
        # none of the chains that pass it; the scan must flag each.
        source = """\
class A {
    private final LiveViewEvent fieldEvent;

    void f(LiveViewEvent firstEvent, LiveViewEvent lastEvent) {
        final LiveViewEvent localEvent = LiveViewEvent.TIMELINE_RESTORED;
        fieldEvent.info(sharedPoolLog).$("x");
        firstEvent.info(sharedPoolLog).$("x");
        lastEvent.info(sharedPoolLog).$("x");
        localEvent.info(sharedPoolLog).$("x");
        for (LiveViewEvent loopEvent : LiveViewEvent.values()) {
            loopEvent.info(sharedPoolLog).$("x");
        }
        LiveViewEvent.TIMELINE_RESTORED
                .info(sharedPoolLog).$("x");
        localEvent.info(LOG).$("x");
        LiveViewEvent.TIMELINE_RESTORED
                .info(LOG).$("x");
        // LiveViewEvent.TIMELINE_RESTORED.info(sharedPoolLog).$("x");
        use("LiveViewEvent.TIMELINE_RESTORED.info(sharedPoolLog)");
    }
}
"""

        self.assertEqual(
            [
                (6, False),
                (7, False),
                (8, False),
                (9, False),
                (11, False),
                (14, False),
                (15, True),
                (17, True),
            ],
            live_view_event_calls(source),
        )


if __name__ == "__main__":
    unittest.main()
