import unittest

import new_code_coverage as cov

DIFF = '''diff --git a/internal/a.go b/internal/a.go
--- a/internal/a.go
+++ b/internal/a.go
@@ -3,0 +4,2 @@ func A() {
+x
+y
@@ -10 +12 @@
-old
+new
@@ -20,3 +22,0 @@
-gone
diff --git a/old.go b/old.go
deleted file mode 100644
--- a/old.go
+++ /dev/null
@@ -1,2 +0,0 @@
-a
-b
'''


class NewCodeCoverageTest(unittest.TestCase):
    def test_diff_gives_added_and_changed_lines_only(self):
        self.assertEqual(cov.parse_diff(DIFF), {'internal/a.go': {4, 5, 12}})

    def test_go_profile_merges_repeated_blocks_and_skips_empty_ones(self):
        profile = ('mode: atomic\n'
                   'mod/internal/a.go:4.1,5.2 2 0\n'
                   'mod/internal/a.go:4.1,5.2 2 3\n'
                   'mod/internal/a.go:12.1,12.9 1 0\n'
                   'mod/internal/a.go:30.1,30.2 0 0\n')
        self.assertEqual(cov.go_lines(profile, 'mod'), {'internal/a.go': ({4, 5, 12}, {4, 5})})

    def test_python_report_paths_are_relative_to_the_repo(self):
        report = {'files': {'fleet_sim/x.py': {'executed_lines': [1, 2], 'missing_lines': [3]}}}
        self.assertEqual(cov.py_lines(report, 'simulator'), {'simulator/fleet_sim/x.py': ({1, 2, 3}, {1, 2})})

    def test_fails_below_80(self):
        text, ok = cov.report({'a.go': (set(range(1, 11)), set(range(1, 8)))}, {'a.go': set(range(1, 11))})
        self.assertFalse(ok)
        self.assertIn('👎 70% (7/10 lines)', text)

    def test_passes_from_80_and_marks_each_file(self):
        files = {'a.go': (set(range(1, 11)), set(range(1, 9))), 'b.go': ({1}, {1})}
        text, ok = cov.report(files, {'a.go': set(range(1, 11)), 'b.go': {1}})
        self.assertTrue(ok)
        self.assertIn('| 👍 | `a.go` | 80% (8/10 lines) | 80% |', text)
        self.assertIn('| ☀️ | `b.go` | 100% (1/1 lines) | 100% |', text)

    def test_just_under_80_fails(self):
        files = {'a.go': (set(range(1, 1001)), set(range(1, 800)))}
        _, ok = cov.report(files, {'a.go': set(range(1, 1001))})
        self.assertFalse(ok)

    def test_lines_that_are_not_code_are_not_measured(self):
        text, ok = cov.report({'a.go': ({5}, set())}, {'a.go': {1, 2}, 'README.md': {1}})
        self.assertTrue(ok)
        self.assertIn('no new code to measure', text)


if __name__ == '__main__':
    unittest.main()
