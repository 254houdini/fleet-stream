import os
import tempfile
import unittest

from fleet_sim.runner import AckLog


class AckLogTest(unittest.TestCase):
    def test_creates_missing_folders_and_appends(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "tmp", "run", "acks.txt")
            log = AckLog(path)
            log.write(["a", "b"])
            log.close()
            log = AckLog(path)
            log.write(["c"])
            log.close()
            with open(path, encoding="utf-8") as f:
                self.assertEqual(f.read(), "a\nb\nc\n")

    def test_no_path_is_a_no_op(self):
        log = AckLog(None)
        log.write(["a"])
        log.close()


if __name__ == "__main__":
    unittest.main()
