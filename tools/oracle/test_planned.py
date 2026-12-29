"""Every run that grade() reads is one the S006 runner makes."""
import pathlib
import sys
import unittest
from unittest import mock

import receipts
import test_receipts

sys.path.insert(0, str(receipts.ROOT / "ci"))
import s006_cases  # noqa: E402

# rowbranch is G09, which no step runs yet. undo is s006_undo.py, not the case runner. R6 and R4 are
# reports outside the truth files (R4 is `s006_cases.py --r4`).
ELSEWHERE = ("rowbranch", "undo")


class Planned(unittest.TestCase):
    def test_every_run_the_judge_reads_is_planned(self):
        read, truth = set(), receipts.Run.truth

        def recorded(run, method, name):
            read.add((method, name))
            return truth(run, method, name)

        # What grade() asks for over all of its own fixtures, not a second list that can go stale.
        result = unittest.TestResult()
        with mock.patch.object(receipts.Run, "truth", recorded):
            unittest.defaultTestLoader.loadTestsFromModule(test_receipts).run(result)
        self.assertEqual(result.errors + result.failures, [])
        # One run from each branch that only complete evidence reaches.
        self.assertLessEqual({("off", "N21-cascade"), ("off", "G10"), ("append", "K05-witness"), ("key", "N22"),
                              ("summary", "P-uncovered"), ("summary", "kill-K01")}, read)
        scenarios = [*s006_cases.SCENARIOS, *s006_cases.PROTECTIONS, *s006_cases.NAMED, "kill-K01"]
        planned = set(s006_cases.planned(list(receipts.METHODS), scenarios))
        self.assertEqual(sorted(pair for pair in read - planned if pair[0] not in ELSEWHERE), [])


if __name__ == "__main__":
    unittest.main()
