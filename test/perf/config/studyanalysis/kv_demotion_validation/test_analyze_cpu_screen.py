"""Coverage and failure gates for the frozen screen."""

import unittest

from analyze_cpu_screen import evaluate
from test_decision_rules import RULE, fixture


class SecondAnalysisTest(unittest.TestCase):
    def test_no_action_coverage_is_inconclusive(self):
        aggregates, turns = fixture()
        for row in aggregates:
            row["completed_turns"] = row["requests"]
            row["runner_errors"] = 0
        rule = {**RULE, "pause_cap_seconds": None,
                "max_rounds_cap": None, "max_prompt_cap_tokens": None}
        result = evaluate(aggregates, turns, [], rule)
        self.assertEqual(result["status"],
                         "inconclusive: sustained-pressure action coverage absent")
        self.assertEqual([(row["dataset"], row["draw"])
                          for row in result["comparisons"]],
                         [(dataset, draw) for dataset in ("TraceLab", "Weka")
                          for draw in range(4)])
        self.assertEqual(result["completed_simulated_turns_per_arm"],
                         {"Weka": 4, "TraceLab": 4})
        aggregates[0]["runner_errors"] = 1
        with self.assertRaisesRegex(ValueError, "runner errors"):
            evaluate(aggregates, turns, [], rule)


if __name__ == "__main__":
    unittest.main()
