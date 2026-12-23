"""Offline checks for the importable dashboard. No running services needed."""

import json
import re
import unittest
from pathlib import Path

FILE = Path(__file__).with_name("dashboard.json")
METRICS = set(
    """
    heartbeat_seconds last_response_seconds input_tokens_total read_tokens_total
    nonread_tokens_total output_tokens_total responses_total invalid_total
    active_incidents pending_review lag_seconds healthy input_tokens_1h
    read_tokens_1h nonread_tokens_1h responses_1h incidents_total recoveries_total
""".split()
)
DS = {"type": "prometheus", "uid": "${source}"}
SCOPE = 'job="${job}",instance="${instance}"'
SEL = "{" + SCOPE + "}"


class DashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.raw = FILE.read_text(encoding="utf-8")
        cls.spec = json.loads(cls.raw)
        cls.panels = cls.spec["panels"]
        cls.targets = [t for p in cls.panels for t in p.get("targets", [])]
        cls.queries = [t["expr"] for t in cls.targets]

    def test_import_has_no_fixed_destination(self):
        self.assertIsNone(self.spec.get("id"))
        self.assertIsNone(self.spec.get("uid"))
        self.assertEqual(self.spec["timezone"], "browser")
        self.assertEqual(self.spec["refresh"], "30s")
        self.assertEqual(self.spec["links"], [])
        self.assertEqual(self.spec["annotations"]["list"], [])
        self.assertNotRegex(
            self.raw,
            r"(?i)://|(?:\d{1,3}\.){3}\d{1,3}|[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}",
        )
        self.assertNotRegex(
            self.raw, r'(?i)"(?:alert|secureJsonData|basicAuth|url|password|token)"\s*:'
        )

    def test_variables_have_no_saved_selection(self):
        source, job, instance = self.spec["templating"]["list"]
        self.assertEqual(
            [v["name"] for v in (source, job, instance)], ["source", "job", "instance"]
        )
        self.assertEqual(
            (source["type"], source["query"]), ("datasource", "prometheus")
        )
        self.assertEqual(
            job["query"], "label_values(codex_cache_heartbeat_seconds, job)"
        )
        self.assertEqual(
            instance["query"],
            'label_values(codex_cache_heartbeat_seconds{job="${job}"}, instance)',
        )
        for variable in (source, job, instance):
            self.assertFalse(variable["multi"])
            self.assertFalse(variable["includeAll"])
            self.assertFalse(variable["current"])
            self.assertFalse(variable["options"])
            self.assertTrue(variable["skipUrlSync"])
        for variable in (job, instance):
            self.assertEqual(variable["datasource"], DS)
            self.assertEqual(variable["query"], variable["definition"])

    def test_only_the_expected_metrics_are_referenced(self):
        text = "\n".join(self.queries)
        self.assertEqual(set(re.findall(r"\bcodex_cache_(\w+)\{", text)), METRICS)
        groups = re.findall(r'__name__=~"codex_cache_\(([^"]+)\)"', text)
        self.assertTrue(groups)
        for group in groups:
            self.assertEqual(set(group.split("|")), METRICS)
        self.assertEqual(len(METRICS), 18)

    def test_single_target_and_data_source(self):
        for target in self.targets:
            self.assertEqual(target["datasource"], DS)
            expr = target["expr"]
            self.assertIn("count(up" + SEL + ") == 1", expr)
            self.assertIn("timestamp(up" + SEL + ")", expr)
            self.assertIn(" <= 90", expr)
            self.assertIn(" >= -5", expr)
            selectors = re.findall(
                r"(?<!\$)\{([^{}]*)\}", re.sub(r"\$\{(job|instance)\}", r"$\1", expr)
            )
            self.assertTrue(selectors)
            for selector in selectors:
                self.assertTrue(
                    selector.endswith('job="$job",instance="$instance"'), selector
                )
            self.assertNotRegex(expr, r"\b(?:sum|avg)\(")

    def test_health_gates_and_weighted_ratio(self):
        states = [q for q in self.queries if "> bool 0" in q]
        self.assertEqual(len(states), 1)
        status = states[0]
        for part in (
            "or vector(0)",
            "* 0 + 1",
            "> bool 0) + 2",
            "node_textfile_scrape_error",
            "count(count by (__name__)",
            "codex_cache_responses_1h",
        ):
            self.assertIn(part, status)
        self.assertEqual(status.count(" == 18"), 2)
        for query in self.queries:
            if (
                re.search(
                    r"codex_cache_(?:\w+_1h|\w+_total|active_incidents|pending_review)\{",
                    query,
                )
                and "codex_cache_invalid_total{" not in query
            ):
                self.assertIn("max(codex_cache_healthy" + SEL + ") == 1", query)
                self.assertIn("max(codex_cache_lag_seconds" + SEL + ") == 0", query)
                self.assertIn("max(codex_cache_heartbeat_seconds" + SEL + ")", query)
                self.assertEqual(query.count(" == 18"), 2)
        ratio = (
            "100 * max(codex_cache_read_tokens_1h"
            + SEL
            + ") / (max(codex_cache_input_tokens_1h"
            + SEL
            + ") > 0)"
        )
        self.assertEqual(sum(ratio in q for q in self.queries), 2)

    def test_layout_and_query_modes(self):
        self.assertEqual(len(self.panels), 23)
        self.assertEqual(len(self.targets), 25)
        self.assertEqual(len({p["id"] for p in self.panels}), len(self.panels))
        occupied = set()
        for panel in self.panels:
            grid = panel["gridPos"]
            self.assertLessEqual(grid["x"] + grid["w"], 24)
            for key in ("w", "h"):
                self.assertGreater(grid[key], 0)
            for x in range(grid["x"], grid["x"] + grid["w"]):
                for y in range(grid["y"], grid["y"] + grid["h"]):
                    self.assertNotIn((x, y), occupied)
                    occupied.add((x, y))
            self.assertIn(panel["type"], {"text", "stat", "timeseries"})
            if panel["type"] == "text":
                self.assertEqual(panel["options"]["mode"], "markdown")
                continue
            self.assertEqual(panel["datasource"], DS)
            for target in panel["targets"]:
                self.assertEqual(target["instant"], panel["type"] == "stat")
                self.assertEqual(target["range"], panel["type"] == "timeseries")
            if panel["type"] == "timeseries":
                self.assertFalse(
                    panel["fieldConfig"]["defaults"]["custom"]["spanNulls"]
                )


if __name__ == "__main__":
    unittest.main()
