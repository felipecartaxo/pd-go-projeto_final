import csv
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("analyze.py")


class AnalyzerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.campaign = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def write_run(
        self,
        run_id,
        scenario,
        rate,
        subscribers,
        placement,
        throughput,
        p95,
        p99,
        publishers=None,
    ):
        folder = self.campaign / run_id
        folder.mkdir()
        pub_metrics = publishers or [
            {
                "client_id": "loadgen-pub-1",
                "offered": rate * 10,
                "sent": rate * 10,
                "deliveries_received": throughput * 10,
                "publish_offered_per_sec": rate,
                "publish_sent_per_sec": rate,
                "deliver_received_per_sec": throughput,
            }
        ]
        sub_metrics = [
            {
                "client_id": f"loadgen-sub-{index}",
                "received": throughput,
                "deliver_received_per_sec": throughput / 10,
                "latency": {
                    "samples": throughput,
                    "percentile_samples": throughput,
                    "mean_ms": 2.0,
                    "p50_ms": 1.0,
                    "p95_ms": p95,
                    "p99_ms": p99,
                },
            }
            for index in range(1, subscribers + 1)
        ]
        fields = [
            "scenario",
            "run_id",
            "started_at",
            "duration_ms",
            "publishers",
            "subscribers",
            "topic",
            "topics",
            "offered",
            "sent",
            "received",
            "rate_limited",
            "load_duration_ms",
            "publish_offered_per_sec",
            "publish_sent_per_sec",
            "deliver_received_per_sec",
            "latency_samples",
            "latency_percentile_samples",
            "latency_unmeasured",
            "latency_mean_ms",
            "latency_p50_ms",
            "latency_p95_ms",
            "latency_p99_ms",
            "subscriber_metrics_json",
            "publisher_metrics_json",
            "go_version",
            "goos",
            "goarch",
            "cpu_count",
            "gomaxprocs",
            "note",
            "distinct",
            "duplicates",
            "expected_deliveries",
            "delivery_rate_pct",
            "loss_rate_pct",
            "delivery_throughput_msg_s",
            "rate",
            "burst_rate",
            "burst_duration_ms",
            "burst_period_ms",
            "warmup_ms",
            "drain_ms",
            "subscriber_broker",
            "publisher_broker",
            "broker_switches",
        ]
        row = {
            "scenario": scenario,
            "run_id": run_id,
            "started_at": "2026-11-30T12:00:00-03:00",
            "duration_ms": 10000,
            "publishers": len(pub_metrics),
            "subscribers": subscribers,
            "topic": "load/test",
            "topics": "load/test",
            "offered": rate * 10,
            "sent": rate * 10,
            "received": throughput * 10,
            "rate_limited": 0,
            "load_duration_ms": 10000,
            "publish_offered_per_sec": rate,
            "publish_sent_per_sec": rate,
            "deliver_received_per_sec": throughput,
            "latency_samples": throughput * 10,
            "latency_percentile_samples": throughput * 10,
            "latency_unmeasured": 0,
            "latency_mean_ms": 2.0,
            "latency_p50_ms": 1.0,
            "latency_p95_ms": p95,
            "latency_p99_ms": p99,
            "subscriber_metrics_json": json.dumps(sub_metrics),
            "publisher_metrics_json": json.dumps(pub_metrics),
            "go_version": "go1.27.0",
            "goos": "windows",
            "goarch": "amd64",
            "cpu_count": 4,
            "gomaxprocs": 1,
            "note": "",
            "distinct": throughput * 10,
            "duplicates": 0,
            "expected_deliveries": throughput * 10,
            "delivery_rate_pct": 100.0,
            "loss_rate_pct": 0.0,
            "delivery_throughput_msg_s": throughput,
            "rate": rate,
            "burst_rate": 1000,
            "burst_duration_ms": 1000,
            "burst_period_ms": 5000,
            "warmup_ms": 2000,
            "drain_ms": 500,
            "subscriber_broker": placement,
            "publisher_broker": "1",
            "broker_switches": 0,
        }
        with (folder / "result.csv").open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerow(row)

    def test_csv_campaign_generates_performance_charts_and_summaries(self):
        self.write_run("W01-S20-R20-B1-E1", "fanout", 20, 20, "1", 100, 5, 9)
        self.write_run("W01-S20-R20-B1-E2", "fanout", 20, 20, "1", 120, 6, 10)
        self.write_run("W01-S20-R40-B1-E1", "fanout", 40, 20, "1", 180, 8, 15)
        self.write_run("W01-S50-R20-B1-E1", "fanout", 20, 50, "1", 240, 7, 13)
        self.write_run("W01-S100-R20-B1-E1", "fanout", 20, 100, "1", 400, 8, 16)
        self.write_run("W02-E1", "burst", 50, 20, "mixed", 300, 6, 12)
        self.write_run("W03-baseline-E1", "fairness", 50, 20, "mixed", 200, 5, 10)
        self.write_run(
            "W03-agressor-E1",
            "fairness",
            50,
            20,
            "mixed",
            250,
            7,
            14,
            publishers=[
                {
                    "client_id": "loadgen-pub-1",
                    "offered": 2000,
                    "sent": 1800,
                    "deliveries_received": 18000,
                    "publish_offered_per_sec": 200,
                    "publish_sent_per_sec": 180,
                    "deliver_received_per_sec": 1800,
                },
                {
                    "client_id": "loadgen-pub-2",
                    "offered": 500,
                    "sent": 500,
                    "deliveries_received": 5000,
                    "publish_offered_per_sec": 50,
                    "publish_sent_per_sec": 50,
                    "deliver_received_per_sec": 500,
                },
            ],
        )
        self.write_run("W04-E1", "failover", 50, 20, "1", 190, 9, 20)
        sidecar = self.campaign / "W01-S20-R20-B1-E1" / "result.json"
        sidecar.write_text(
            json.dumps(
                {
                    "publisher_details": [
                        {
                            "client_id": "loadgen-pub-1",
                            "offered": 200,
                            "sent": 200,
                            "deliveries_received": 1000,
                            "publish_sent_per_sec": 20,
                            "deliver_received_per_sec": 100,
                            "latency": {"mean_ms": 2, "p50_ms": 1, "p95_ms": 5, "p99_ms": 9},
                        }
                    ],
                    "subscriber_details": [
                        {
                            "client_id": "loadgen-sub-1",
                            "received": 100,
                            "deliver_received_per_sec": 10,
                            "latency": {"samples": 100, "p50_ms": 1, "p95_ms": 5, "p99_ms": 9},
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        (self.campaign / "broker_intervals.csv").write_text(
            "run_id,log,line\n"
            '"W02-E1","B1.err.log","2026/11/30 12:00:00 INFO broker throughput interval broker_id=1 window_ms=1000 publish_received_per_sec=100 publish_accepted_per_sec=90 deliver_attempted_per_sec=80 rate_limited_per_sec=10 no_subscribers_per_sec=0 input_dropped_per_sec=1 output_dropped_per_sec=2 dropped_events_per_sec=13 delivery_write_failures_per_sec=0"\n',
            encoding="utf-8",
        )
        (self.campaign / "recovery.csv").write_text(
            "run_id,client,detection_after_fault_ms,restored_after_fault_ms,"
            "first_delivery_after_restore_ms,recovery_after_fault_ms,"
            "last_delivery_before_fault_elapsed_ms\n"
            "W04-E1,sub-1,1000,1500,50,1550,20000\n",
            encoding="utf-8",
        )

        result = subprocess.run(
            [sys.executable, str(SCRIPT), str(self.campaign)],
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        output = self.campaign / "charts"
        for name in (
            "throughput-vs-load.png",
            "latency-percentiles.png",
            "fanout-scaling.png",
            "participant-fairness.png",
            "burst-broker-timeseries.png",
            "failover-recovery.png",
        ):
            with self.subTest(chart=name):
                self.assertGreater((output / name).stat().st_size, 0)
        data_output = self.campaign / "charts" / "data"
        for name in (
            "summary.csv",
            "publishers.csv",
            "subscribers.csv",
            "broker_intervals.csv",
            "recovery.csv",
        ):
            with self.subTest(summary=name):
                self.assertTrue((data_output / name).is_file())
        with (data_output / "summary.csv").open(encoding="utf-8-sig", newline="") as stream:
            summaries = list(csv.DictReader(stream))
        self.assertEqual(len(summaries), 9)
        self.assertEqual(
            sum(row["run_id"] == "W01-S20-R20-B1-E1" for row in summaries),
            1,
        )

    def test_json_only_campaign_is_supported(self):
        run = self.campaign / "W01-S20-R20-B1-E1"
        run.mkdir()
        (run / "result.json").write_text(
            json.dumps(
                {
                    "scenario": "fanout",
                    "run_id": "W01-S20-R20-B1-E1",
                    "rate": 20,
                    "subscribers": 20,
                    "subscriber_broker": "1",
                    "deliver_received_per_sec": 100,
                    "latency_p50_ms": 1,
                    "latency_p95_ms": 5,
                    "latency_p99_ms": 9,
                }
            ),
            encoding="utf-8",
        )
        (self.campaign / "recovery.csv").write_text(
            "run_id,client,detection_after_fault_ms,restored_after_fault_ms,"
            "first_delivery_after_restore_ms,recovery_after_fault_ms\n"
            "W04-E1,sub-1,,,,\n",
            encoding="utf-8",
        )

        result = subprocess.run(
            [sys.executable, str(SCRIPT), str(self.campaign)],
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertTrue((self.campaign / "charts" / "throughput-vs-load.png").is_file())
        self.assertIn("Logs por intervalo de W02 ausentes", result.stderr)
        self.assertIn("Metricas completas de W04 ausentes", result.stderr)
        self.assertFalse((self.campaign / "charts" / "failover-recovery.png").exists())

    def test_subscriber_chart_uses_individual_throughput_metrics(self):
        run_id = "W02-E1"
        self.write_run(run_id, "burst", 50, 2, "mixed", 100, 5, 9)
        sidecar = self.campaign / run_id / "result.json"
        sidecar.write_text(
            json.dumps(
                {
                    "subscriber_details": [
                        {"subscriber_id": 1, "received": 125},
                        {"subscriber_id": 2, "received": 150},
                    ],
                    "subscriber_metrics": [
                        {
                            "client_id": "loadgen-sub-1",
                            "received": 125,
                            "deliver_received_per_sec": 12.5,
                        },
                        {
                            "client_id": "loadgen-sub-2",
                            "received": 150,
                            "deliver_received_per_sec": 15,
                        },
                    ],
                }
            ),
            encoding="utf-8",
        )
        legacy = self.campaign / "W02-legacy-E1"
        legacy.mkdir()
        (legacy / "result.json").write_text(
            json.dumps(
                {
                    "run_id": "W02-legacy-E1",
                    "scenario": "burst",
                    "load_duration_ms": 10000,
                    "duration_ms": 10000,
                    "subscriber_details": [
                        {"subscriber_id": 1, "received": 50},
                        {"subscriber_id": 2, "received": 100},
                    ],
                }
            ),
            encoding="utf-8",
        )

        result = subprocess.run(
            [sys.executable, str(SCRIPT), str(self.campaign)],
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        data_path = self.campaign / "charts" / "data" / "subscribers.csv"
        with data_path.open(encoding="utf-8-sig", newline="") as stream:
            subscribers = list(csv.DictReader(stream))
        self.assertEqual(
            [
                float(row["deliver_received_per_sec"])
                for row in subscribers
                if row["run_id"] == run_id
            ],
            [12.5, 15],
        )
        self.assertEqual(
            [
                float(row["deliver_received_per_sec"])
                for row in subscribers
                if row["run_id"] == "W02-legacy-E1"
            ],
            [5, 10],
        )
        self.assertGreater(
            (self.campaign / "charts" / "participant-fairness.png").stat().st_size,
            0,
        )

    def test_empty_campaign_fails_with_actionable_message(self):
        result = subprocess.run(
            [sys.executable, str(SCRIPT), str(self.campaign)],
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Nenhum resultado encontrado", result.stderr + result.stdout)


if __name__ == "__main__":
    unittest.main()
