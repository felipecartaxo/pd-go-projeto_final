import argparse
import csv
import json
import math
import re
import statistics
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path


NUMERIC_FIELDS = {
    "duration_ms",
    "publishers",
    "subscribers",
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
    "broker_switches",
}
BROKER_METRICS = (
    "publish_received_per_sec",
    "publish_accepted_per_sec",
    "deliver_attempted_per_sec",
    "rate_limited_per_sec",
    "no_subscribers_per_sec",
    "input_dropped_per_sec",
    "output_dropped_per_sec",
    "dropped_events_per_sec",
    "delivery_write_failures_per_sec",
)
RECOVERY_FIELDS = (
    "detection_after_fault_ms",
    "restored_after_fault_ms",
    "first_delivery_after_restore_ms",
    "recovery_after_fault_ms",
    "last_delivery_before_fault_elapsed_ms",
)


def number(value):
    if value is None or value == "":
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(numeric):
        return None
    return numeric


def normalized_scalar(value):
    if not isinstance(value, str):
        return value
    value = value.strip()
    if value == "":
        return ""
    numeric = number(value)
    if numeric is None:
        return value
    if numeric.is_integer():
        return int(numeric)
    return numeric


def read_csv_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def read_json(path):
    with path.open(encoding="utf-8-sig") as stream:
        value = json.load(stream)
    if not isinstance(value, dict):
        raise ValueError(f"{path}: o resultado JSON precisa ser um objeto")
    return value


def read_run_files(base):
    csv_dirs = {path.parent for path in base.rglob("result.csv")}
    json_dirs = {path.parent for path in base.rglob("result.json")}
    run_dirs = sorted(csv_dirs | json_dirs)
    runs = []

    for folder in run_dirs:
        csv_path = folder / "result.csv"
        json_path = folder / "result.json"
        csv_rows = read_csv_rows(csv_path) if csv_path.exists() else []
        if len(csv_rows) > 1:
            raise ValueError(f"{csv_path}: esperado um resultado por execucao")

        data = csv_rows[0] if csv_rows else {}
        if json_path.exists():
            data.update(read_json(json_path))
        if not data:
            continue

        for key in NUMERIC_FIELDS:
            if key in data:
                data[key] = normalized_scalar(data[key])
        data["run_id"] = str(data.get("run_id") or folder.name)
        data["scenario"] = str(data.get("scenario") or "")
        data["_source_dir"] = folder
        data["_publishers"] = read_metric_list(
            data, "publisher_details", "publisher_metrics", "publisher_metrics_json"
        )
        data["_subscribers"] = read_metric_list(
            data, "subscriber_metrics", "subscriber_metrics_json", "subscriber_details"
        )
        data["_recovery"] = read_metric_list(data, "failover", "recovery")
        runs.append(data)

    return runs


def read_metric_list(data, *keys):
    for key in keys:
        value = data.get(key)
        if value in (None, ""):
            continue
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except json.JSONDecodeError as error:
                raise ValueError(f"{data.get('run_id', 'resultado')}: JSON invalido em {key}") from error
        if value == []:
            continue
        if not isinstance(value, list):
            raise ValueError(f"{data.get('run_id', 'resultado')}: {key} precisa ser uma lista")
        return value
    return []


def read_existing_roles(base):
    path = base / "publishers.csv"
    if not path.exists():
        return {}
    roles = {}
    for row in read_csv_rows(path):
        key = (row.get("run_id", ""), row.get("publisher_id", ""))
        if key[0] and key[1] and row.get("role"):
            roles[key] = row["role"]
    return roles


def publisher_index(client_id, fallback):
    match = re.search(r"(?:pub-|publisher-)(\d+)$", str(client_id))
    return match.group(1) if match else str(fallback)


def inferred_role(run, metric, index):
    run_id = run["run_id"].lower()
    if "baseline" in run_id:
        return "healthy-baseline"
    if "agressor" in run_id:
        target = number(run.get("rate")) or 0
        sent_rate = number(metric.get("publish_sent_per_sec")) or 0
        return "aggressor" if target and sent_rate > target * 1.5 else "healthy"
    if run["scenario"] == "burst":
        target = number(run.get("rate")) or 0
        sent_rate = number(metric.get("publish_sent_per_sec")) or 0
        return "burst" if target and sent_rate > target * 1.5 else "steady"
    return f"publisher-{index}"


def flatten_publishers(runs, roles):
    rows = []
    for run in runs:
        duration_ms = number(run.get("load_duration_ms")) or number(run.get("duration_ms"))
        duration_s = duration_ms / 1000 if duration_ms else None
        for index, metric in enumerate(run["_publishers"], start=1):
            client_id = str(metric.get("client_id") or metric.get("publisher_id") or f"publisher-{index}")
            publisher_id = str(metric.get("publisher_id") or publisher_index(client_id, index))
            role = metric.get("role") or roles.get((run["run_id"], publisher_id))
            if not role:
                role = inferred_role(run, metric, publisher_id)
            sent = number(metric.get("sent"))
            deliveries = number(metric.get("deliveries_received", metric.get("received")))
            sent_rate = number(metric.get("publish_sent_per_sec"))
            delivery_rate = number(metric.get("deliver_received_per_sec"))
            if sent_rate is None and sent is not None and duration_s:
                sent_rate = sent / duration_s
            if delivery_rate is None and deliveries is not None and duration_s:
                delivery_rate = deliveries / duration_s
            latency = metric.get("latency") or {}
            rows.append(
                {
                    "run_id": run["run_id"],
                    "scenario": run["scenario"],
                    "role": role,
                    "publisher_id": publisher_id,
                    "client_id": client_id,
                    "offered": number(metric.get("offered")),
                    "sent": sent,
                    "rate_limited": number(metric.get("rate_limited")),
                    "deliveries_received": deliveries,
                    "publish_sent_per_sec": sent_rate,
                    "deliver_received_per_sec": delivery_rate,
                    "latency_mean_ms": number(latency.get("mean_ms")),
                    "latency_p50_ms": number(latency.get("p50_ms")),
                    "latency_p95_ms": number(latency.get("p95_ms")),
                    "latency_p99_ms": number(latency.get("p99_ms")),
                }
            )
    return rows


def flatten_subscribers(runs):
    rows = []
    for run in runs:
        duration_ms = number(run.get("load_duration_ms"))
        if duration_ms is None or duration_ms <= 0:
            duration_ms = number(run.get("duration_ms"))
        for index, metric in enumerate(run["_subscribers"], start=1):
            client_id = str(metric.get("client_id") or metric.get("subscriber_id") or f"subscriber-{index}")
            latency = metric.get("latency") or {}
            received = number(metric.get("received"))
            delivery_rate = number(metric.get("deliver_received_per_sec"))
            if delivery_rate is None and received is not None and duration_ms is not None and duration_ms > 0:
                delivery_rate = received * 1000 / duration_ms
            rows.append(
                {
                    "run_id": run["run_id"],
                    "scenario": run["scenario"],
                    "subscriber_id": str(metric.get("subscriber_id") or index),
                    "client_id": client_id,
                    "received": received,
                    "deliver_received_per_sec": delivery_rate,
                    "latency_samples": number(latency.get("samples")),
                    "latency_percentile_samples": number(latency.get("percentile_samples")),
                    "latency_mean_ms": number(latency.get("mean_ms")),
                    "latency_p50_ms": number(latency.get("p50_ms")),
                    "latency_p95_ms": number(latency.get("p95_ms")),
                    "latency_p99_ms": number(latency.get("p99_ms")),
                }
            )
    return rows


def recovery_rows(runs, base):
    path = base / "recovery.csv"
    if path.exists():
        return [
            {key: normalized_scalar(value) for key, value in row.items()}
            for row in read_csv_rows(path)
        ]

    rows = []
    for run in runs:
        for metric in run["_recovery"]:
            row = {"run_id": run["run_id"]}
            row.update(metric)
            rows.append(row)
    return rows


def broker_interval_rows(runs, base):
    source = base / "broker_intervals.csv"
    raw_rows = read_csv_rows(source) if source.exists() else []
    if not raw_rows:
        for run in runs:
            for log in sorted(run["_source_dir"].glob("B*.err.log")):
                for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
                    if "broker throughput interval" in line:
                        raw_rows.append({"run_id": run["run_id"], "log": log.name, "line": line})

    rows = []
    for raw in raw_rows:
        line = raw.get("line", "")
        timestamp_match = re.match(r"(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2})", line)
        if not timestamp_match or "broker throughput interval" not in line:
            continue
        try:
            timestamp = datetime.strptime(timestamp_match.group(1), "%Y/%m/%d %H:%M:%S")
        except ValueError:
            continue
        fields = dict(re.findall(r"([A-Za-z0-9_]+)=([^\s]+)", line))
        row = {
            "run_id": raw.get("run_id", ""),
            "log": raw.get("log", ""),
            "timestamp": timestamp.isoformat(sep=" "),
            "broker_id": normalized_scalar(fields.get("broker_id")),
            "window_ms": number(fields.get("window_ms")),
            "line": line,
        }
        for metric in BROKER_METRICS:
            row[metric] = number(fields.get(metric))
        rows.append(row)

    starts = {}
    for row in rows:
        run_id = row["run_id"]
        moment = datetime.fromisoformat(row["timestamp"])
        starts[run_id] = min(starts.get(run_id, moment), moment)
    for row in rows:
        moment = datetime.fromisoformat(row["timestamp"])
        row["elapsed_s"] = (moment - starts[row["run_id"]]).total_seconds()
    return rows


def write_csv(path, rows, columns):
    fieldnames = list(columns)
    for row in rows:
        for key in row:
            if key not in fieldnames:
                fieldnames.append(key)
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def numeric_values(rows, field):
    return [value for row in rows if (value := number(row.get(field))) is not None]


def grouped_median(rows, field):
    values = numeric_values(rows, field)
    if not values:
        return None
    return statistics.median(values)


def run_label(run_id):
    lower = run_id.lower()
    if "w03-baseline" in lower:
        return "W03 baseline"
    if "w03-agressor" in lower:
        return "W03 com agressor"
    if lower.startswith("w02"):
        return "W02 rajada"
    return run_id


def generate_charts(runs, publishers, subscribers, intervals, recoveries, output):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    output.mkdir(parents=True, exist_ok=True)
    generated = []
    warnings = []
    fanout = [
        run
        for run in runs
        if run["scenario"] == "fanout" and run["run_id"].upper().startswith("W01")
    ]

    if fanout:
        for chart in (
            plot_throughput(fanout, output, plt),
            plot_latency(fanout, output, plt),
            plot_fanout_scaling(fanout, output, plt),
        ):
            if chart:
                generated.append(chart)
            else:
                warnings.append("Metricas W01 insuficientes para um dos graficos de throughput, latencia ou escala.")
    else:
        warnings.append("W01 fan-out ausente; graficos de throughput, escala e latencia nao gerados.")

    fairness_runs = {
        run["run_id"] for run in runs if run["run_id"].upper().startswith(("W02", "W03"))
    }
    if fairness_runs and (publishers or subscribers):
        chart = plot_participant_fairness(publishers, subscribers, fairness_runs, output, plt)
        if chart:
            generated.append(chart)
        else:
            warnings.append("Metricas individuais W02/W03 ausentes; grafico de fairness nao gerado.")
    else:
        warnings.append("W02/W03 ou metricas individuais ausentes; grafico de fairness nao gerado.")

    if any(row["run_id"].upper().startswith("W02") for row in intervals):
        chart = plot_burst(intervals, output, plt)
        if chart:
            generated.append(chart)
        else:
            warnings.append("Intervalos W02 sem series numericas; grafico de rajada nao gerado.")
    else:
        warnings.append("Logs por intervalo de W02 ausentes; serie temporal de rajada nao gerada.")

    if recoveries:
        chart = plot_recovery(recoveries, output, plt)
        if chart:
            generated.append(chart)
        else:
            warnings.append("Metricas completas de W04 ausentes; grafico de failover nao gerado.")
    else:
        warnings.append("Metricas de recuperacao ausentes; grafico de failover nao gerado.")

    return generated, warnings


def plot_throughput(runs, output, plt):
    if not any(
        number(run.get("rate")) is not None
        and number(run.get("deliver_received_per_sec")) is not None
        for run in runs
    ):
        return None
    subscriber_counts = sorted({int(number(run.get("subscribers")) or 0) for run in runs})
    placements = sorted({str(run.get("subscriber_broker", "unknown")) for run in runs})
    figure, axes = plt.subplots(
        1, max(1, len(subscriber_counts)), figsize=(6 * max(1, len(subscriber_counts)), 5), squeeze=False
    )
    for axis, subscriber_count in zip(axes[0], subscriber_counts):
        for placement in placements:
            selected = [
                run
                for run in runs
                if int(number(run.get("subscribers")) or 0) == subscriber_count
                and str(run.get("subscriber_broker", "unknown")) == placement
            ]
            points = group_by_rate(selected, "deliver_received_per_sec")
            draw_median_range(axis, points, f"B{placement}", marker="o")
        axis.set_title(f"{subscriber_count} assinantes")
        axis.set_xlabel("Taxa oferecida alvo (publicacoes/s)")
        axis.set_ylabel("Entregas observadas/s")
        axis.grid(True, alpha=0.25)
        if axis.lines:
            axis.legend()
    figure.suptitle("Throughput observado por carga e posicionamento")
    figure.tight_layout()
    path = output / "throughput-vs-load.png"
    figure.savefig(path, dpi=160)
    plt.close(figure)
    return path.name


def group_by_rate(runs, field):
    groups = defaultdict(list)
    for run in runs:
        rate = number(run.get("rate"))
        value = number(run.get(field))
        if rate is not None and value is not None:
            groups[rate].append(value)
    return sorted(groups.items())


def draw_median_range(axis, points, label, marker=None):
    if not points:
        return
    rates = [point[0] for point in points]
    medians = [statistics.median(point[1]) for point in points]
    lows = [min(point[1]) for point in points]
    highs = [max(point[1]) for point in points]
    axis.plot(rates, medians, marker=marker or "o", label=label)
    axis.fill_between(rates, lows, highs, alpha=0.15)


def plot_latency(runs, output, plt):
    if not any(
        number(run.get(field)) is not None
        for run in runs
        for field in ("latency_p50_ms", "latency_p95_ms", "latency_p99_ms")
    ):
        return None
    subscriber_counts = sorted({int(number(run.get("subscribers")) or 0) for run in runs})
    placements = sorted({str(run.get("subscriber_broker", "unknown")) for run in runs})
    figure, axes = plt.subplots(
        max(1, len(subscriber_counts)),
        max(1, len(placements)),
        figsize=(5 * max(1, len(placements)), 3.8 * max(1, len(subscriber_counts))),
        squeeze=False,
    )
    percentiles = (("latency_p50_ms", "P50"), ("latency_p95_ms", "P95"), ("latency_p99_ms", "P99"))
    for row, subscriber_count in enumerate(subscriber_counts):
        for column, placement in enumerate(placements):
            axis = axes[row][column]
            selected = [
                run
                for run in runs
                if int(number(run.get("subscribers")) or 0) == subscriber_count
                and str(run.get("subscriber_broker", "unknown")) == placement
            ]
            for field, label in percentiles:
                draw_median_range(axis, group_by_rate(selected, field), label)
            axis.set_title(f"{subscriber_count} assinantes / B{placement}")
            axis.set_xlabel("Taxa oferecida alvo (publicacoes/s)")
            axis.set_ylabel("Latencia observada (ms)")
            axis.grid(True, alpha=0.25)
            if row == 0 and column == 0:
                axis.legend(title="Percentil")
    figure.suptitle("Latencia: mediana e faixa entre execucoes W01")
    figure.tight_layout()
    path = output / "latency-percentiles.png"
    figure.savefig(path, dpi=160)
    plt.close(figure)
    return path.name


def plot_fanout_scaling(runs, output, plt):
    rate_counts = defaultdict(int)
    for run in runs:
        rate = number(run.get("rate"))
        if rate is not None:
            rate_counts[rate] += 1
    if not rate_counts:
        return None
    selected_rate = max(rate_counts, key=lambda rate: (rate_counts[rate], rate == 100))
    selected = [run for run in runs if number(run.get("rate")) == selected_rate]
    placements = sorted({str(run.get("subscriber_broker", "unknown")) for run in selected})
    figure, axes = plt.subplots(1, 2, figsize=(13, 5))

    for placement in placements:
        placement_runs = [
            run for run in selected if str(run.get("subscriber_broker", "unknown")) == placement
        ]
        throughput_groups = defaultdict(list)
        delivery_groups = defaultdict(list)
        for run in placement_runs:
            count = int(number(run.get("subscribers")) or 0)
            throughput = number(run.get("deliver_received_per_sec"))
            delivery = number(run.get("delivery_rate_pct"))
            if throughput is not None:
                throughput_groups[count].append(throughput)
            if delivery is not None:
                delivery_groups[count].append(delivery)
        draw_median_range(axes[0], sorted(throughput_groups.items()), f"B{placement}", marker="o")
        draw_median_range(axes[1], sorted(delivery_groups.items()), f"B{placement}", marker="o")

    axes[0].set_ylabel("Entregas observadas/s")
    axes[1].set_ylabel("Taxa de entrega observada (%)")
    for axis in axes:
        axis.set_xlabel("Numero de assinantes")
        axis.grid(True, alpha=0.25)
        if axis.lines:
            axis.legend()
    figure.suptitle(f"Escala de fan-out com taxa alvo de {selected_rate:g} publicacoes/s")
    figure.tight_layout()
    path = output / "fanout-scaling.png"
    figure.savefig(path, dpi=160)
    plt.close(figure)
    return path.name


def plot_participant_fairness(publishers, subscribers, run_ids, output, plt):
    pub_groups = defaultdict(list)
    sub_groups = defaultdict(list)
    for row in publishers:
        if row["run_id"] in run_ids:
            value = number(row.get("publish_sent_per_sec"))
            if value is not None:
                pub_groups[run_label(row["run_id"])].append(value)
    for row in subscribers:
        if row["run_id"] in run_ids:
            value = number(row.get("deliver_received_per_sec"))
            if value is not None:
                sub_groups[run_label(row["run_id"])].append(value)

    labels = sorted(set(pub_groups) | set(sub_groups))
    if not labels:
        return None
    figure, axes = plt.subplots(1, 2, figsize=(12, 5))
    if pub_groups:
        pub_labels = [label for label in labels if pub_groups.get(label)]
        axes[0].boxplot(
            [pub_groups[label] for label in pub_labels],
            tick_labels=pub_labels,
            showfliers=True,
        )
    axes[0].set_title("Publicadores")
    axes[0].set_ylabel("Publicacoes enviadas/s por publicador")
    axes[0].tick_params(axis="x", rotation=25)
    axes[0].grid(True, axis="y", alpha=0.25)
    if not pub_groups:
        axes[0].text(0.5, 0.5, "Sem dados individuais", ha="center", va="center", transform=axes[0].transAxes)

    if sub_groups:
        sub_labels = [label for label in labels if sub_groups.get(label)]
        axes[1].boxplot(
            [sub_groups[label] for label in sub_labels],
            tick_labels=sub_labels,
            showfliers=True,
        )
    axes[1].set_title("Assinantes")
    axes[1].set_ylabel("Entregas observadas/s por assinante")
    axes[1].tick_params(axis="x", rotation=25)
    axes[1].grid(True, axis="y", alpha=0.25)
    if not sub_groups:
        axes[1].text(0.5, 0.5, "Sem dados individuais", ha="center", va="center", transform=axes[1].transAxes)

    figure.suptitle("Distribuicao das taxas individuais em W02/W03")
    figure.tight_layout()
    path = output / "participant-fairness.png"
    figure.savefig(path, dpi=160)
    plt.close(figure)
    return path.name


def plot_burst(intervals, output, plt):
    by_run_time = defaultdict(lambda: defaultdict(lambda: defaultdict(float)))
    starts = {}
    run_records = [
        row for row in intervals if row["run_id"].upper().startswith("W02")
    ]
    for row in run_records:
        timestamp = datetime.fromisoformat(row["timestamp"])
        starts[row["run_id"]] = min(starts.get(row["run_id"], timestamp), timestamp)
    for row in run_records:
        elapsed = (datetime.fromisoformat(row["timestamp"]) - starts[row["run_id"]]).total_seconds()
        bucket = int(elapsed)
        for field in (
            "publish_accepted_per_sec",
            "deliver_attempted_per_sec",
            "rate_limited_per_sec",
            "input_dropped_per_sec",
            "output_dropped_per_sec",
        ):
            value = number(row.get(field))
            if value is not None:
                by_run_time[row["run_id"]][bucket][field] += value

    run_ids = sorted(by_run_time)
    if not run_ids:
        return None
    figure, axes = plt.subplots(len(run_ids), 1, figsize=(11, 3.5 * len(run_ids)), squeeze=False)
    fields = (
        ("publish_accepted_per_sec", "Publicacoes aceitas/s"),
        ("deliver_attempted_per_sec", "DELIVER tentados/s"),
        ("rate_limited_per_sec", "Limitados por taxa/s"),
        ("input_dropped_per_sec", "Descartes de entrada/s"),
        ("output_dropped_per_sec", "Descartes de saida/s"),
    )
    for axis, run_id in zip(axes[:, 0], run_ids):
        buckets = by_run_time[run_id]
        x_values = sorted(buckets)
        for field, label in fields:
            y_values = [buckets[second].get(field, 0) for second in x_values]
            axis.plot(x_values, y_values, marker=".", label=label)
        axis.set_title(run_id)
        axis.set_ylabel("Eventos/s (soma dos brokers)")
        axis.grid(True, alpha=0.25)
        axis.legend(ncol=2)
    axes[-1, 0].set_xlabel("Segundos desde o primeiro intervalo de log do broker")
    figure.suptitle("Rajada W02: atividade observada por intervalo")
    figure.tight_layout()
    path = output / "burst-broker-timeseries.png"
    figure.savefig(path, dpi=160)
    plt.close(figure)
    return path.name


def plot_recovery(recoveries, output, plt):
    grouped = defaultdict(list)
    for row in recoveries:
        run_id = str(row.get("run_id") or "")
        if run_id.upper().startswith("W04"):
            grouped[run_id].append(row)
    metrics = (
        "detection_after_fault_ms",
        "restored_after_fault_ms",
        "first_delivery_after_restore_ms",
        "recovery_after_fault_ms",
    )
    summaries = []
    for run_id, rows in sorted(grouped.items()):
        medians = {field: grouped_median(rows, field) for field in metrics}
        detection = medians["detection_after_fault_ms"]
        restored = medians["restored_after_fault_ms"]
        first_delivery = medians["first_delivery_after_restore_ms"]
        if detection is None or restored is None or first_delivery is None:
            continue
        summaries.append(
            {
                "run_id": run_id,
                "detection": detection,
                "restore": max(0, restored - detection),
                "first_delivery": first_delivery,
                "recovery": medians["recovery_after_fault_ms"],
            }
        )
    if not summaries:
        return None

    figure, axis = plt.subplots(figsize=(11, max(4, 0.8 * len(summaries) + 2)))
    colors = ("#4c78a8", "#f2a541", "#59a14f")
    for index, row in enumerate(summaries):
        left = 0
        for field, label, color in zip(
            ("detection", "restore", "first_delivery"),
            ("Deteccao da falha", "Reinscricao/restauracao", "Primeira entrega apos restaurar"),
            colors,
        ):
            value = row[field]
            axis.barh(index, value, left=left, color=color, label=label if index == 0 else None)
            left += value
        if row["recovery"] is not None:
            axis.text(left, index, f"  total mediano={row['recovery']:.0f} ms", va="center")
    axis.set_yticks(range(len(summaries)), [row["run_id"] for row in summaries])
    axis.set_xlabel("Tempo apos a falha (ms)")
    axis.set_title("Failover: medianas dos tempos observados por assinante")
    axis.grid(True, axis="x", alpha=0.25)
    axis.legend()
    figure.tight_layout()
    path = output / "failover-recovery.png"
    figure.savefig(path, dpi=160)
    plt.close(figure)
    return path.name


def main():
    parser = argparse.ArgumentParser(
        description="Gera tabelas e graficos a partir de uma campanha W01-W04."
    )
    parser.add_argument("campanha", type=Path)
    args = parser.parse_args()
    base = args.campanha
    if not base.is_dir():
        raise SystemExit(f"Campanha nao encontrada: {base}")

    try:
        roles = read_existing_roles(base)
        runs = read_run_files(base)
        if not runs:
            raise SystemExit(
                "Nenhum resultado encontrado: esperava result.csv ou result.json nos diretorios da campanha"
            )
        publishers = flatten_publishers(runs, roles)
        subscribers = flatten_subscribers(runs)
        intervals = broker_interval_rows(runs, base)
        recoveries = recovery_rows(runs, base)
    except (OSError, csv.Error, json.JSONDecodeError, ValueError) as error:
        raise SystemExit(f"Erro ao ler campanha: {error}") from error

    data_output = base / "charts" / "data"
    data_output.mkdir(parents=True, exist_ok=True)
    write_csv(
        data_output / "summary.csv",
        [{key: value for key, value in run.items()
          if not key.startswith("_") and key not in ("publisher_metrics_json", "subscriber_metrics_json")
          and not isinstance(value, (dict, list, Path))}
         for run in runs],
        ("scenario", "run_id", "started_at", "publishers", "subscribers", "rate", "sent", "received",
         "publish_sent_per_sec", "deliver_received_per_sec", "latency_mean_ms", "latency_p50_ms",
         "latency_p95_ms", "latency_p99_ms", "delivery_rate_pct", "broker_switches"),
    )
    write_csv(
        data_output / "publishers.csv",
        publishers,
        ("run_id", "scenario", "role", "publisher_id", "client_id", "offered", "sent", "rate_limited",
         "deliveries_received", "publish_sent_per_sec", "deliver_received_per_sec", "latency_p95_ms",
         "latency_p99_ms"),
    )
    write_csv(
        data_output / "subscribers.csv",
        subscribers,
        ("run_id", "scenario", "subscriber_id", "client_id", "received", "deliver_received_per_sec",
         "latency_samples", "latency_p95_ms", "latency_p99_ms"),
    )
    write_csv(
        data_output / "broker_intervals.csv",
        intervals,
        ("run_id", "timestamp", "elapsed_s", "broker_id", "window_ms", *BROKER_METRICS, "log", "line"),
    )
    write_csv(
        data_output / "recovery.csv",
        recoveries,
        ("run_id", "client", *RECOVERY_FIELDS),
    )

    try:
        generated, warnings = generate_charts(
            runs, publishers, subscribers, intervals, recoveries, base / "charts"
        )
    except ImportError as error:
        raise SystemExit(
            "Matplotlib nao instalado. Execute: python -m pip install -r benchmarks/requirements.txt"
        ) from error
    except ValueError as error:
        raise SystemExit(f"Erro ao gerar graficos: {error}") from error

    print(f"Execucoes analisadas: {len(runs)}")
    print(f"Graficos gerados em: {base / 'charts'}")
    for name in generated:
        print(f"  {name}")
    for warning in warnings:
        print(f"AVISO: {warning}", file=sys.stderr)


if __name__ == "__main__":
    main()
