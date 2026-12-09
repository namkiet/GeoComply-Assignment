"""Inspect scored session outputs and quarantined DLQ records grouped by error category."""

from __future__ import annotations

from collections import Counter, defaultdict
import json

import pandas as pd

from src.config import Config, load_config


def inspect_outputs(cfg: Config | None = None) -> None:
    cfg = cfg or load_config()

    print("=== Scored Sessions ===")
    if cfg.output_scored_path.exists() and cfg.output_scored_path.stat().st_size > 0:
        df = pd.read_csv(cfg.output_scored_path)
        print(f"File       : {cfg.output_scored_path}")
        print(f"Total rows : {len(df)}")
        if len(df) > 0:
            scores = df["risk_score"]
            print(
                f"Risk score : min={scores.min():.4f}, median={scores.median():.4f}, "
                f"p95={scores.quantile(0.95):.4f}, max={scores.max():.4f}"
            )
            print(f"Flagged >=0.5: {(scores >= 0.5).sum()} ({(scores >= 0.5).mean():.2%})")
            print("\nTop 10 highest-risk sessions:")
            cols = ["session_id", "account_id", "event_ts", "risk_score", "model_version"]
            if "top_reasons" in df.columns:
                cols.append("top_reasons")
            print(
                df.sort_values("risk_score", ascending=False)
                .head(10)[cols]
                .fillna("")
                .to_string(index=False)
            )
    else:
        print(f"No scored output found at {cfg.output_scored_path}")

    print("\n=== Dead-Letter Queue (DLQ) ===")
    if cfg.output_dlq_path.exists() and cfg.output_dlq_path.stat().st_size > 0:
        entries = [
            json.loads(line)
            for line in cfg.output_dlq_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        print(f"File          : {cfg.output_dlq_path}")
        print(f"Total DLQ rows: {len(entries)}")
        cat_counts = Counter(e.get("error_category", "unknown") for e in entries)
        print("By category   :", dict(cat_counts))

        grouped: dict[str, list[dict]] = defaultdict(list)
        for e in entries:
            grouped[e.get("error_category", "unknown")].append(e)

        print("\nQuarantined records by error_category:")
        for category, items in grouped.items():
            fields = dict(Counter(i.get("field", "unknown") for i in items))
            print(f"  [{category}] ({len(items)} rows, fields={fields})")
            for item in items:
                print(f"    - {item.get('session_id')} ({item.get('field')}): {item.get('error_detail')}")
    else:
        print(f"No DLQ output found at {cfg.output_dlq_path}")


if __name__ == "__main__":
    inspect_outputs()
