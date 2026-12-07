"""Model training, account-grouped cross-validation, and artifact export."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import platform
import re
from typing import Any

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, brier_score_loss, log_loss, roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold, StratifiedKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from src.config import Config, load_config
from src.features import (
    ALL_FEATURE_COLS,
    CATEGORICAL_FEATURE_COLS,
    NUMERIC_FEATURE_COLS,
    transform_dataframe,
)


MODEL_VERSION = "logreg-v1"
EXCLUDED_COLUMNS = ("session_id", "account_id", "hour_of_day", "noise_a", "noise_b", "noise_c", "ua_version")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("train")


def build_pipeline(
    numeric_cols: list[str] | None = None,
    categorical_cols: list[str] | None = None,
) -> Pipeline:
    """Build preprocessing + LogisticRegression pipeline."""
    num_cols = numeric_cols if numeric_cols is not None else list(NUMERIC_FEATURE_COLS)
    cat_cols = categorical_cols if categorical_cols is not None else list(CATEGORICAL_FEATURE_COLS)

    num_pipe = Pipeline([
        ("imputer", SimpleImputer(strategy="median", add_indicator=True)),
        ("scaler", StandardScaler()),
    ])
    cat_pipe = Pipeline([
        ("imputer", SimpleImputer(strategy="most_frequent")),
        ("ohe", OneHotEncoder(handle_unknown="ignore", sparse_output=False)),
    ])
    prep = ColumnTransformer(
        transformers=[
            ("num", num_pipe, num_cols),
            ("cat", cat_pipe, cat_cols),
        ],
        remainder="drop",
    )
    return Pipeline([
        ("prep", prep),
        ("clf", LogisticRegression(max_iter=1000, C=1.0, random_state=42)),
    ])


def _compute_metrics(y_true: np.ndarray, y_prob: np.ndarray) -> dict[str, float]:
    return {
        "pr_auc": float(average_precision_score(y_true, y_prob)),
        "roc_auc": float(roc_auc_score(y_true, y_prob)),
        "brier": float(brier_score_loss(y_true, y_prob)),
        "log_loss": float(log_loss(y_true, y_prob)),
    }


def _evaluate_cv(
    X: pd.DataFrame,
    y: np.ndarray,
    splitter: Any,
    groups: np.ndarray | None = None,
    numeric_cols: list[str] | None = None,
    categorical_cols: list[str] | None = None,
) -> dict[str, Any]:
    oof_probs = np.zeros(len(y), dtype=float)
    per_fold: list[dict[str, Any]] = []

    splits = splitter.split(X, y, groups) if groups is not None else splitter.split(X, y)
    for fold_idx, (tr_idx, val_idx) in enumerate(splits):
        pipe = build_pipeline(numeric_cols=numeric_cols, categorical_cols=categorical_cols)
        pipe.fit(X.iloc[tr_idx], y[tr_idx])
        probs = pipe.predict_proba(X.iloc[val_idx])[:, 1]
        oof_probs[val_idx] = probs

        metrics = _compute_metrics(y[val_idx], probs)
        fold_rec: dict[str, Any] = {
            "fold": fold_idx,
            "n_samples": int(len(val_idx)),
            "n_pos": int(y[val_idx].sum()),
            **{k: round(v, 5) for k, v in metrics.items()},
        }
        if groups is not None:
            fold_rec["n_accounts"] = int(len(np.unique(groups[val_idx])))
        per_fold.append(fold_rec)

    summary = {
        "mean": {
            m: round(float(np.mean([f[m] for f in per_fold])), 5)
            for m in ("pr_auc", "roc_auc", "brier", "log_loss")
        },
        "std": {
            m: round(float(np.std([f[m] for f in per_fold], ddof=0)), 5)
            for m in ("pr_auc", "roc_auc", "brier", "log_loss")
        },
        "oof": {k: round(v, 5) for k, v in _compute_metrics(y, oof_probs).items()},
        "per_fold": per_fold,
    }
    return summary


def _extract_leakage_demo_cols(df: pd.DataFrame) -> pd.DataFrame:
    """In-memory-only leakage columns (never saved) to quantify group-leakage gap."""
    def _ua_major(val: Any) -> float:
        m = re.search(r"(\d+)\.\d+\.\d+", str(val))
        return float(m.group(1)) if m else -1.0

    return pd.DataFrame(
        {
            "noise_a": pd.to_numeric(df["noise_a"], errors="coerce"),
            "ua_major": df["client_ua"].apply(_ua_major),
        },
        index=df.index,
    )


def _top_coefficients(pipeline: Pipeline, top_n: int = 8) -> dict[str, list[dict[str, Any]]]:
    prep = pipeline.named_steps["prep"]
    clf = pipeline.named_steps["clf"]
    names = list(prep.get_feature_names_out())
    coefs = clf.coef_[0]
    pairs = sorted(zip(names, coefs), key=lambda item: item[1], reverse=True)
    return {
        "positive": [{"feature": name, "coef": round(float(val), 5)} for name, val in pairs[:top_n]],
        "negative": [{"feature": name, "coef": round(float(val), 5)} for name, val in reversed(pairs[-top_n:])],
    }


def train_and_export(cfg: Config | None = None) -> dict[str, Any]:
    """Run Group-CV evaluation, fit final baseline model, and save artifacts."""
    cfg = cfg or load_config()
    logger.info("Loading training data from %s", cfg.train_data_path)
    df = pd.read_csv(
        cfg.train_data_path,
        keep_default_na=False,
        na_values=["", "nan", "NaN", "null", "NULL", "none", "None"],
    )

    X = transform_dataframe(df)
    y = df["label"].to_numpy(dtype=int)
    groups = df["account_id"].to_numpy()

    logger.info("Running 5-fold StratifiedGroupKFold grouped by account_id...")
    group_cv = _evaluate_cv(
        X,
        y,
        StratifiedGroupKFold(n_splits=5),
        groups=groups,
    )
    logger.info(
        "Group-CV (5-fold): PR-AUC=%.4f +/- %.4f | ROC-AUC=%.4f +/- %.4f | Brier=%.4f | OOF PR-AUC=%.4f",
        group_cv["mean"]["pr_auc"],
        group_cv["std"]["pr_auc"],
        group_cv["mean"]["roc_auc"],
        group_cv["std"]["roc_auc"],
        group_cv["mean"]["brier"],
        group_cv["oof"]["pr_auc"],
    )

    ungrouped_cv = _evaluate_cv(
        X,
        y,
        StratifiedKFold(n_splits=5, shuffle=True, random_state=42),
    )
    logger.info(
        "Ungrouped CV contrast (same clean features): PR-AUC=%.4f | ROC-AUC=%.4f",
        ungrouped_cv["mean"]["pr_auc"],
        ungrouped_cv["mean"]["roc_auc"],
    )

    leak_df = pd.concat([X, _extract_leakage_demo_cols(df)], axis=1)
    leak_ungrouped_cv = _evaluate_cv(
        leak_df,
        y,
        StratifiedKFold(n_splits=5, shuffle=True, random_state=42),
        numeric_cols=[*NUMERIC_FEATURE_COLS, "noise_a", "ua_major"],
        categorical_cols=list(CATEGORICAL_FEATURE_COLS),
    )
    logger.info(
        "Ungrouped CV + leakage cols (noise_a, ua_major): PR-AUC=%.4f | ROC-AUC=%.4f",
        leak_ungrouped_cv["mean"]["pr_auc"],
        leak_ungrouped_cv["mean"]["roc_auc"],
    )

    logger.info("Fitting final %s pipeline on all %d sessions...", MODEL_VERSION, len(X))
    final_pipe = build_pipeline()
    final_pipe.fit(X, y)
    top_coefs = _top_coefficients(final_pipe, top_n=8)

    cfg.model_path.parent.mkdir(parents=True, exist_ok=True)
    cfg.model_meta_path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(final_pipe, cfg.model_path)

    metadata: dict[str, Any] = {
        "model_version": MODEL_VERSION,
        "model_type": "LogisticRegression",
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "runtime": {
            "python": platform.python_version(),
            "scikit_learn": sklearn.__version__,
            "numpy": np.__version__,
            "pandas": pd.__version__,
            "joblib": joblib.__version__,
        },
        "dataset": {
            "rows": int(len(df)),
            "positives": int(y.sum()),
            "positive_rate": round(float(y.mean()), 6),
            "unique_accounts": int(df["account_id"].nunique()),
        },
        "feature_columns": list(ALL_FEATURE_COLS),
        "numeric_feature_count": len(NUMERIC_FEATURE_COLS),
        "categorical_feature_count": len(CATEGORICAL_FEATURE_COLS),
        "excluded_columns": list(EXCLUDED_COLUMNS),
        "cv_group_5fold": group_cv,
        "cv_ungrouped_5fold_contrast": ungrouped_cv,
        "cv_ungrouped_with_leakage_cols_contrast": leak_ungrouped_cv,
        "top_coefficients": top_coefs,
    }
    cfg.model_meta_path.write_text(json.dumps(metadata, indent=2), encoding="utf-8")

    # Smoke reload verification
    reloaded = joblib.load(cfg.model_path)
    smoke_prob = float(reloaded.predict_proba(X.iloc[[0]])[0, 1])
    assert 0.0 <= smoke_prob <= 1.0, f"Invalid smoke probability: {smoke_prob}"
    logger.info(
        "Saved %s (%.1f KB) and %s; smoke probability=%.5f",
        cfg.model_path,
        cfg.model_path.stat().st_size / 1024.0,
        cfg.model_meta_path,
        smoke_prob,
    )
    return metadata


def main() -> None:
    train_and_export()


if __name__ == "__main__":
    main()
