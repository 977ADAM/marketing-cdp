import os
import subprocess
import sys
from pathlib import Path

from cdp.datagen.config import GenConfig
from cdp.datagen.generate import run


def test_run_writes_expected_layout(tmp_path):
    cfg = GenConfig(scale=0.01)
    summary = run(cfg, tmp_path)

    assert (tmp_path / "users" / "users.csv").exists()
    assert (tmp_path / "products" / "products.csv").exists()
    assert (tmp_path / "crm" / "leads.csv").exists()
    assert (tmp_path / "email" / "campaigns.csv").exists()
    assert list((tmp_path / "website_events").glob("events_*.csv"))
    assert list((tmp_path / "orders").glob("orders_*.csv"))
    assert list((tmp_path / "orders").glob("order_items_*.csv"))
    assert list((tmp_path / "email").glob("email_events_*.csv"))

    assert summary["users"] == cfg.scaled(cfg.n_users)
    assert summary["orders"] == summary["purchase_events"]


def test_run_is_deterministic(tmp_path):
    cfg = GenConfig(scale=0.01)
    s1 = run(cfg, tmp_path / "a")
    s2 = run(cfg, tmp_path / "b")
    assert s1 == s2


def _run_cli(out_dir: Path) -> None:
    env = dict(os.environ)
    env["PYTHONHASHSEED"] = "random"  # force a fresh random hash seed per process
    subprocess.run(
        [sys.executable, "-m", "cdp.datagen.generate", "--scale", "0.01", "--out", str(out_dir)],
        check=True,
        env=env,
        cwd=Path(__file__).resolve().parents[2],  # repo root (worktree root)
    )


def test_cross_process_determinism(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    _run_cli(a)
    _run_cli(b)

    a_files = sorted(p.relative_to(a) for p in a.rglob("*.csv"))
    b_files = sorted(p.relative_to(b) for p in b.rglob("*.csv"))
    assert a_files == b_files and a_files, "No CSV files produced or file lists differ"

    for rel in a_files:
        assert (a / rel).read_bytes() == (b / rel).read_bytes(), f"Differs: {rel}"
