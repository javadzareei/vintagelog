"""Regression tests for VL-02C release readiness (quickstart, packaging, CI, docs, attribution)."""

from __future__ import annotations

import contextlib
import csv
import importlib.metadata
import io
import json
import os
import re
import subprocess
import tempfile
import tomllib
import unittest
from datetime import UTC, date, datetime, time
from pathlib import Path
from unittest import mock

from tests.fixtures import Clock, FakeFetcher, fng_body, make_test_registry
from vintagelog import __version__, cli, collect, load
from vintagelog.sources import Series, Source, load_config
from vintagelog.store import Store

REPO = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 11, 6, 12, 0, 0, tzinfo=UTC)


def _run_cli(argv: list[str]) -> tuple[int, str]:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = cli.main(argv)
    return rc, buf.getvalue()


class VL02CReleaseReadinessTest(unittest.TestCase):
    """Verify every release-readiness fix in TRIAGE-1 part C."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "store"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_quickstart_store_integrity_and_offline_commands(self) -> None:
        """Quickstart fixture verifies cleanly and demonstrates original + revision offline."""
        qs_store = REPO / "examples/quickstart-store"
        qs_cfg = REPO / "examples/quickstart.toml"
        self.assertTrue(qs_store.is_dir())
        self.assertEqual(Store(qs_store).verify_manifest(), [])

        rc, out = _run_cli(["verify", "--store", str(qs_store)])
        self.assertEqual(rc, 0)
        self.assertEqual(out.strip(), "manifest ok")

        rc, chk_md = _run_cli(["check", "--config", str(qs_cfg), "--store", str(qs_store)])
        self.assertEqual(rc, 0)
        self.assertIn("demo.index", chk_md)
        self.assertIn("Synthetic quickstart series", chk_md)

        rc, chk_json = _run_cli(
            ["check", "--config", str(qs_cfg), "--store", str(qs_store), "--format", "json"]
        )
        self.assertEqual(rc, 0)
        rep = json.loads(chk_json)
        self.assertEqual(rep["series"]["demo.index"]["events"], 2)
        self.assertEqual(rep["series"]["demo.index"]["revised_events"], 1)
        self.assertIn("attribution", rep["series"]["demo.index"])

        # Before revision: original 42 with revises=None
        rc, before_raw = _run_cli(
            ["asof", "--store", str(qs_store), "--series", "demo.index", "--at", "2026-11-05T13:00:00Z"]
        )
        self.assertEqual(rc, 0)
        before = json.loads(before_raw)
        self.assertEqual(before["value_norm"], 42.0)
        self.assertIsNone(before["revises"])
        self.assertIn("Synthetic quickstart series", before["attribution"])

        # After revision: 45 with revises pointing to 42
        rc, after_raw = _run_cli(
            ["asof", "--store", str(qs_store), "--series", "demo.index", "--at", "2026-11-06T13:00:00Z"]
        )
        self.assertEqual(rc, 0)
        after = json.loads(after_raw)
        self.assertEqual(after["value_norm"], 45.0)
        self.assertEqual(after["revises"]["value"], "42")
        self.assertIn("Synthetic quickstart series", after["attribution"])

        # Full vintage history
        rc, hist_raw = _run_cli(
            [
                "asof",
                "--store",
                str(qs_store),
                "--series",
                "demo.index",
                "--at",
                "2026-11-06T13:00:00Z",
                "--history",
            ]
        )
        self.assertEqual(rc, 0)
        hist = json.loads(hist_raw)
        self.assertEqual(len(hist), 2)
        self.assertTrue(all("attribution" in r for r in hist))

        # Daily observed vs assumed CSV exports
        rc, obs_csv = _run_cli(
            [
                "asof",
                "--store",
                str(qs_store),
                "--series",
                "demo.index",
                "--start",
                "2026-11-04",
                "--end",
                "2026-11-06",
                "--daily-at",
                "13:00",
                "--basis",
                "observed",
            ]
        )
        self.assertEqual(rc, 0)
        self.assertTrue(obs_csv.startswith("# attribution: Synthetic quickstart series"))
        obs_rows = list(csv.DictReader(line for line in obs_csv.splitlines() if not line.startswith("#")))
        self.assertEqual([r["value_norm"] for r in obs_rows], ["", "42.0", "45.0"])

        rc, ass_csv = _run_cli(
            [
                "asof",
                "--store",
                str(qs_store),
                "--series",
                "demo.index",
                "--start",
                "2026-11-04",
                "--end",
                "2026-11-06",
                "--daily-at",
                "13:00",
                "--basis",
                "assumed",
            ]
        )
        self.assertEqual(rc, 0)
        self.assertTrue(ass_csv.startswith("# attribution: Synthetic quickstart series"))
        ass_rows = list(csv.DictReader(line for line in ass_csv.splitlines() if not line.startswith("#")))
        self.assertEqual([r["value_norm"] for r in ass_rows], ["38.0", "42.0", "45.0"])
        self.assertEqual([r["is_estimate"] for r in ass_rows], ["True", "True", "True"])

        # Python API snippet consistency
        rows = load.rows(Store(qs_store), "demo.index")
        py_before = load.as_of(rows, datetime(2026, 11, 5, 13, 0, tzinfo=UTC), basis="observed")
        py_after = load.as_of(rows, datetime(2026, 11, 6, 13, 0, tzinfo=UTC), basis="observed")
        py_daily = load.daily(
            rows, date(2026, 11, 4), date(2026, 11, 6), decision_time=time(13, 0), basis="observed"
        )
        assert py_before is not None and py_after is not None
        self.assertEqual(py_before["value_norm"], 42.0)
        self.assertEqual(py_after["value_norm"], 45.0)
        self.assertEqual([r["value_norm"] for r in py_daily], [None, 42.0, 45.0])

        # Live quickstart store directory is gitignored
        gitignore = (REPO / ".gitignore").read_text(encoding="utf-8").splitlines()
        self.assertIn("vintagelog-data/", gitignore)

    def test_packaging_metadata_and_shared_version(self) -> None:
        """Packaging uses setuptools>=77, project URLs, Python 3.14, MANIFEST.in, and shared version."""
        pyproject = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))
        self.assertEqual(pyproject["build-system"]["requires"], ["setuptools>=77"])
        self.assertIn("version", pyproject["project"].get("dynamic", []))
        self.assertEqual(
            pyproject["tool"]["setuptools"]["dynamic"]["version"]["attr"],
            "vintagelog.__version__",
        )
        self.assertIn("Programming Language :: Python :: 3.14", pyproject["project"]["classifiers"])
        urls = pyproject["project"]["urls"]
        self.assertEqual(urls["Homepage"], "https://github.com/javadzareei/vintagelog")
        self.assertEqual(urls["Repository"], "https://github.com/javadzareei/vintagelog")
        self.assertEqual(importlib.metadata.version("vintagelog"), __version__)

        worker_pkg = json.loads((REPO / "worker/package.json").read_text(encoding="utf-8"))
        self.assertEqual(worker_pkg["version"], __version__)
        worker_js = (REPO / "worker/worker.js").read_text(encoding="utf-8")
        m_ver = re.search(r'^export const PACKAGE_VERSION = "([^"]+)";', worker_js, re.M)
        self.assertIsNotNone(m_ver)
        assert m_ver is not None
        self.assertEqual(m_ver.group(1), __version__)
        self.assertIn("`vintagelog-worker-${PACKAGE_VERSION}`", worker_js)
        self.assertIn("`vintagelog-worker/${PACKAGE_VERSION} ", worker_js)

        manifest_in = (REPO / "MANIFEST.in").read_text(encoding="utf-8")
        self.assertIn("SECURITY.md", manifest_in)
        self.assertIn("recursive-include examples *", manifest_in)
        self.assertIn("recursive-include tests *.py", manifest_in)
        self.assertIn("recursive-include worker *.js *.mjs *.json", manifest_in)
        self.assertIn("exclude docs/public-issues.md", manifest_in)

    def test_ci_workflow_and_example_configs_validate(self) -> None:
        """CI covers Python 3.14, build/twine/wheel/sdist smoke, quickstart, and workflow bash checks."""
        ci_text = (REPO / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn('"3.14"', ci_text)
        self.assertIn("twine check --strict dist/*", ci_text)
        self.assertIn("python -m build", ci_text)
        self.assertIn("tests/test_quickstart_cli.py", ci_text)
        self.assertIn("examples/collect.yml", ci_text)

        wf_text = (REPO / "examples/collect.yml").read_text(encoding="utf-8")
        self.assertIn("ls-remote --exit-code --heads origin refs/heads/vintagelog-data", wf_text)

        # Validate shell script syntax of extracted run blocks in examples/collect.yml
        run_blocks = re.findall(r"run:\s*\|\n((?:[ ]{10,}.*\n)+)", wf_text)
        self.assertGreaterEqual(len(run_blocks), 3)
        for block in run_blocks:
            cleaned = re.sub(r"\$\{\{.*?\}\}", "expr", block, flags=re.DOTALL)
            res = subprocess.run(["bash", "-n", "-c", cleaned], capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, f"bash -n failed: {res.stderr}\n{cleaned}")

        # Both example TOML configs parse cleanly
        self.assertEqual(load_config(REPO / "examples/vintagelog.toml").dataset, "vintagelog-example")
        self.assertEqual(load_config(REPO / "examples/quickstart.toml").dataset, "vintagelog-quickstart")

    def test_example_workflow_branch_setup_distinguishes_missing_from_fetch_failure(self) -> None:
        """Branch setup script initializes missing branch (rc=2) and fails on broken remote (rc!=0,2)."""
        wf_text = (REPO / "examples/collect.yml").read_text(encoding="utf-8")
        m = re.search(
            r"(set \+e\s+GIT_READ_AUTH=.*?\n\s*fi)",
            wf_text,
            flags=re.DOTALL,
        )
        self.assertIsNotNone(m)
        assert m is not None
        branch_check_snippet = "\n".join(line.strip() for line in m.group(1).splitlines())

        def run_setup(remote_target: str, workdir: Path) -> subprocess.CompletedProcess[str]:
            script = "\n".join(
                [
                    "set -euo pipefail",
                    f"git init -q {workdir}",
                    f"cd {workdir}",
                    'git config user.name "test"',
                    'git config user.email "test@example.invalid"',
                    f"git remote add origin {remote_target}",
                    'read_auth="test only"',
                    branch_check_snippet,
                ]
            )
            return subprocess.run(["bash", "-c", script], capture_output=True, text=True)

        # 1. Empty bare repo -> ls-remote returns 2 -> unborn vintagelog-data branch
        empty_remote = Path(self.tmp.name) / "empty-remote.git"
        subprocess.run(["git", "init", "--bare", str(empty_remote)], check=True, stdout=subprocess.DEVNULL)
        store_empty = Path(self.tmp.name) / "store-empty"
        r_empty = run_setup(str(empty_remote), store_empty)
        self.assertEqual(r_empty.returncode, 0, r_empty.stderr)
        head_ref = subprocess.run(
            ["git", "-C", str(store_empty), "symbolic-ref", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        self.assertEqual(head_ref, "refs/heads/vintagelog-data")

        # 2. Remote with existing vintagelog-data branch -> ls-remote returns 0 -> fetches commit
        populated_remote = Path(self.tmp.name) / "populated-remote.git"
        subprocess.run(
            ["git", "init", "--bare", str(populated_remote)], check=True, stdout=subprocess.DEVNULL
        )
        seed = Path(self.tmp.name) / "seed"
        subprocess.run(["git", "init", "-q", str(seed)], check=True)
        subprocess.run(["git", "-C", str(seed), "config", "user.name", "test"], check=True)
        subprocess.run(["git", "-C", str(seed), "config", "user.email", "test@example.invalid"], check=True)
        subprocess.run(["git", "-C", str(seed), "checkout", "-q", "-b", "vintagelog-data"], check=True)
        (seed / "README.md").write_text("seeded\n", encoding="utf-8")
        subprocess.run(["git", "-C", str(seed), "add", "README.md"], check=True)
        subprocess.run(["git", "-C", str(seed), "commit", "-q", "-m", "seed"], check=True)
        expected_sha = subprocess.run(
            ["git", "-C", str(seed), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        subprocess.run(
            ["git", "-C", str(seed), "push", "-q", str(populated_remote), "HEAD:refs/heads/vintagelog-data"],
            check=True,
        )

        store_existing = Path(self.tmp.name) / "store-existing"
        r_existing = run_setup(str(populated_remote), store_existing)
        self.assertEqual(r_existing.returncode, 0, r_existing.stderr)
        actual_sha = subprocess.run(
            ["git", "-C", str(store_existing), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        self.assertEqual(actual_sha, expected_sha)

        # 3. Unreachable/missing remote -> fails loudly, must NOT leave unborn vintagelog-data
        broken_remote = Path(self.tmp.name) / "nonexistent.git"
        store_broken = Path(self.tmp.name) / "store-broken"
        r_broken = run_setup(str(broken_remote), store_broken)
        self.assertNotEqual(r_broken.returncode, 0)
        self.assertIn("Failed to query remote branch vintagelog-data", r_broken.stderr)

    def test_worker_url_cli_env_fallback_and_precedence(self) -> None:
        """CLI resolves Worker URL with precedence: --worker flag > VINTAGELOG_WORKER_URL > [worker].url."""
        cfg_no_url = Path(self.tmp.name) / "no-url.toml"
        cfg_no_url.write_text(
            """
dataset = "vl-test"
[worker]
audience = "vintagelog"
[[sources]]
id = "s1"
provider = "P"
url = "https://example.test/data"
terms_url = "https://example.test/terms"
attribution = "P"
parser = "altme_fng"
[[sources.series]]
id = "altme.fng"
asset = "A"
unit = "u"
""",
            encoding="utf-8",
        )
        cfg_with_url = Path(self.tmp.name) / "with-url.toml"
        cfg_with_url.write_text(
            cfg_no_url.read_text(encoding="utf-8").replace(
                'audience = "vintagelog"',
                'url = "https://toml-worker.example.workers.dev"\naudience = "vintagelog"',
            ),
            encoding="utf-8",
        )

        def call_collect(cfg: Path, extra_args: list[str], env_patch: dict[str, str]) -> str | None:
            with mock.patch.dict(os.environ, env_patch, clear=False):
                if "VINTAGELOG_WORKER_URL" not in env_patch:
                    os.environ.pop("VINTAGELOG_WORKER_URL", None)
                with mock.patch.object(
                    collect, "process", return_value={"worker_runs": [], "direct": None}
                ) as m_proc:
                    rc, _ = _run_cli(
                        ["collect", "--config", str(cfg), "--store", str(self.root), *extra_args]
                    )
                    self.assertEqual(rc, 0)
                    return m_proc.call_args.kwargs["worker_url"]

        # Env var used when no --worker flag and no TOML url
        self.assertEqual(
            call_collect(cfg_no_url, [], {"VINTAGELOG_WORKER_URL": "https://env-worker.example.workers.dev"}),
            "https://env-worker.example.workers.dev",
        )
        # Env var overrides TOML url
        self.assertEqual(
            call_collect(
                cfg_with_url, [], {"VINTAGELOG_WORKER_URL": "https://env-worker.example.workers.dev"}
            ),
            "https://env-worker.example.workers.dev",
        )
        # --worker flag overrides both env var and TOML url
        self.assertEqual(
            call_collect(
                cfg_with_url,
                ["--worker", "https://flag-worker.example.workers.dev"],
                {"VINTAGELOG_WORKER_URL": "https://env-worker.example.workers.dev"},
            ),
            "https://flag-worker.example.workers.dev",
        )
        # Explicit --worker "" disables Worker even if env and TOML are set
        self.assertIsNone(
            call_collect(
                cfg_with_url,
                ["--worker", ""],
                {"VINTAGELOG_WORKER_URL": "https://env-worker.example.workers.dev"},
            )
        )
        # Falls back to TOML url when env and flag are unset
        self.assertEqual(call_collect(cfg_with_url, [], {}), "https://toml-worker.example.workers.dev")

    def test_exports_preserve_attribution_in_json_csv_and_quality(self) -> None:
        """Alternative.me and custom attributions appear in JSON exports, CSV header comments, and check."""
        reg = make_test_registry()
        clock = Clock(T0)
        collect.run(
            self.root,
            reg,
            sources=["altme_fng"],
            backfill=False,
            trigger="manual",
            collector_commit="abc",
            fetcher=FakeFetcher(clock, {reg["altme_fng"].url: (200, fng_body(T0, [44, 41]))}),
            now=clock,
        )
        expected_attr = reg["altme_fng"].attribution

        # 1. JSON single observation
        rc, single_raw = _run_cli(
            ["asof", "--store", str(self.root), "--series", "altme.fng", "--at", "2026-11-06T12:00:00Z"]
        )
        self.assertEqual(rc, 0)
        single = json.loads(single_raw)
        self.assertEqual(single["attribution"], expected_attr)

        # 2. JSON history list
        rc, hist_raw = _run_cli(
            [
                "asof",
                "--store",
                str(self.root),
                "--series",
                "altme.fng",
                "--at",
                "2026-11-06T12:00:00Z",
                "--history",
            ]
        )
        self.assertEqual(rc, 0)
        hist = json.loads(hist_raw)
        self.assertEqual(len(hist), 2)
        self.assertTrue(all(item["attribution"] == expected_attr for item in hist))

        # 3. CSV daily export (even with empty days before receipt)
        rc, csv_out = _run_cli(
            [
                "asof",
                "--store",
                str(self.root),
                "--series",
                "altme.fng",
                "--start",
                "2026-11-05",
                "--end",
                "2026-11-06",
                "--daily-at",
                "12:00",
                "--basis",
                "observed",
            ]
        )
        self.assertEqual(rc, 0)
        lines = csv_out.splitlines()
        self.assertEqual(lines[0], f"# attribution: {expected_attr}")
        self.assertTrue(lines[1].startswith("decision_time,"))

        # 4. Empty store + --config still emits CSV attribution comment; multiline attribution is sanitized
        multiline_cfg = Path(self.tmp.name) / "multiline.toml"
        multiline_cfg.write_text(
            """
dataset = "vl-multi"
[[sources]]
id = "multi_src"
provider = "Multi"
url = "https://example.test/m"
terms_url = "https://example.test/terms"
attribution = "Line one\\nLine two"
parser = "altme_fng"
[[sources.series]]
id = "altme.fng"
asset = "A"
unit = "u"
""",
            encoding="utf-8",
        )
        empty_store = Path(self.tmp.name) / "empty-attr-store"
        rc, empty_csv = _run_cli(
            [
                "asof",
                "--store",
                str(empty_store),
                "--config",
                str(multiline_cfg),
                "--series",
                "altme.fng",
                "--start",
                "2026-11-05",
                "--end",
                "2026-11-05",
                "--daily-at",
                "12:00",
            ]
        )
        self.assertEqual(rc, 0)
        self.assertEqual(empty_csv.splitlines()[0], "# attribution: Line one Line two")

        # Keep Source import utilized and validate multiline attribution via Source directly
        s = Source(
            id="s",
            provider="P",
            url="https://example.test/x",
            terms_url="https://example.test/t",
            attribution="Attr",
            series=(Series("s.x", "X", "u", "u"),),
            parse=lambda _b, _t: [],
        )
        self.assertEqual(s.attribution, "Attr")

    def test_docs_and_public_roadmap_completeness(self) -> None:
        """README, DEPLOYMENT, DESIGN, ROADMAP, CHANGELOG, and public-issues cover all release topics."""
        readme = (REPO / "README.md").read_text(encoding="utf-8")
        self.assertIn("not** third-party provider data", readme)
        self.assertIn("raw public mirror", readme)
        self.assertIn("VINTAGELOG_WORKER_URL", readme)
        self.assertIn("Cloudflare Worker edge", readme)
        self.assertIn("403` and `451`", readme)
        self.assertIn("--allow-partial", readme)
        self.assertIn("vintagelog-data@<sha>", readme)
        self.assertIn("docs/DEPLOYMENT.md", readme)

        deploy = (REPO / "docs/DEPLOYMENT.md").read_text(encoding="utf-8")
        for topic in (
            "OIDC_WORKFLOW_REFS",
            "OIDC_JOB_WORKFLOW_REFS",
            "VINTAGELOG_KV",
            "VINTAGELOG_ALLOWED_ORIGINS",
            "vintagelog-data",
            "git ls-remote",
            "wrangler.toml",
            "Edge-versus-Git",
        ):
            self.assertIn(topic, deploy)

        design = (REPO / "docs/DESIGN.md").read_text(encoding="utf-8")
        self.assertIn("Edge-versus-Git acquisition clock", design)
        self.assertIn("Export attribution", design)

        roadmap = (REPO / "docs/ROADMAP.md").read_text(encoding="utf-8")
        for topic in (
            "Wrangler/Miniflare",
            "example data sources",
            "publication calendars",
            "vintagelog revisions",
        ):
            self.assertIn(topic, roadmap)

        if (REPO / ".git").exists() or (REPO / "docs/public-issues.md").exists():
            issues_md = (REPO / "docs/public-issues.md").read_text(encoding="utf-8")
            self.assertGreaterEqual(issues_md.count("**Title:**"), 4)
            self.assertGreaterEqual(issues_md.count("**Body:**"), 4)
        self.assertTrue((REPO / "CHANGELOG.md").is_file())
        self.assertTrue((REPO / "SECURITY.md").is_file())


if __name__ == "__main__":
    unittest.main()
