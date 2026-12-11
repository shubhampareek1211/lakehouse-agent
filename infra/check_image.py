"""Check that infra/Dockerfile ships everything the app imports or reads at runtime, without Docker.

Why: the image copies an explicit list of paths and installs only non-dev dependencies, so a new module in a
folder that isn't copied, a runtime import of a dev-only package (duckdb, inspect-ai), or a data file outside the
copied folders would only fail on Cloud Run, after a deploy. This catches those offline.

  uv run python infra/check_image.py            static: imports and data files vs COPY lines + runtime deps
  uv run python infra/check_image.py --import   also lay out the image's files in a temp dir with a no-dev venv
                                                (uv sync --no-dev, offline if cached) and import every module there
Exit code 1 on any problem.
"""
import ast
import importlib.metadata as md
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
UV = os.environ.get("UV") or shutil.which("uv") or str(Path.home() / ".local" / "bin" / "uv")
DOCKERFILE = ROOT / "infra" / "Dockerfile"
ENTRY = ["app.py", "config.py"]  # the image runs app.py; everything reachable from it must be inside the image
DATA_FILES = ["config/prices.yaml", "config/datasets/nyc_taxi.yaml", "config/datasets/bakehouse.yaml",
              "web/static/app.js", "web/static/style.css",
              "web/templates/base.html"]


def norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def copied_paths() -> list[str]:
    """Sources of every COPY in the Dockerfile (skipping COPY --from=<image>)."""
    out = []
    for line in DOCKERFILE.read_text().splitlines():
        parts = line.split()
        if not parts or parts[0] != "COPY" or any(p.startswith("--from") for p in parts):
            continue
        out += [p.rstrip("/") for p in parts[1:-1] if not p.startswith("--")]
    return out


def dockerignore_hits(paths: list[str]) -> list[str]:
    """COPY sources that .dockerignore would drop from the context (exact or top-level-folder matches)."""
    pats = [p.strip().rstrip("/") for p in (ROOT / ".dockerignore").read_text().splitlines()
            if p.strip() and not p.startswith("#")]
    return [p for p in paths if p in pats or p.split("/")[0] in pats]


def py_files(paths: list[str]) -> list[Path]:
    files = []
    for p in paths:
        f = ROOT / p
        files += sorted(f.rglob("*.py")) if f.is_dir() else ([f] if f.suffix == ".py" else [])
    return files


def imports_of(path: Path) -> set[str]:
    """Top-level names of absolute imports, including ones inside functions (lazy imports run at runtime too)."""
    names = set()
    for node in ast.walk(ast.parse(path.read_text(), str(path))):
        if isinstance(node, ast.Import):
            names |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            names.add(node.module.split(".")[0])
    return names


def runtime_distributions() -> set[str]:
    """Distributions installed by `uv sync --frozen --no-dev` (from the lock file, no network)."""
    out = subprocess.run([UV, "export", "--frozen", "--no-dev", "--no-hashes", "--format", "requirements-txt"],
                         cwd=ROOT, capture_output=True, text=True, check=True).stdout
    return {norm(re.split(r"[=<>;\[ ]", line, maxsplit=1)[0]) for line in out.splitlines()
            if line and not line.startswith(("#", " ", "-"))}


def static_check() -> list[str]:
    problems = []
    copied = copied_paths()
    for p in copied:
        if not (ROOT / p).exists():
            problems.append(f"Dockerfile copies {p}, which does not exist")
    problems += [f".dockerignore excludes {p}, which the Dockerfile copies" for p in dockerignore_hits(copied)]
    for e in ENTRY:
        if e not in copied:
            problems.append(f"entry file {e} is not copied")
    for d in DATA_FILES:
        if not any(d == c or d.startswith(c + "/") for c in copied):
            problems.append(f"data file {d} (read at runtime) is not under a copied path")

    local = {p.stem if p.suffix == ".py" else p.name for p in ROOT.iterdir()
             if (p.suffix == ".py" or (p.is_dir() and any(p.rglob("*.py")))) and not p.name.startswith(".")}
    shipped = {Path(c).stem if c.endswith(".py") else c.split("/")[0] for c in copied}
    pkg_dists = md.packages_distributions()
    runtime = runtime_distributions()
    stdlib = set(sys.stdlib_module_names)
    for f in py_files(copied):
        rel = f.relative_to(ROOT)
        for name in sorted(imports_of(f)):
            if name in stdlib or name == "__future__":
                continue
            if name in local:
                if name not in shipped:
                    problems.append(f"{rel} imports local module {name!r}, which the image does not copy")
                continue
            dists = {norm(d) for d in pkg_dists.get(name, [])}
            if not dists:
                problems.append(f"{rel} imports {name!r}: no installed distribution provides it")
            elif not dists & runtime:
                problems.append(f"{rel} imports {name!r} from {sorted(dists)}, not a runtime (non-dev) dependency")
    print(f"static: {len(py_files(copied))} files under {copied}, {len(runtime)} runtime distributions")
    return problems


def import_check() -> list[str]:
    """Recreate the image's /app (only the copied paths) with a no-dev venv and import every module."""
    copied = copied_paths()
    with tempfile.TemporaryDirectory(prefix="lakehouse-image-") as tmp:
        app = Path(tmp) / "app"
        app.mkdir()
        for name in ("pyproject.toml", "uv.lock", ".python-version"):
            shutil.copy2(ROOT / name, app / name)
        for c in copied:
            src = ROOT / c
            if src.is_dir():
                shutil.copytree(src, app / c, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
            elif src.exists():
                shutil.copy2(src, app / c)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("VIRTUAL_ENV", "UV_PROJECT"))}
        env["UV_PROJECT_ENVIRONMENT"] = str(app / ".venv")
        sync = [UV, "sync", "--frozen", "--no-dev", "--no-install-project", "--quiet"]
        if subprocess.run(sync + ["--offline"], cwd=app, env=env).returncode != 0:
            subprocess.run(sync, cwd=app, env=env, check=True)  # cache miss: fetch from PyPI
        modules = ["app"] + sorted(
            ".".join(f.relative_to(app).with_suffix("").parts).removesuffix(".__init__")
            for c in copied if (app / c).is_dir() for f in (app / c).rglob("*.py"))
        # No .env in the image: settings are empty, as on Cloud Run before env vars resolve. Importing must not
        # need them (config._req raises only when a client is built).
        clean = {k: v for k, v in env.items()
                 if not k.startswith(("DATABRICKS_", "GOOGLE_", "MCP_", "RUN_", "APPROVE_", "PROMOTER_"))}
        code = ("import importlib, sys\nbad = []\nfor m in sys.argv[1:]:\n    try:\n        importlib.import_module(m)\n"
                "    except Exception as e:\n        bad.append(f'{m}: {type(e).__name__}: {e}')\n"
                "print('\\n'.join(bad)); print(f'imported {len(sys.argv) - 1 - len(bad)}/{len(sys.argv) - 1}', "
                "file=sys.stderr)\nsys.exit(1 if bad else 0)")
        r = subprocess.run([str(app / ".venv" / "bin" / "python"), "-c", code, *modules], cwd=app, env=clean,
                           capture_output=True, text=True, timeout=600)
        print(r.stderr.strip().splitlines()[-1] if r.stderr.strip() else "", f"(in {app})")
        return [f"import failed in image layout: {line}" for line in r.stdout.splitlines() if line.strip()]


def main() -> int:
    if not (ROOT / ".python-version").exists():
        print("PROBLEM: .python-version missing (the Dockerfile copies it)")
        return 1
    problems = static_check()
    if "--import" in sys.argv:
        problems += import_check()
    for p in problems:
        print("PROBLEM:", p)
    print("OK" if not problems else f"{len(problems)} problem(s)")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
