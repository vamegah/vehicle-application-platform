#!/usr/bin/env python3
"""Generate the OpenAPI clients of contracts/clients.yaml, or check them for drift (task 2.7, Req 14.7).

    python contracts/tools/generate_clients.py            # regenerate and write every client
    python contracts/tools/generate_clients.py --check    # regenerate into a temp dir; fail on any difference

Tools (pinned in DEPENDENCIES.lock.md, installed by `npm ci` in contracts/): openapi-typescript 7.13.0 for the
TypeScript client; @openapitools/openapi-generator-cli 2.44.0 running the generator jar pinned in
contracts/openapitools.json (7.28.0, Java 21 on PATH) for Java clients. Java clients are generated from a Redocly
bundle of the input, because the generator's parser rejects the unencoded `{...}` path templates in $ref pointers.
Java options: library `native`, `useJackson3=true` (ADR-006), no nullable module, no bean validation, no timestamps.

--check prints each stale client and the files that differ, and exits 1. Requires PyYAML.
"""
from __future__ import annotations

import argparse
import filecmp
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
TOOLS = REPO / "contracts" / "node_modules" / ".bin"
JAVA_OPTIONS = ("useJackson3=true", "openApiNullable=false", "useBeanValidation=false", "hideGenerationTimestamp=true",
                "library=native", "annotationLibrary=none", "useJakartaEe=true")
GLOBAL = "apiTests=false,modelTests=false,apiDocs=false,modelDocs=false"


def tool(name: str) -> str:
    exe = TOOLS / (name + (".cmd" if os.name == "nt" else ""))
    if not exe.exists():
        raise SystemExit(f"generate_clients: {exe} missing; run `npm ci` in contracts/")
    return str(exe)


def run(cmd: list[str], cwd: Path) -> None:
    env = dict(os.environ, REDOCLY_TELEMETRY="off", REDOCLY_SUPPRESS_UPDATE_NOTICE="true")
    proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, encoding="utf-8", errors="replace", env=env,
                          shell=os.name == "nt")
    if proc.returncode != 0:
        raise SystemExit(f"generate_clients: {' '.join(Path(c).name if i == 0 else c for i, c in enumerate(cmd))} failed:\n"
                         f"{proc.stdout[-3000:]}\n{proc.stderr[-3000:]}")


def normalize_tree(path: Path) -> None:
    """LF line endings and no trailing generator metadata, so output is identical on Windows and Linux."""
    files = [path] if path.is_file() else [p for p in path.rglob("*") if p.is_file()]
    for f in files:
        data = f.read_bytes().replace(b"\r\n", b"\n")
        f.write_bytes(data)


def generate_typescript(client: dict, root: Path, out: Path) -> Path:
    target = out / Path(client["output"]).name
    run([tool("openapi-typescript"), str(root / client["input"]), "-o", str(target)], cwd=root / "contracts")
    normalize_tree(target)
    return target


def generate_java(client: dict, root: Path, out: Path) -> Path:
    bundle = out / "bundle.yaml"
    run([tool("redocly"), "bundle", str(root / client["input"]), "-o", str(bundle)], cwd=root / "contracts")
    project = out / "project"
    pkg = client["package"]
    props = ",".join(JAVA_OPTIONS + (f"invokerPackage={pkg}", f"apiPackage={pkg}.api", f"modelPackage={pkg}.model"))
    run([tool("openapi-generator-cli"), "--openapitools", str(REPO / "contracts" / "openapitools.json"), "generate",
         "-g", "java", "-i", str(bundle), "-o", str(project), "--additional-properties", props, "--global-property", GLOBAL],
        cwd=root / "contracts")
    package_dir = project / "src" / "main" / "java" / Path(*pkg.split("."))
    if not package_dir.is_dir():
        raise SystemExit(f"generate_clients: the generator produced no {pkg} package")
    normalize_tree(package_dir)
    return package_dir


def target_path(client: dict, root: Path) -> Path:
    base = root / client["output"]
    return base / Path(*client["package"].split(".")) if client["generator"] == "java" else base


def generate(client: dict, root: Path, out: Path) -> Path:
    return {"typescript": generate_typescript, "java": generate_java}[client["generator"]](client, root, out)


def differences(generated: Path, committed: Path) -> list[str]:
    if generated.is_file():
        if not committed.is_file():
            return ["missing"]
        same = generated.read_bytes() == committed.read_bytes().replace(b"\r\n", b"\n")
        return [] if same else ["content differs"]
    if not committed.is_dir():
        return ["missing"]
    gen = {p.relative_to(generated).as_posix() for p in generated.rglob("*") if p.is_file()}
    com = {p.relative_to(committed).as_posix() for p in committed.rglob("*") if p.is_file()}
    out = [f"{f}: not generated (remove it)" for f in sorted(com - gen)] + [f"{f}: missing" for f in sorted(gen - com)]
    for f in sorted(gen & com):
        if (generated / f).read_bytes() != (committed / f).read_bytes().replace(b"\r\n", b"\n"):
            out.append(f"{f}: content differs")
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail on drift instead of writing")
    parser.add_argument("--root", type=Path, default=REPO, help="repository tree to generate for (default: this one)")
    parser.add_argument("--only", action="append", help="limit to these client names")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    clients = yaml.safe_load((root / "contracts" / "clients.yaml").read_text(encoding="utf-8"))["clients"]
    clients = [c for c in clients if not args.only or c["name"] in args.only]
    stale = 0
    for client in clients:
        with tempfile.TemporaryDirectory(prefix="clients-") as tmp:
            generated = generate(client, root, Path(tmp))
            target = target_path(client, root)
            if args.check:
                diff = differences(generated, target)
                if diff:
                    stale += 1
                    rel = target.relative_to(root).as_posix()
                    print(f"STALE client {client['name']} ({rel}) from {client['input']}:")
                    for d in diff[:40]:
                        print(f"  {d}")
                    print(f"  regenerate with: python contracts/tools/generate_clients.py --only {client['name']}")
                else:
                    print(f"up to date: {client['name']}")
            else:
                if target.is_dir():
                    shutil.rmtree(target)
                target.parent.mkdir(parents=True, exist_ok=True)
                if generated.is_dir():
                    shutil.copytree(generated, target)
                else:
                    shutil.copy2(generated, target)
                print(f"generated: {client['name']} -> {target.relative_to(root).as_posix()}")
    if args.check:
        print(f"generate_clients: {'FAILED' if stale else 'OK'} ({len(clients)} clients, {stale} stale)")
    return 1 if stale else 0


if __name__ == "__main__":
    sys.exit(main())
