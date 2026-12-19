#!/usr/bin/env bash
# Pre-release hygiene, line-ending, link, and packaging guard script for
# `rust-actor-framework` (`raf`).
#
# Performs five mandatory release gates before publishing to GitHub and crates.io:
# 1. Verifies `.gitattributes` exists and scans workspace text files to ensure
#    zero CRLF (`\r\n`) line endings crept in (`BUG-02`).
# 2. Scans public documentation, source code, macros, companion crates, and examples
#    to guarantee zero dangling references to internal development/handoff directories.
# 3. Verifies all relative Markdown links across public `README.md`s and `doc/user/`.
# 4. Validates `[package].repository`, `[package].documentation`, and
#    `[package].exclude` rules across all 7 workspace `Cargo.toml` manifests
#    (compatible with Python 3.8+ even without `tomllib`, `BUG-03` & `BUG-05`).
# 5. Checks the working tree for residual internal handoff directories and prints a
#    prominent bold-red `[RELEASE REMINDER]` banner for the project maintainer.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

RED='\033[1;31m'
YELLOW='\033[1;33m'
GREEN='\033[1;32m'
RESET='\033[0m'

fail=0

echo "==> [1/5] Checking .gitattributes and verifying zero CRLF (\\r\\n) line endings..."
python3 - <<'PY' || fail=1
import os
import sys
from pathlib import Path

gitattr = Path(".gitattributes")
if not gitattr.is_file():
    print("FAIL: missing root `.gitattributes` enforcing `eol=lf`.", file=sys.stderr)
    sys.exit(1)
attr_text = gitattr.read_text(encoding="utf-8")
if "eol=lf" not in attr_text:
    print("FAIL: `.gitattributes` must enforce `eol=lf`.", file=sys.stderr)
    sys.exit(1)

checked_exts = {
    ".rs", ".toml", ".md", ".sh", ".py", ".json", ".stderr", ".yml", ".yaml",
}
checked_names = {".gitignore", ".gitattributes"}
skip_dirs = {".git", "target"}

crlf_files = []
checked_count = 0
for dirpath, dirnames, filenames in os.walk("."):
    dirnames[:] = sorted(d for d in dirnames if d not in skip_dirs)
    for fname in sorted(filenames):
        p = Path(dirpath) / fname
        if p.suffix.lower() in checked_exts or fname in checked_names:
            checked_count += 1
            raw = p.read_bytes()
            if b"\r\n" in raw:
                crlf_files.append(str(p))

if crlf_files:
    print(
        f"FAIL: detected CRLF (\\r\\n) line endings in {len(crlf_files)} file(s) "
        f"(run `git add --renormalize .` or convert to LF):",
        file=sys.stderr,
    )
    for item in crlf_files[:25]:
        print(f"  - {item}", file=sys.stderr)
    if len(crlf_files) > 25:
        print(f"  ... and {len(crlf_files) - 25} more.", file=sys.stderr)
    sys.exit(1)

print(f"PASS: `.gitattributes` verified and all {checked_count} workspace text files use Unix LF.")
PY

echo "==> [2/5] Scanning public docs, sources, crates, and examples for internal doc/ references..."
python3 - <<'PY' || fail=1
import re
import sys
from pathlib import Path

scan_targets = [Path(".")]

# Forbidden internal directory / handoff markers in public deliverables
forbidden_patterns = [
    (re.compile(r"doc/Glm\b"), "doc/Glm"),
    (re.compile(r"doc/Kimi\b"), "doc/Kimi"),
    (re.compile(r"doc/BugFix\b"), "doc/BugFix"),
    (re.compile(r"doc/RustActorFrameworkDesign\b"), "doc/RustActorFrameworkDesign"),
    (re.compile(r"doc/HandOff\.md\b"), "doc/HandOff.md"),
    (re.compile(r"doc/bug_fix\b"), "doc/bug_fix"),
    (re.compile(r"doc/design\b"), "doc/design"),
    (re.compile(r"doc/operations\b"), "doc/operations"),
    (re.compile(r"(?<![A-Za-z0-9_])HandOff\.md\b"), "HandOff.md"),
    (re.compile(r"(?<![A-Za-z0-9_])AGENTS\.md\b"), "AGENTS.md"),
    (re.compile(r"(?<![A-Za-z0-9_])CLAUDE\.md\b"), "CLAUDE.md"),
    (re.compile(r"\]\((?:\.\./|\./)*doc/(?:design|bug_fix|operations)/"), "relative markdown link to internal doc/"),
]

text_exts = {".md", ".rs", ".sh", ".py", ".toml", ".json", ".yml", ".yaml", ".stderr", ".svg"}
text_names = {"Cargo.lock", "LICENSE-MIT", "LICENSE-APACHE", ".gitignore", ".gitattributes"}
violations = []

def iter_files():
    for t in scan_targets:
        if not t.exists():
            continue
        if t.is_file():
            yield t
        else:
            for p in sorted(t.rglob("*")):
                if (
                    p.is_file()
                    and (p.suffix in text_exts or p.name in text_names)
                    and "target" not in p.parts
                    and ".git" not in p.parts
                ):
                    yield p

for path in iter_files():
    content = path.read_text(encoding="utf-8")
    for lineno, line in enumerate(content.splitlines(), 1):
        if path.suffix in {".md", ".rs"}:
            for regex, label in forbidden_patterns:
                if regex.search(line):
                    violations.append(f"  {path}:{lineno}: forbidden reference `{label}` -> {line.strip()}")
        if re.search(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]", line):
            violations.append(f"  {path}:{lineno}: non-English CJK text is not allowed in public deliverables")

if violations:
    print("FAIL: found forbidden internal doc/handoff references in public files:", file=sys.stderr)
    for v in violations:
        print(v, file=sys.stderr)
    sys.exit(1)

print("PASS: zero references to internal doc/ directories or HandOff.md across all public files.")
PY

echo "==> [3/5] Verifying relative Markdown links across README.md, doc/user/, and sub-crates..."
python3 - <<'PY' || fail=1
import re
import sys
from pathlib import Path

md_files = []
for candidate in [Path("README.md"), Path("CHANGELOG.md"), Path("CONTRIBUTING.md"), Path("ROADMAP.md"), Path("SECURITY.md"), Path("raf-macros/README.md"), Path("fuzz/README.md"), Path("performance/README.md"), Path("performance/codecs.md")]:
    if candidate.is_file():
        md_files.append(candidate)
for folder in [Path("doc/user"), Path("doc/spec"), Path("crates")]:
    if folder.is_dir():
        md_files.extend(sorted(folder.rglob("*.md")))

link_re = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")
fence_re = re.compile(r"^\s*(`{3,}|~{3,})")

broken = []
for md in md_files:
    in_fence = False
    for lineno, line in enumerate(md.read_text(encoding="utf-8").splitlines(), 1):
        if fence_re.match(line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        clean_line = re.sub(r'`[^`]*`', '', line)
        for raw_target in link_re.findall(clean_line):
            target = raw_target.strip().split()[0]
            if (
                target.startswith(("http://", "https://", "mailto:", "#"))
                or "://" in target
            ):
                continue
            rel_path = target.split("#", 1)[0]
            if not rel_path:
                continue
            resolved = (md.parent / rel_path).resolve()
            if not resolved.exists():
                broken.append(f"  {md}:{lineno}: broken relative link `{raw_target}`")

if broken:
    print("FAIL: broken relative Markdown links detected:", file=sys.stderr)
    for b in broken:
        print(b, file=sys.stderr)
    sys.exit(1)

print(f"PASS: verified all relative Markdown links across {len(md_files)} public Markdown files.")
PY

echo "==> [4/5] Validating Cargo.toml package metadata (repository, documentation, exclude)..."
python3 - <<'PY' || fail=1
import re
import sys
from pathlib import Path

def parse_cargo_package_section(text: str) -> dict:
    """Parse `[package]` metadata using Python 3.11+ `tomllib`, `tomli`, or a
    zero-dependency stdlib fallback for Python 3.8-3.10 environments."""
    try:
        import tomllib  # type: ignore[import-not-found]
        return tomllib.loads(text).get("package", {}) or {}
    except ModuleNotFoundError:
        try:
            import tomli as tomllib  # type: ignore[import-not-found]
            return tomllib.loads(text).get("package", {}) or {}
        except ModuleNotFoundError:
            pass

    def strip_comment(line: str) -> str:
        in_str = False
        esc = False
        for idx, ch in enumerate(line):
            if esc:
                esc = False
                continue
            if ch == "\\" and in_str:
                esc = True
                continue
            if ch == '"':
                in_str = not in_str
            elif ch == "#" and not in_str:
                return line[:idx]
        return line

    pkg = {}
    in_pkg = False
    collecting_array_key = None
    array_buf = []

    for raw_line in text.splitlines():
        line = strip_comment(raw_line).strip()
        if not line:
            continue
        if collecting_array_key is not None:
            array_buf.append(line)
            if "]" in line:
                joined = " ".join(array_buf)
                pkg[collecting_array_key] = re.findall(r'"([^"]*)"', joined)
                collecting_array_key = None
                array_buf = []
            continue
        if line.startswith("["):
            in_pkg = (line == "[package]")
            continue
        if not in_pkg or "=" not in line:
            continue
        key, val = [part.strip() for part in line.split("=", 1)]
        if val.startswith("["):
            if "]" in val:
                pkg[key] = re.findall(r'"([^"]*)"', val)
            else:
                collecting_array_key = key
                array_buf = [val]
        elif val.startswith('"') and val.endswith('"') and len(val) >= 2:
            pkg[key] = val[1:-1]

    return pkg

required_excludes = {
    "doc/design/",
    "doc/bug_fix/",
    "doc/operations/",
    "scripts/",
    ".github/",
    ".agents/",
    ".claude/",
}
root_extra_excludes = {
    "AGENTS.md",
    "CLAUDE.md",
    "fuzz/",
    "deny.toml",
}

manifests = [Path("Cargo.toml")]
if Path("raf-macros/Cargo.toml").is_file():
    manifests.append(Path("raf-macros/Cargo.toml"))
if Path("crates").is_dir():
    manifests.extend(sorted(Path("crates").glob("*/Cargo.toml")))

errors = []
for manifest in manifests:
    pkg = parse_cargo_package_section(manifest.read_text(encoding="utf-8"))
    if not pkg:
        errors.append(f"  {manifest}: missing [package] section")
        continue

    repo = pkg.get("repository", "")
    if not isinstance(repo, str) or not repo.startswith("https://"):
        errors.append(
            f"  {manifest}: [package].repository must be set to an https:// URL so crates.io resolves relative README links"
        )

    docs_url = pkg.get("documentation", "")
    if not isinstance(docs_url, str) or not docs_url.startswith("https://"):
        errors.append(
            f"  {manifest}: [package].documentation must be set to an https:// URL"
        )

    actual_raw = pkg.get("exclude", [])
    normalized_dirs = {item.rstrip("/") + "/" for item in actual_raw}
    actual_exact = set(actual_raw)
    missing = sorted(req for req in required_excludes if req not in normalized_dirs)
    if manifest == Path("Cargo.toml"):
        for extra in sorted(root_extra_excludes):
            if extra.endswith("/"):
                if extra not in normalized_dirs:
                    missing.append(extra)
            elif extra not in actual_exact:
                missing.append(extra)
    if missing:
        errors.append(
            f"  {manifest}: [package].exclude is missing required entries: {', '.join(missing)}"
        )

if errors:
    print("FAIL: Cargo.toml [package] metadata audit failed:", file=sys.stderr)
    for e in errors:
        print(e, file=sys.stderr)
    sys.exit(1)

print(
    f"PASS: all {len(manifests)} workspace Cargo.toml manifests declare repository, documentation, and internal directory excludes."
)
PY

echo "==> [5/5] Checking workspace for residual internal directories before public release..."
INTERNAL_PATHS=(
  "doc/Glm"
  "doc/Kimi"
  "doc/BugFix"
  "doc/RustActorFrameworkDesign"
  "doc/HandOff.md"
  "doc/bug_fix"
  "doc/design"
  "doc/operations"
  ".agents"
  ".claude"
  "AGENTS.md"
  "CLAUDE.md"
)

present_internals=()
for p in "${INTERNAL_PATHS[@]}"; do
  if [[ -e "$p" ]]; then
    present_internals+=("$p")
  fi
done

if [[ "${#present_internals[@]}" -gt 0 ]]; then
  printf "${RED}FAIL: Internal development/handoff paths are present in the public package workspace:${RESET}\n"
  for p in "${present_internals[@]}"; do
    printf "  - %s\n" "$p"
  done
  fail=1
fi

printf "\n${GREEN}Release verification: inspect the public Git file list and the packaged file list for every crate.${RESET}\n"
printf "${GREEN}Run 'cargo package --workspace --list' and inspect every generated .crate archive before publishing.${RESET}\n\n"

if [[ "$fail" -ne 0 ]]; then
  printf "${RED}FAIL: prepare_release_check.sh detected release blocker(s). Please fix the errors above.${RESET}\n" >&2
  exit 1
fi

printf "${GREEN}PASS: All automated line-ending, public documentation, link, and Cargo metadata checks passed.${RESET}\n"
