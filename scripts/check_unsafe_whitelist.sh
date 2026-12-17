#!/usr/bin/env bash
# Audit script enforcing RAF's strict unsafe whitelist and `// SAFETY:`
# documentation contract (AGENTS.md §2.2, engineering/11-performance-unsafe-and-asm-policy.md).
#
# Uses a Rust-aware tokenizer + brace/item-scoped `#[cfg(test)]` tracker (`V02-M21`)
# so comments, strings, multiline `unsafe` forms, `#[expect(unsafe_code)]`,
# `unsafe extern`, `#[unsafe(...)]`, and mid-file `#[cfg(test)]` items are all
# audited accurately without blind spots.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

WHITELIST=(
  "src/runtime/control_block.rs"
  "src/mailbox/queue_backend.rs"
  "src/actor/context.rs"
  "src/actor/recipient.rs"
  "src/codec/wire_buf.rs"
  "src/lockfree/free_list.rs"
  "src/lockfree/spsc_ring.rs"
  "src/lockfree/mpmc_ring.rs"
  "src/lockfree/sharded_mpsc.rs"
  "src/lockfree/sharded_mpmc.rs"
)

fail=0

# 1. Verify crate-root safety attributes
if ! grep -q '^#!\[deny(unsafe_code)\]' src/lib.rs; then
  echo "FAIL: src/lib.rs must declare #![deny(unsafe_code)]" >&2
  fail=1
fi
if ! grep -q '^#!\[forbid(unsafe_code)\]' raf-macros/src/lib.rs; then
  echo "FAIL: raf-macros/src/lib.rs must declare #![forbid(unsafe_code)]" >&2
  fail=1
fi
for companion_root in crates/*/src/lib.rs crates/*/src/main.rs; do
  if [[ -f "$companion_root" ]] && ! grep -q '^#!\[forbid(unsafe_code)\]' "$companion_root"; then
    echo "FAIL: $companion_root must declare #![forbid(unsafe_code)]" >&2
    fail=1
  fi
done

# 2 & 3. Token-level Rust audit across all source files under src/, raf-macros/src/, crates/
python3 - "${WHITELIST[@]}" <<'PY' || fail=1
import os
import re
import sys
from pathlib import Path

whitelist = set(sys.argv[1:])

# Rust lexer producing ("IDENT"|"PUNCT"|"COMMENT"|"STRING"|"OTHER", text, start_line, end_line)
def tokenize_rust(src: str):
    tokens = []
    n = len(src)
    i = 0
    line = 1

    while i < n:
        ch = src[i]

        # Whitespace
        if ch in " \t\r\n":
            if ch == "\n":
                line += 1
            i += 1
            continue

        # Line comment
        if ch == "/" and i + 1 < n and src[i + 1] == "/":
            start_line = line
            j = i + 2
            while j < n and src[j] != "\n":
                j += 1
            tokens.append(("COMMENT", src[i:j], start_line, line))
            i = j
            continue

        # Nested block comment
        if ch == "/" and i + 1 < n and src[i + 1] == "*":
            start_line = line
            depth = 1
            j = i + 2
            while j < n and depth > 0:
                if src[j] == "\n":
                    line += 1
                    j += 1
                elif src[j] == "/" and j + 1 < n and src[j + 1] == "*":
                    depth += 1
                    j += 2
                elif src[j] == "*" and j + 1 < n and src[j + 1] == "/":
                    depth -= 1
                    j += 2
                else:
                    j += 1
            tokens.append(("COMMENT", src[i:j], start_line, line))
            i = j
            continue

        # Raw / byte-raw / c-raw string literals: r#"..."#, br#"..."#, cr#"..."#
        raw_prefix = 0
        if ch == "r" and i + 1 < n and src[i + 1] in '#"':
            raw_prefix = 1
        elif ch in "bc" and i + 2 < n and src[i + 1] == "r" and src[i + 2] in '#"':
            raw_prefix = 2
        if raw_prefix:
            start_line = line
            j = i + raw_prefix
            hashes = 0
            while j < n and src[j] == "#":
                hashes += 1
                j += 1
            if j < n and src[j] == '"':
                j += 1
                end_seq = '"' + ("#" * hashes)
                while j < n:
                    if src.startswith(end_seq, j):
                        j += len(end_seq)
                        break
                    if src[j] == "\n":
                        line += 1
                    j += 1
                tokens.append(("STRING", src[i:j], start_line, line))
                i = j
                continue

        # Normal / byte / c string literal
        str_prefix = 0
        if ch == '"':
            str_prefix = 0
        elif ch in "bc" and i + 1 < n and src[i + 1] == '"':
            str_prefix = 1
        else:
            str_prefix = -1
        if str_prefix >= 0:
            start_line = line
            j = i + str_prefix + 1
            while j < n:
                c = src[j]
                if c == "\\":
                    if j + 1 < n and src[j + 1] == "\n":
                        line += 1
                    j += 2
                    continue
                if c == '"':
                    j += 1
                    break
                if c == "\n":
                    line += 1
                j += 1
            tokens.append(("STRING", src[i:j], start_line, line))
            i = j
            continue

        # Byte char literal b'...'
        if ch == "b" and i + 1 < n and src[i + 1] == "'":
            start_line = line
            j = i + 2
            while j < n:
                if src[j] == "\\":
                    j += 2
                    continue
                if src[j] == "'":
                    j += 1
                    break
                if src[j] == "\n":
                    line += 1
                j += 1
            tokens.append(("STRING", src[i:j], start_line, line))
            i = j
            continue

        # Char literal vs lifetime ('a / 'static vs 'x' / '\'' / '\\')
        if ch == "'":
            start_line = line
            # Char literal if escape (`'\...'`) or single char followed by `'`
            if i + 1 < n and src[i + 1] == "\\":
                # Always advance past `\` AND the immediately escaped character
                # so `'\''` and `'\\'` do not desync the lexer (`R2-BUG-18`).
                j = i + 3 if i + 2 < n else n
                if i + 2 < n and src[i + 2] == "\n":
                    line += 1
                while j < n and src[j] != "'":
                    if src[j] == "\n":
                        line += 1
                        break
                    j += 1
                if j < n and src[j] == "'":
                    j += 1
                tokens.append(("STRING", src[i:j], start_line, line))
                i = j
                continue
            elif i + 2 < n and src[i + 2] == "'" and src[i + 1] != "\n":
                tokens.append(("STRING", src[i : i + 3], start_line, line))
                i += 3
                continue
            else:
                # Lifetime token
                j = i + 1
                while j < n and (src[j].isalnum() or src[j] == "_"):
                    j += 1
                tokens.append(("OTHER", src[i:j], start_line, line))
                i = j
                continue

        # Identifiers (including raw `r#ident`)
        if ch == "r" and i + 2 < n and src[i + 1] == "#" and (src[i + 2].isalpha() or src[i + 2] == "_"):
            start_line = line
            j = i + 3
            while j < n and (src[j].isalnum() or src[j] == "_"):
                j += 1
            tokens.append(("IDENT", src[i:j], start_line, line))
            i = j
            continue
        if ch.isalpha() or ch == "_":
            start_line = line
            j = i + 1
            while j < n and (src[j].isalnum() or src[j] == "_"):
                j += 1
            tokens.append(("IDENT", src[i:j], start_line, line))
            i = j
            continue

        # Punctuation
        tokens.append(("PUNCT", ch, line, line))
        i += 1

    return tokens


def find_matching_bracket(code_tokens, open_idx, open_ch, close_ch):
    depth = 0
    for k in range(open_idx, len(code_tokens)):
        t = code_tokens[k][1]
        if t == open_ch:
            depth += 1
        elif t == close_ch:
            depth -= 1
            if depth == 0:
                return k
    return len(code_tokens) - 1


def split_top_level_commas(tokens):
    """Splits a token slice by top-level `,` (depth 0 across `()`, `[]`, `{}`)."""
    parts = []
    cur = []
    p = b = c = 0
    for tok in tokens:
        t = tok[1]
        if t == "(":
            p += 1
        elif t == ")":
            p = max(0, p - 1)
        elif t == "[":
            b += 1
        elif t == "]":
            b = max(0, b - 1)
        elif t == "{":
            c += 1
        elif t == "}":
            c = max(0, c - 1)
        elif t == "," and p == 0 and b == 0 and c == 0:
            if cur:
                parts.append(cur)
                cur = []
            continue
        cur.append(tok)
    if cur:
        parts.append(cur)
    return parts


def cfg_pred_requires_test(pred_tokens) -> bool:
    """Strict recursive boolean evaluator returning True ONLY when `cfg(pred)`
    logically requires `test` to be enabled (`R2-BUG-18`).

    - `test` -> True
    - `all(p1, p2, ...)` -> True iff ANY child requires `test`
    - `any(p1, p2, ...)` -> True iff non-empty AND ALL children require `test`
    - `not(...)` -> False
    - any other predicate (`unix`, `feature = ...`, etc.) -> False
    """
    if not pred_tokens:
        return False
    if len(pred_tokens) == 1:
        return pred_tokens[0][0] == "IDENT" and pred_tokens[0][1] == "test"
    head = pred_tokens[0][1]
    if (
        pred_tokens[0][0] == "IDENT"
        and len(pred_tokens) >= 3
        and pred_tokens[1][1] == "("
        and find_matching_bracket(pred_tokens, 1, "(", ")") == len(pred_tokens) - 1
    ):
        args = split_top_level_commas(pred_tokens[2:-1])
        if head == "all":
            return any(cfg_pred_requires_test(arg) for arg in args)
        if head == "any":
            return bool(args) and all(cfg_pred_requires_test(arg) for arg in args)
        if head == "not":
            return False
    return False


def is_cfg_test_attr(attr_tokens) -> bool:
    # `attr_tokens` are the code tokens inside `[...]` of `#[...]`
    if (
        len(attr_tokens) < 4
        or attr_tokens[0][0] != "IDENT"
        or attr_tokens[0][1] != "cfg"
        or attr_tokens[1][1] != "("
    ):
        return False
    close_p = find_matching_bracket(attr_tokens, 1, "(", ")")
    if close_p != len(attr_tokens) - 1:
        return False
    return cfg_pred_requires_test(attr_tokens[2:close_p])


def unwrap_cfg_attr_inners(attr_tokens):
    """Recursively unwraps `cfg_attr(pred, inner1, inner2, ...)` into its
    effective inner attribute token lists so `#[cfg_attr(all(), allow(unsafe_code))]`
    and `#[cfg_attr(all(), unsafe(no_mangle))]` cannot bypass auditing (`R2-BUG-18`)."""
    if (
        len(attr_tokens) >= 4
        and attr_tokens[0][0] == "IDENT"
        and attr_tokens[0][1] == "cfg_attr"
        and attr_tokens[1][1] == "("
    ):
        close_p = find_matching_bracket(attr_tokens, 1, "(", ")")
        if close_p == len(attr_tokens) - 1:
            parts = split_top_level_commas(attr_tokens[2:close_p])
            # First part is predicate; remaining parts are inner attributes.
            out = []
            for inner in parts[1:]:
                out.extend(unwrap_cfg_attr_inners(inner))
            return out
    return [attr_tokens]


def is_unsafe_code_lint_attr(attr_tokens) -> bool:
    # Matches allow/expect(... unsafe_code ...), including inside `cfg_attr(...)`
    for inner in unwrap_cfg_attr_inners(attr_tokens):
        if inner and inner[0][0] == "IDENT" and inner[0][1] in ("allow", "expect"):
            if any(t[0] == "IDENT" and t[1] == "unsafe_code" for t in inner):
                return True
    return False


def is_unsafe_attribute(attr_tokens) -> bool:
    # Rust 2024 `#[unsafe(no_mangle)]`, `#[unsafe(link_section = ...)]`, including inside `cfg_attr(...)`
    for inner in unwrap_cfg_attr_inners(attr_tokens):
        if inner and inner[0][0] == "IDENT" and inner[0][1] == "unsafe":
            return True
    return False


def compute_cfg_test_mask(code_tokens):
    """Returns a boolean list marking code tokens belonging to a #[cfg(test)] item."""
    n = len(code_tokens)
    in_test = [False] * n
    i = 0
    while i < n:
        # Outer attribute `#[...]` (not inner `#![...]`)
        if (
            code_tokens[i][1] == "#"
            and i + 1 < n
            and code_tokens[i + 1][1] == "["
        ):
            close_b = find_matching_bracket(code_tokens, i + 1, "[", "]")
            attr_inner = code_tokens[i + 2 : close_b]
            if is_cfg_test_attr(attr_inner):
                # Skip any consecutive outer attributes on the same item
                j = close_b + 1
                while j + 1 < n and code_tokens[j][1] == "#" and code_tokens[j + 1][1] == "[":
                    j = find_matching_bracket(code_tokens, j + 1, "[", "]") + 1
                # Walk forward until this single item terminates at top-level `;`, `{...}`,
                # `,` (struct field / match arm / array element), or an unmatched enclosing
                # `}` / `)` / `]` (`R2-BUG-18`).
                start_item = i
                k = j
                paren_depth = 0
                bracket_depth = 0
                while k < n:
                    tk = code_tokens[k][1]
                    if tk == "(":
                        paren_depth += 1
                    elif tk == ")":
                        if paren_depth == 0:
                            break
                        paren_depth -= 1
                    elif tk == "[":
                        bracket_depth += 1
                    elif tk == "]":
                        if bracket_depth == 0:
                            break
                        bracket_depth -= 1
                    elif paren_depth == 0 and bracket_depth == 0:
                        if tk == "{":
                            end_brace = find_matching_bracket(code_tokens, k, "{", "}")
                            k = end_brace + 1
                            break
                        elif tk in (";", ","):
                            k += 1
                            break
                        elif tk == "}":
                            break
                    k += 1
                for m in range(start_item, min(k, n)):
                    in_test[m] = True
                i = k
                continue
            i = close_b + 1
            continue
        i += 1
    return in_test


def has_preceding_safety_comment(all_tokens, target_all_idx, allow_doc_safety: bool) -> bool:
    """Checks for a `SAFETY:` (or `/// # Safety` for `unsafe fn`/`trait`) comment
    immediately preceding the unsafe construct (walking back across comments,
    outer attributes, and statement/expression header tokens without crossing a
    top-level `;`, `{`, or `}` boundary on the same or earlier line, while
    ignoring `;` inside `[T; N]` array type brackets, `R2-BUG-18`)."""
    target_line = all_tokens[target_all_idx][2]
    k = target_all_idx - 1
    seen_code_lines_before = 0
    last_code_line = target_line
    bracket_depth = 0
    while k >= 0:
        kind, text, sline, eline = all_tokens[k]
        if kind == "COMMENT":
            if "SAFETY:" in text:
                return True
            if allow_doc_safety and "# Safety" in text:
                return True
            k -= 1
            continue
        if text == "]":
            bracket_depth += 1
        elif text == "[":
            bracket_depth = max(0, bracket_depth - 1)
        elif bracket_depth == 0 and text in (";", "{", "}"):
            # Stop on ANY top-level statement/block boundary — including on the
            # same line (`unsafe { a(); }; unsafe { b(); }`)!
            break
        if sline < last_code_line:
            seen_code_lines_before += 1
            last_code_line = sline
            # Allow walking across a small multi-line expression/signature header
            # (e.g., `let x =\n    unsafe {` or `#[inline]\n pub unsafe fn`),
            # up to 6 code lines above.
            if seen_code_lines_before > 6:
                break
        k -= 1
    return False


source_files = []
for root_dir in ("src", "raf-macros/src", "crates"):
    if not os.path.isdir(root_dir):
        continue
    for p in sorted(Path(root_dir).rglob("*.rs")):
        source_files.append(str(p))

unauthorized_errors = []
safety_doc_errors = []
audited_unsafe_count = 0

for rel in source_files:
    src = Path(rel).read_text(encoding="utf-8")
    all_tokens = tokenize_rust(src)
    # Build index map between code_tokens (non-comment) and all_tokens
    code_tokens = []
    code_to_all = []
    for idx, tok in enumerate(all_tokens):
        if tok[0] != "COMMENT":
            code_tokens.append(tok)
            code_to_all.append(idx)

    in_test = compute_cfg_test_mask(code_tokens)
    is_wl = rel in whitelist

    i = 0
    nc = len(code_tokens)
    while i < nc:
        kind, text, sline, _ = code_tokens[i]

        # Check attributes: #[allow/expect(unsafe_code)] and #[unsafe(...)]
        if text == "#" and i + 1 < nc:
            b_idx = i + 2 if (code_tokens[i + 1][1] == "!" and i + 2 < nc and code_tokens[i + 2][1] == "[") else (i + 1 if code_tokens[i + 1][1] == "[" else -1)
            if b_idx != -1:
                close_b = find_matching_bracket(code_tokens, b_idx, "[", "]")
                attr_inner = code_tokens[b_idx + 1 : close_b]
                if not is_wl and is_unsafe_code_lint_attr(attr_inner):
                    unauthorized_errors.append(
                        f"{rel}:{sline}: unauthorized `allow/expect(unsafe_code)` outside whitelist"
                    )
                if is_unsafe_attribute(attr_inner):
                    if not is_wl:
                        unauthorized_errors.append(
                            f"{rel}:{sline}: unauthorized `#[unsafe(...)]` outside whitelist"
                        )
                    elif not in_test[i]:
                        audited_unsafe_count += 1
                        if not has_preceding_safety_comment(all_tokens, code_to_all[i], False):
                            safety_doc_errors.append(
                                f"{rel}:{sline}: missing `// SAFETY:` before `#[unsafe(...)]`"
                            )
                i = close_b + 1
                continue

        # Check `unsafe` keyword in all Rust forms:
        # `unsafe {`, `unsafe fn`, `unsafe impl`, `unsafe trait`, `unsafe extern`,
        # `unsafe move {` (hypothetical), etc.
        if kind == "IDENT" and text == "unsafe":
            next_tok = code_tokens[i + 1][1] if i + 1 < nc else ""
            # Ignore `unsafe` when used as an ABI/path? No, `unsafe` is a strict keyword in Rust!
            # Only skip `extern ...`? No, `unsafe extern` IS unsafe in Rust 2024.
            # Skip `fn` pointer types like `unsafe fn(...)`? Those still require `allow(unsafe_code)`?
            # Actually `unsafe fn(...)` types are safe in Rust unless called inside `unsafe {`,
            # whereas `unsafe {`, `unsafe fn <name>`, `unsafe impl`, `unsafe trait`, `unsafe extern`,
            # `unsafe async fn`, `unsafe const fn` are actual unsafe declarations/blocks.
            is_fn_ptr_type = (
                next_tok == "fn"
                and i + 2 < nc
                and code_tokens[i + 2][1] == "("
            )
            if not is_fn_ptr_type:
                if not is_wl:
                    unauthorized_errors.append(
                        f"{rel}:{sline}: unauthorized `unsafe {next_tok}` outside whitelist"
                    )
                elif not in_test[i]:
                    audited_unsafe_count += 1
                    allow_doc_safety = next_tok in ("fn", "trait", "const", "async")
                    if not has_preceding_safety_comment(
                        all_tokens, code_to_all[i], allow_doc_safety
                    ):
                        safety_doc_errors.append(
                            f"{rel}:{sline}: missing `// SAFETY:` before `unsafe {next_tok}`"
                        )
        i += 1

if unauthorized_errors:
    print("FAIL: unauthorized unsafe code outside the audited whitelist:", file=sys.stderr)
    for err in unauthorized_errors:
        print("  " + err, file=sys.stderr)
    sys.exit(1)

if safety_doc_errors:
    print("FAIL: missing // SAFETY: comments in whitelisted unsafe modules:", file=sys.stderr)
    for err in safety_doc_errors:
        print("  " + err, file=sys.stderr)
    sys.exit(1)

print(
    f"PASS: unsafe whitelist audit clean ({audited_unsafe_count} production unsafe sites across "
    f"{len(whitelist)} whitelisted files verified with // SAFETY:, 0 unauthorized sites across "
    f"{len(source_files)} source files)."
)
PY

if [[ "$fail" -ne 0 ]]; then
  exit 1
fi
