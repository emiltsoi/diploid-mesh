"""Canonical serialization and artifact-binding primitives for collab-gate."""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any

SCHEMA = "collab-gate/1"
ANCHOR_SCHEMA = "collab-gate-anchor/1"
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
DIGEST_PROFILES = {"sha256-file-bytes", "sha256-manifest-v1"}
BINDING_KINDS = {"git-range", "file-digest", "artifact-digest", "plan-ref"}


def canonical_json_bytes(value: Any) -> bytes:
    """Return the canonical payload bytes defined by collab-gate v0."""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def canonical_json_line(value: Any) -> bytes:
    """Return canonical payload bytes plus the JSONL line terminator."""
    return canonical_json_bytes(value) + b"\n"


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def binding_equal(left: dict[str, Any], right: dict[str, Any]) -> bool:
    """Artifact-binding equality is exact canonical tuple equality."""
    return canonical_json_bytes(left) == canonical_json_bytes(right)


def _nonempty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_hex_40(value: Any) -> bool:
    return isinstance(value, str) and bool(re.fullmatch(r"[0-9a-f]{40}", value))


def _has_surrogate(value: str) -> bool:
    return any(0xD800 <= ord(char) <= 0xDFFF for char in value)


def file_digest_path_errors(path_value: Any, *, check_realpath: bool = True) -> list[str]:
    """Validate the v0 canonical stored form for a file-digest path."""
    errors: list[str] = []
    if not isinstance(path_value, str) or not path_value:
        return ["file-digest path must be a non-empty absolute POSIX path string"]
    if not path_value.startswith("/"):
        errors.append("file-digest path must be absolute")
    if "\\" in path_value:
        errors.append("file-digest path must use POSIX separators")
    parts = [part for part in path_value.split("/") if part]
    if any(part in {".", ".."} for part in parts):
        errors.append("file-digest path must not contain dot components")
    if len(path_value) > 1 and path_value.endswith("/"):
        errors.append("file-digest path must not have a trailing slash")
    if _has_surrogate(path_value):
        errors.append("file-digest path must be valid UTF-8 without surrogate escapes")
    if check_realpath and not errors:
        try:
            resolved = os.path.realpath(path_value)
        except OSError as exc:
            errors.append(f"file-digest path cannot be canonicalized: {exc}")
        else:
            if resolved != path_value:
                errors.append("file-digest path must equal its realpath resolution")
    return errors


def artifact_binding_errors(
    binding: Any,
    *,
    check_file_realpath: bool = True,
) -> list[str]:
    """Return validation errors for one discriminated artifact binding."""
    if not isinstance(binding, dict):
        return ["artifact_binding must be an object"]
    kind = binding.get("kind")
    if not isinstance(kind, str) or kind not in BINDING_KINDS:
        return [f"artifact_binding kind must be one of {sorted(BINDING_KINDS)}"]

    required: dict[str, tuple[str, ...]] = {
        "git-range": ("kind", "repo", "base_sha", "head_sha"),
        "file-digest": ("kind", "path", "sha256"),
        "artifact-digest": ("kind", "artifact_ref", "digest_profile", "sha256"),
        "plan-ref": ("kind", "system", "plan_id", "revision"),
    }
    expected = set(required[kind])
    missing = expected - binding.keys()
    unknown = binding.keys() - expected
    errors: list[str] = []
    if missing:
        errors.append(f"artifact_binding missing fields: {sorted(missing)}")
    if unknown:
        errors.append(f"artifact_binding has unknown fields: {sorted(unknown)}")

    if kind == "git-range":
        if not _nonempty_str(binding.get("repo")):
            errors.append("git-range repo must be a non-empty string")
        for field in ("base_sha", "head_sha"):
            if not _is_hex_40(binding.get(field)):
                errors.append(f"git-range {field} must be lowercase 40-hex sha")
    elif kind == "file-digest":
        errors.extend(
            file_digest_path_errors(binding.get("path"), check_realpath=check_file_realpath)
        )
        if not SHA256_RE.fullmatch(str(binding.get("sha256", ""))):
            errors.append("file-digest sha256 must be lowercase sha256 hex")
    elif kind == "artifact-digest":
        if not _nonempty_str(binding.get("artifact_ref")):
            errors.append("artifact-digest artifact_ref must be a non-empty string")
        digest_profile = binding.get("digest_profile")
        if not isinstance(digest_profile, str) or digest_profile not in DIGEST_PROFILES:
            errors.append(
                f"artifact-digest digest_profile must be one of {sorted(DIGEST_PROFILES)}"
            )
        if not SHA256_RE.fullmatch(str(binding.get("sha256", ""))):
            errors.append("artifact-digest sha256 must be lowercase sha256 hex")
    elif kind == "plan-ref":
        for field in ("system", "plan_id", "revision"):
            if not _nonempty_str(binding.get(field)):
                errors.append(f"plan-ref {field} must be a non-empty string")
    return errors


def _iter_regular_files(root: Path) -> list[Path]:
    """Enumerate regular files while rejecting unsupported manifest entries."""
    result: list[Path] = []

    def scan(directory: Path) -> None:
        with os.scandir(directory) as entries:
            for entry in entries:
                entry_path = Path(entry.path)
                if entry.is_symlink():
                    raise ValueError(f"sha256-manifest-v1 does not support symlinks: {entry_path}")
                if entry.is_dir(follow_symlinks=False):
                    scan(entry_path)
                elif entry.is_file(follow_symlinks=False):
                    result.append(entry_path)
                else:
                    raise ValueError(
                        f"sha256-manifest-v1 supports regular files only: {entry_path}"
                    )

    scan(root)
    return result


def sha256_manifest_v1(root: str | Path) -> str:
    """Compute the frozen sha256-manifest-v1 digest for a directory tree."""
    root_path = Path(root)
    if not root_path.is_dir():
        raise ValueError("sha256-manifest-v1 root must be a directory")
    lines: list[bytes] = []
    for path in _iter_regular_files(root_path):
        relative = path.relative_to(root_path).as_posix()
        if _has_surrogate(relative) or "\n" in relative or "\r" in relative:
            raise ValueError(f"sha256-manifest-v1 path is not canonical UTF-8: {relative!r}")
        try:
            relative.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError(f"sha256-manifest-v1 path is not valid UTF-8: {relative!r}") from exc
        line = f"{sha256_file(path)}  {relative}\n".encode()
        lines.append(line)
    return sha256_hex(b"".join(sorted(lines)))


def canonical_posix_path(path: str | Path) -> str:
    """Canonicalize user-supplied file input to the stored realpath spelling."""
    return os.path.realpath(os.fspath(path))


def file_digest_binding(path: str | Path) -> dict[str, str]:
    """Construct a canonical file-digest binding for an existing regular file."""
    canonical = canonical_posix_path(path)
    file_path = Path(canonical)
    if not file_path.is_file():
        raise ValueError(f"file-digest target must be an existing regular file: {canonical}")
    return {"kind": "file-digest", "path": canonical, "sha256": sha256_file(file_path)}


def artifact_digest_binding(artifact_ref: str, path: str | Path, profile: str) -> dict[str, str]:
    """Construct a canonical artifact-digest binding using a v0 digest profile."""
    return {
        "kind": "artifact-digest",
        "artifact_ref": artifact_ref,
        "digest_profile": profile,
        "sha256": compute_digest(path, profile),
    }


def compute_digest(path: str | Path, profile: str) -> str:
    """Compute a supported v0 artifact digest."""
    if profile == "sha256-file-bytes":
        file_path = Path(path)
        if not file_path.is_file():
            raise ValueError("sha256-file-bytes target must be a regular file")
        return sha256_file(file_path)
    if profile == "sha256-manifest-v1":
        return sha256_manifest_v1(path)
    raise ValueError(f"unknown digest profile: {profile}")
