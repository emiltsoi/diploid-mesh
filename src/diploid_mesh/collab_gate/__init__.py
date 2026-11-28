"""Collaboration-gate evidence tooling."""

from diploid_mesh.collab_gate.canon import (
    artifact_binding_errors,
    artifact_digest_binding,
    binding_equal,
    canonical_json_bytes,
    canonical_json_line,
    compute_digest,
    file_digest_binding,
    file_digest_path_errors,
    sha256_file,
    sha256_hex,
    sha256_manifest_v1,
)
from diploid_mesh.collab_gate.fold import evaluate_gate, lint_lanes
from diploid_mesh.collab_gate.lane import (
    append_event,
    init_surface,
    seat_policy_from_seats,
    verify_backup,
)
from diploid_mesh.collab_gate.schema import (
    DEFAULT_SEAT_POLICY,
    SeatPolicy,
    validate_event,
    validate_event_structural,
)

__all__ = [
    "DEFAULT_SEAT_POLICY",
    "SeatPolicy",
    "append_event",
    "artifact_binding_errors",
    "artifact_digest_binding",
    "binding_equal",
    "canonical_json_bytes",
    "canonical_json_line",
    "compute_digest",
    "evaluate_gate",
    "file_digest_binding",
    "file_digest_path_errors",
    "init_surface",
    "lint_lanes",
    "seat_policy_from_seats",
    "sha256_file",
    "sha256_hex",
    "sha256_manifest_v1",
    "validate_event",
    "validate_event_structural",
    "verify_backup",
]
