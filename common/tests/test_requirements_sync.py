"""pyproject.toml dependency groups are the source of truth for dependencies.

The per-service requirements files (used to build service images and venvs)
must list exactly the same requirements as their group, following `-r`
includes. Add a row to GROUP_FILES when a service gets its own group.
"""

import re
import tomllib
from pathlib import Path

import pytest

from common.config import REPO_ROOT

GROUP_FILES = {
    "common": "common/requirements.txt",
    "pipelines": "pipelines/requirements.txt",
    "dev": "requirements-dev.txt",
}


def _norm(requirement: str) -> str:
    """'Google_Auth >= 2.35' -> 'google-auth>=2.35' (PEP 503 name, no spaces)."""
    requirement = requirement.replace(" ", "")
    match = re.match(r"([A-Za-z0-9._-]+)(.*)", requirement)
    name, rest = match.groups()
    return re.sub(r"[-_.]+", "-", name).lower() + rest


def group_requirements(groups: dict, name: str) -> set[str]:
    result: set[str] = set()
    for item in groups[name]:
        if isinstance(item, dict):
            result |= group_requirements(groups, item["include-group"])
        else:
            result.add(_norm(item))
    return result


def file_requirements(path: Path) -> set[str]:
    result: set[str] = set()
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("-r"):
            result |= file_requirements(path.parent / line[2:].strip())
        else:
            result.add(_norm(line))
    return result


@pytest.fixture(scope="module")
def groups() -> dict:
    with open(REPO_ROOT / "pyproject.toml", "rb") as f:
        return tomllib.load(f)["dependency-groups"]


@pytest.mark.parametrize("group,path", sorted(GROUP_FILES.items()))
def test_requirements_file_matches_group(groups, group, path):
    expected = group_requirements(groups, group)
    actual = file_requirements(REPO_ROOT / path)
    assert actual == expected, (
        f"{path} disagrees with [dependency-groups].{group} in pyproject.toml\n"
        f"  only in pyproject: {sorted(expected - actual)}\n"
        f"  only in {path}: {sorted(actual - expected)}"
    )


def test_every_group_has_a_file(groups):
    assert set(groups) == set(GROUP_FILES)


def test_helpers_follow_includes(tmp_path):
    (tmp_path / "base.txt").write_text("Python_Dotenv >= 1.0  # comment\n", encoding="utf-8")
    (tmp_path / "svc.txt").write_text("# header\n-r base.txt\nrequests>=2.32\n", encoding="utf-8")
    assert file_requirements(tmp_path / "svc.txt") == {"python-dotenv>=1.0", "requests>=2.32"}

    groups = {"a": ["Foo.Bar>=1"], "b": [{"include-group": "a"}, "baz"]}
    assert group_requirements(groups, "b") == {"foo-bar>=1", "baz"}
