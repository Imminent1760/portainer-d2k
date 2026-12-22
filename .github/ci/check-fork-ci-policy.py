"""Fail if fork workflows regain PR publication or persistent-runner authority."""
from pathlib import Path
import re

workflows = Path(__file__).resolve().parents[1] / "workflows"
for path in workflows.glob("*.yml"):
    source = path.read_text()
    assert set(re.findall(r"(?m)^\s*runs-on: (.+)$", source)) == {"ubuntu-latest"}, path
    assert "pull_request_target:" not in source and "id-token: write" not in source, path
    assert source.count("uses: actions/checkout@") == source.count("persist-credentials: false"), path
    assert source.count("uses: actions/setup-go@") == source.count("cache: false"), path

for name in ("ci.yml", "ci-publish.yml", "validate.yml", "publish-ghcr.yml"):
    source = (workflows / name).read_text()
    for forbidden in ("secrets.", "packages: write", "contents: write", "pull-requests: write",
                      "docker/login-action", "push: true", "imagetools create"):
        assert forbidden not in source, (name, forbidden)

for name in ("release.yml", "promote-release.yml"):
    source = (workflows / name).read_text()
    assert "github.repository == 'portainer/d2k'" in source, name
    assert "github.repository_id == '1195591945'" in source, name
    assert "vars.D2K_UPSTREAM_PUBLISH_ENABLED == 'true'" in source, name

publisher = (workflows / "ci-publish.yml").read_text()
assert "matchArtifact" in publisher and "--max-filesize" in publisher
assert "sha256sum -c" in publisher and "validate-oci-layout.py --zip" in publisher
assert "download-artifact@" not in publisher and "environment:" not in publisher
assert "ref: ${{ github.workflow_sha }}" in publisher
assert "ulimit -v 524288" in publisher and "timeout 240s python3" in publisher
release = (workflows / "release.yml").read_text()
promote = (workflows / "promote-release.yml").read_text()
assert release.count("github.ref_protected") == 3
assert "--draft --prerelease" in release and ".immutable" in release
assert promote.count("github.ref_protected") == 2
assert "needs: validate" in promote and ".immutable == true" in promote
validation = promote.split("\n  update-latest:", 1)[0]
assert "environment:" not in validation and "docker/login-action" not in validation
assert "sha256sum -c" in validation and "--max-filesize" in validation
assert "imagetools inspect --format" in promote
print("Fork CI policy checks passed")
