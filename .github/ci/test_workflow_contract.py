"""Guard the upstream required check and exact-release workflow contract."""
import re
import unittest
from pathlib import Path

WORKFLOWS = Path(__file__).resolve().parents[1] / "workflows"


class WorkflowContractTest(unittest.TestCase):
    def test_required_build_context_is_unprivileged_pr_job(self):
        ci = (WORKFLOWS / "ci.yml").read_text()
        build = ci.split("\n  build:\n", 1)[1].split("\n  publish-develop:", 1)[0]
        self.assertRegex(build, r"(?m)^    name: build$")
        self.assertIn("if: github.event_name == 'pull_request'", build)
        self.assertIn("push: false", build)
        self.assertNotIn("environment:", build)
        self.assertNotIn("secrets.", build)
        self.assertNotIn("docker/login-action", build)

    def test_pr_artifacts_have_no_publication_or_write_authority(self):
        content = (WORKFLOWS / "ci-publish.yml").read_text()
        self.assertIn("ref: ${{ github.workflow_sha }}", content)
        self.assertIn("matchArtifact", content)
        self.assertIn("--max-filesize", content)
        self.assertIn("sha256sum -c", content)
        self.assertIn("validate-oci-layout.py --zip", content)
        for forbidden in ("environment:", "packages: write", "contents: write",
                          "pull-requests: write", "id-token: write", "docker/login-action",
                          "download-artifact@", "imagetools create", "secrets."):
            self.assertNotIn(forbidden, content)

    def test_candidate_workflows_use_disposable_runners_and_no_persisted_credentials(self):
        for path in WORKFLOWS.glob("*.yml"):
            with self.subTest(workflow=path.name):
                content = path.read_text()
                self.assertNotIn("pull_request_target:", content)
                self.assertNotIn("id-token: write", content)
                self.assertEqual(set(re.findall(r"(?m)^\s*runs-on: (.+)$", content)), {"ubuntu-latest"})
                self.assertEqual(content.count("uses: actions/checkout@"),
                                 content.count("persist-credentials: false"))
                self.assertEqual(content.count("uses: actions/setup-go@"), content.count("cache: false"))

    def test_protected_publication_and_bounded_artifact_parsing(self):
        ci = (WORKFLOWS / "ci.yml").read_text()
        release = (WORKFLOWS / "release.yml").read_text()
        promote = (WORKFLOWS / "promote-release.yml").read_text()
        artifact = (WORKFLOWS / "ci-publish.yml").read_text()
        self.assertIn("if-no-files-found: error", ci)
        self.assertIn("github.ref_protected", ci.split("\n  publish-develop:", 1)[1])
        self.assertNotIn("deployment: false", ci)
        self.assertEqual(release.count("github.ref_protected"), 3)
        self.assertIn("--draft --prerelease", release)
        self.assertIn(".immutable", release)
        self.assertEqual(promote.count("github.ref_protected"), 2)
        self.assertIn("needs: validate", promote)
        validation = promote.split("\n  update-latest:", 1)[0]
        self.assertNotIn("environment:", validation)
        self.assertNotIn("docker/login-action", validation)
        self.assertIn("sha256sum -c", validation)
        self.assertIn("--max-filesize", validation)
        self.assertIn(".immutable == true", validation)
        self.assertIn("imagetools inspect --format", promote)
        self.assertIn("ulimit -v 524288", artifact)
        self.assertIn("timeout 240s python3", artifact)

    def test_every_release_gate_runs_for_develop_and_integration(self):
        release = (WORKFLOWS / "release.yml").read_text()
        gates = re.search(r"for workflow in ([^;]+); do", release).group(1).split()
        self.assertEqual(set(gates), {
            "forward-port-validation.yml",
            "forward-port-kind.yml",
            "forward-port-cilium.yml",
            "tls-bootstrap-kind.yml",
            "forward-port-compatibility.yml",
        })
        self.assertIn('head_sha="$GITHUB_SHA"', release)
        self.assertIn('.conclusion == "success"', release)
        for gate in gates:
            with self.subTest(gate=gate):
                content = (WORKFLOWS / gate).read_text()
                trigger = content.split("\non:\n", 1)[1].split("\npermissions:", 1)[0]
                self.assertRegex(trigger, r"(?m)^      - develop$")
                self.assertRegex(trigger, r"(?m)^      - integration/1\.3\.1$")
                self.assertIn("workflow_dispatch:", trigger)

    def test_both_version_aliases_checked_before_publish_and_release(self):
        release = (WORKFLOWS / "release.yml").read_text()
        self.assertEqual(release.count('for candidate in "$VERSION" "v$VERSION"; do'), 2)
        self.assertEqual(release.count("matching-refs/tags/$candidate"), 2)


if __name__ == "__main__":
    unittest.main()
