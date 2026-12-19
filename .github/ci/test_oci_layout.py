import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("validator", Path(__file__).with_name("validate-oci-layout.py"))
validator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(validator)


def layout(tag="pr-7"):
    files = {"oci-layout": b'{"imageLayoutVersion":"1.0.0"}'}

    def blob(value):
        data = json.dumps(value).encode()
        digest = hashlib.sha256(data).hexdigest()
        files["blobs/sha256/" + digest] = data
        return {"digest": "sha256:" + digest, "size": len(data)}

    config = blob({"architecture": "amd64", "os": "linux"})
    manifest = blob({"schemaVersion": 2, "config": config, "layers": []})
    manifest["annotations"] = {"org.opencontainers.image.ref.name": tag}
    files["index.json"] = json.dumps({"schemaVersion": 2, "manifests": [manifest]}).encode()
    return files


class TestOCIValidation(unittest.TestCase):
    def verify(self, files, extra=None, tag="pr-7"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "image.tar"
            with tarfile.open(archive, "w") as output:
                for name, data in files.items():
                    member = tarfile.TarInfo(name)
                    member.size = len(data)
                    output.addfile(member, io.BytesIO(data))
                if extra:
                    output.addfile(extra)
            validator.validate(archive, root / "oci", tag)

    def test_valid(self):
        self.verify(layout())

    def test_wrong_pr(self):
        with self.assertRaises(ValueError):
            self.verify(layout("pr-8"))

    def test_path_traversal(self):
        with self.assertRaises(ValueError):
            self.verify(layout(), tarfile.TarInfo("../outside"))

    def test_symlink(self):
        member = tarfile.TarInfo("blobs/sha256/" + "0" * 64)
        member.type = tarfile.SYMTYPE
        member.linkname = "/etc/passwd"
        with self.assertRaises(ValueError):
            self.verify(layout(), member)

    def test_digest_mismatch(self):
        files = layout()
        blob = next(name for name in files if name.startswith("blobs/"))
        files[blob] += b"x"
        with self.assertRaises(ValueError):
            self.verify(files)

    def test_missing_blob(self):
        files = layout()
        del files[next(name for name in files if name.startswith("blobs/"))]
        with self.assertRaises(ValueError):
            self.verify(files)


if __name__ == "__main__":
    unittest.main()
