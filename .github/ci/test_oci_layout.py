import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest import mock
import zipfile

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

    def test_hardlink_and_special_file(self):
        for kind in (tarfile.LNKTYPE, tarfile.FIFOTYPE, tarfile.CHRTYPE):
            with self.subTest(kind=kind):
                member = tarfile.TarInfo("blobs/sha256/" + "0" * 64)
                member.type = kind
                member.linkname = "index.json"
                with self.assertRaises(ValueError):
                    self.verify(layout(), member)

    def test_duplicate_member(self):
        with self.assertRaises(ValueError):
            self.verify(layout(), tarfile.TarInfo("index.json"))

    def test_member_limit(self):
        with mock.patch.object(validator, "MAX_MEMBERS", 2):
            with self.assertRaises(ValueError):
                self.verify(layout())

    def test_remote_descriptor(self):
        files = layout()
        index = json.loads(files["index.json"])
        index["manifests"][0]["urls"] = ["https://example.invalid/blob"]
        files["index.json"] = json.dumps(index).encode()
        with self.assertRaises(ValueError):
            self.verify(files)

    def test_malformed_descriptor(self):
        files = layout()
        index = json.loads(files["index.json"])
        index["manifests"][0]["size"] = True
        files["index.json"] = json.dumps(index).encode()
        with self.assertRaises(ValueError):
            self.verify(files)

    def verify_zip(self, names=("image.tar",), symlink=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "artifact.zip"
            inner = io.BytesIO()
            with tarfile.open(fileobj=inner, mode="w") as tar:
                for name, data in layout().items():
                    member = tarfile.TarInfo(name)
                    member.size = len(data)
                    tar.addfile(member, io.BytesIO(data))
            with zipfile.ZipFile(archive, "w") as output:
                for name in names:
                    info = zipfile.ZipInfo(name)
                    if symlink:
                        info.create_system = 3
                        info.external_attr = 0o120777 << 16
                    output.writestr(info, inner.getvalue())
            validator.validate_zip(archive, root / "oci", "pr-7")

    def test_valid_zip(self):
        self.verify_zip()

    def test_zip_paths_extra_members_and_symlink(self):
        for names in (("../image.tar",), ("/image.tar",), ("image.tar", "extra"), ()):
            with self.subTest(names=names), self.assertRaises(ValueError):
                self.verify_zip(names)
        with self.assertRaises(ValueError):
            self.verify_zip(symlink=True)

    def test_oversized_zip_member(self):
        with mock.patch.object(validator, "MAX_ARCHIVE", 100):
            with self.assertRaises(ValueError):
                self.verify_zip()

    def test_ambiguous_json(self):
        for payload in (
            b'{"schemaVersion":2,"schemaVersion":2,"manifests":[]}',
            b'{"schemaVersion":NaN,"manifests":[]}',
        ):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                files = layout()
                files["index.json"] = payload
                self.verify(files)

    def test_contiguous_and_sparse_files(self):
        for kind in (tarfile.CONTTYPE, tarfile.GNUTYPE_SPARSE):
            with self.subTest(kind=kind):
                member = tarfile.TarInfo("blobs/sha256/" + "0" * 64)
                member.type = kind
                with self.assertRaises((ValueError, tarfile.TarError)):
                    self.verify(layout(), member)

    def test_nested_descriptor_validation(self):
        for document in (
            {"schemaVersion": 2, "manifests": []},
            {"schemaVersion": 2, "manifests": [], "layers": []},
            {"schemaVersion": 2, "manifests": "not a list"},
            {"schemaVersion": 2, "manifests": [{}]},
            {"schemaVersion": 2, "config": {}, "layers": []},
        ):
            with self.subTest(document=document), self.assertRaises(ValueError):
                files = layout()
                data = json.dumps(document).encode()
                digest = hashlib.sha256(data).hexdigest()
                files["blobs/sha256/" + digest] = data
                files["index.json"] = json.dumps({
                    "schemaVersion": 2,
                    "manifests": [{"digest": "sha256:" + digest, "size": len(data),
                                   "annotations": {"org.opencontainers.image.ref.name": "pr-7"}}],
                }).encode()
                self.verify(files)

    def test_embedded_descriptor_data(self):
        files = layout()
        index = json.loads(files["index.json"])
        index["manifests"][0]["data"] = "eA=="
        files["index.json"] = json.dumps(index).encode()
        with self.assertRaises(ValueError):
            self.verify(files)

    def test_invalid_configuration_document(self):
        files = layout()
        config = b"not JSON"
        config_digest = hashlib.sha256(config).hexdigest()
        files["blobs/sha256/" + config_digest] = config
        manifest = json.dumps({"schemaVersion": 2, "config": {
            "digest": "sha256:" + config_digest, "size": len(config)}, "layers": []}).encode()
        digest = hashlib.sha256(manifest).hexdigest()
        files["blobs/sha256/" + digest] = manifest
        files["index.json"] = json.dumps({
            "schemaVersion": 2,
            "manifests": [{"digest": "sha256:" + digest, "size": len(manifest),
                           "annotations": {"org.opencontainers.image.ref.name": "pr-7"}}],
        }).encode()
        with self.assertRaises(ValueError):
            self.verify(files)

    def test_missing_blob(self):
        files = layout()
        del files[next(name for name in files if name.startswith("blobs/"))]
        with self.assertRaises(ValueError):
            self.verify(files)


if __name__ == "__main__":
    unittest.main()
