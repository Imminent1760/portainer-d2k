"""Validate a bounded, untrusted OCI archive before a privileged push."""
import hashlib
import json
from pathlib import Path
import re
import shutil
import sys
import tarfile

MAX_ARCHIVE = 1 << 30
MAX_MEMBERS = 4096
MAX_JSON = 16 << 20
BLOB = re.compile(r"blobs/sha256/([0-9a-f]{64})\Z")
TAG = re.compile(r"pr-[1-9][0-9]*\Z")
DIRECTORIES = {".", "blobs", "blobs/sha256"}


def validate(archive, destination, tag):
    if not TAG.fullmatch(tag):
        raise ValueError("invalid PR tag")
    if archive.is_symlink() or not archive.is_file() or archive.stat().st_size > MAX_ARCHIVE:
        raise ValueError("invalid or oversized archive")
    destination.mkdir()
    sizes = {}
    total = 0
    with tarfile.open(archive, "r:") as source:
        for count, member in enumerate(source, 1):
            if count > MAX_MEMBERS:
                raise ValueError("too many archive members")
            name = member.name.removeprefix("./").rstrip("/") or "."
            if member.isdir() and name in DIRECTORIES:
                continue
            blob = BLOB.fullmatch(name)
            if not (blob or name in {"index.json", "oci-layout"}) or not member.isfile() or member.issparse():
                raise ValueError("unexpected archive member")
            if name in sizes or member.size < 0:
                raise ValueError("duplicate or invalid archive member")
            total += member.size
            if total > MAX_ARCHIVE or (not blob and member.size > MAX_JSON):
                raise ValueError("archive size limit exceeded")
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            with source.extractfile(member) as data, target.open("xb") as output:
                shutil.copyfileobj(data, output)
            if target.stat().st_size != member.size:
                raise ValueError("truncated archive member")
            if blob:
                with target.open("rb") as data:
                    if hashlib.file_digest(data, "sha256").hexdigest() != blob[1]:
                        raise ValueError("blob digest mismatch")
            sizes[name] = member.size

    def document(name):
        if name not in sizes or sizes[name] > MAX_JSON:
            raise ValueError("missing or oversized OCI document")
        with (destination / name).open("rb") as data:
            value = json.load(data)
        if not isinstance(value, dict):
            raise ValueError("invalid OCI document")
        return value

    def blob_path(descriptor):
        digest = descriptor.get("digest", "")
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest) or descriptor.get("urls"):
            raise ValueError("invalid or remote OCI descriptor")
        name = "blobs/" + digest.replace(":", "/", 1)
        if name not in sizes or sizes[name] != descriptor.get("size"):
            raise ValueError("missing blob or incorrect descriptor size")
        return name

    checked = set()

    def manifest(descriptor, depth=0):
        if depth > 16:
            raise ValueError("OCI index nesting limit exceeded")
        name = blob_path(descriptor)
        if name in checked:
            return
        value = document(name)
        if value.get("schemaVersion") != 2:
            raise ValueError("unsupported manifest schema")
        if "manifests" in value:
            for child in value["manifests"]:
                manifest(child, depth + 1)
        else:
            blob_path(value["config"])
            for layer in value["layers"]:
                blob_path(layer)
        checked.add(name)

    if document("oci-layout").get("imageLayoutVersion") != "1.0.0":
        raise ValueError("unsupported OCI layout")
    index = document("index.json")
    if index.get("schemaVersion") != 2:
        raise ValueError("unsupported OCI index schema")
    refs = index["manifests"]
    if len(refs) != 1 or refs[0].get("annotations", {}).get("org.opencontainers.image.ref.name") != tag:
        raise ValueError("OCI reference does not match trusted PR number")
    manifest(refs[0])


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit("usage: validate-oci-layout.py ARCHIVE DESTINATION PR_TAG")
    validate(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
