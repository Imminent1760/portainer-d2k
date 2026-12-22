"""Validate bounded, untrusted OCI bytes without publication or execution."""
import hashlib
import json
from pathlib import Path
import re
import shutil
import stat
import sys
import tarfile
import tempfile
import zipfile

MAX_ARCHIVE = 1 << 30
MAX_ZIP = MAX_ARCHIVE + (1 << 20)
MAX_MEMBERS = 4096
MAX_JSON = 16 << 20
BLOB = re.compile(r"blobs/sha256/([0-9a-f]{64})\Z")
TAG = re.compile(r"pr-[1-9][0-9]*\Z")
DIRECTORIES = {".", "blobs", "blobs/sha256"}


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def invalid_constant(value):
    raise ValueError("nonstandard JSON constant: " + value)


def validate(archive, destination, tag):
    if not TAG.fullmatch(tag):
        raise ValueError("invalid PR tag")
    if archive.is_symlink() or not archive.is_file() or archive.stat().st_size > MAX_ARCHIVE:
        raise ValueError("invalid or oversized archive")
    destination.mkdir()
    sizes = {}
    directories = set()
    total = 0
    with tarfile.open(archive, "r:") as source:
        for count, member in enumerate(source, 1):
            if count > MAX_MEMBERS:
                raise ValueError("too many archive members")
            name = member.name.removeprefix("./").rstrip("/") or "."
            if member.isdir() and name in DIRECTORIES:
                if name in directories or member.size != 0:
                    raise ValueError("duplicate or invalid archive directory")
                directories.add(name)
                continue
            blob = BLOB.fullmatch(name)
            if (not (blob or name in {"index.json", "oci-layout"})
                    or member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE) or member.issparse()):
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
            value = json.load(data, object_pairs_hook=unique_object, parse_constant=invalid_constant)
        if not isinstance(value, dict):
            raise ValueError("invalid OCI document")
        return value

    def blob_path(descriptor):
        if not isinstance(descriptor, dict):
            raise ValueError("invalid OCI descriptor")
        digest = descriptor.get("digest", "")
        if (not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
                or descriptor.get("urls") or "data" in descriptor
                or type(descriptor.get("size")) is not int or descriptor["size"] < 0):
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
        if "subject" in value:
            blob_path(value["subject"])
        if "manifests" in value:
            if ("config" in value or "layers" in value or
                    not isinstance(value["manifests"], list) or not value["manifests"]):
                raise ValueError("invalid nested manifest list")
            for child in value["manifests"]:
                manifest(child, depth + 1)
        else:
            document(blob_path(value.get("config")))
            if not isinstance(value.get("layers"), list):
                raise ValueError("invalid layer list")
            for layer in value["layers"]:
                blob_path(layer)
        checked.add(name)

    if document("oci-layout").get("imageLayoutVersion") != "1.0.0":
        raise ValueError("unsupported OCI layout")
    index = document("index.json")
    if index.get("schemaVersion") != 2:
        raise ValueError("unsupported OCI index schema")
    refs = index.get("manifests")
    if not isinstance(refs, list) or len(refs) != 1 or not isinstance(refs[0], dict):
        raise ValueError("invalid OCI index reference")
    annotations = refs[0].get("annotations")
    if not isinstance(annotations, dict) or annotations.get("org.opencontainers.image.ref.name") != tag:
        raise ValueError("OCI reference does not match trusted PR number")
    manifest(refs[0])


def validate_zip(archive, destination, tag):
    if archive.is_symlink() or not archive.is_file() or archive.stat().st_size > MAX_ZIP:
        raise ValueError("invalid or oversized artifact ZIP")
    with zipfile.ZipFile(archive) as outer:
        entries = outer.infolist()
        if len(entries) != 1:
            raise ValueError("artifact ZIP must contain exactly one member")
        member = entries[0]
        mode = stat.S_IFMT(member.external_attr >> 16)
        if (member.filename != "image.tar" or member.is_dir() or
                mode not in (0, stat.S_IFREG) or member.flag_bits & 1 or
                member.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED) or
                not 0 < member.file_size <= MAX_ARCHIVE):
            raise ValueError("unexpected artifact ZIP member")
        with tempfile.TemporaryDirectory(dir=destination.parent) as directory:
            inner = Path(directory) / "image.tar"
            with outer.open(member) as source, inner.open("xb") as output:
                remaining = member.file_size
                while remaining:
                    chunk = source.read(min(1 << 20, remaining))
                    if not chunk:
                        raise ValueError("truncated ZIP member")
                    output.write(chunk)
                    remaining -= len(chunk)
                if source.read(1):
                    raise ValueError("oversized ZIP member")
            validate(inner, destination, tag)


if __name__ == "__main__":
    args = sys.argv[1:]
    zipped = bool(args and args[0] == "--zip")
    if zipped:
        args = args[1:]
    if len(args) != 3:
        raise SystemExit("usage: validate-oci-layout.py [--zip] ARCHIVE DESTINATION PR_TAG")
    (validate_zip if zipped else validate)(Path(args[0]), Path(args[1]), args[2])
