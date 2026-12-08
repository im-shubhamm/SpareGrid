"""Built-in SpareGrid tasks. Workers advertise only workloads they can execute."""
import base64
import hashlib
import re
import stat
import tarfile
import subprocess
from uuid import uuid4
from importlib.util import find_spec
from io import BytesIO
import zlib
from zipfile import BadZipFile, ZipFile

KINDS = ("checksum", "compress", "thumbnail", "c-build", "c-project")
COMPILER_IMAGE = "sparegrid-c-compiler:local"
IMAGE_LIMITS = {"JPEG": 64_000_000, "PNG": 24_000_000, "WEBP": 24_000_000}
THUMBNAIL_SIZE = (512, 512)


class InvalidInput(Exception):
    """The input is invalid and retrying on another worker cannot fix it."""


def available_kinds(*, allow_c_build=False):
    kinds = ["checksum", "compress"]
    if find_spec("PIL") is not None:
        kinds.append("thumbnail")
    if allow_c_build:
        kinds.extend(("c-build", "c-project"))
    return kinds


def compiler_ready():
    try:
        return subprocess.run(
            ["docker", "image", "inspect", COMPILER_IMAGE],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5,
        ).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def project_archive(source):
    limit = 512 * 1024
    if len(source) > limit:
        raise InvalidInput("Project ZIP exceeds 512 KiB.")
    payload = BytesIO()
    try:
        with ZipFile(BytesIO(source)) as project, tarfile.open(fileobj=payload, mode="w") as output:
            files = project.infolist()
            if not 1 <= len(files) <= 64:
                raise InvalidInput("Include between 1 and 64 ZIP entries.")
            seen = set()
            source_count = total = 0
            for entry in files:
                name = entry.filename.rstrip("/")
                if (len(name) > 180 or any(
                    not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", part)
                    for part in name.split("/")
                )):
                    raise InvalidInput("Use relative paths with letters, digits, underscores, dots, or hyphens.")
                if stat.S_IFMT(entry.external_attr >> 16) not in (0, stat.S_IFREG, stat.S_IFDIR):
                    raise InvalidInput("The project ZIP cannot contain links or special files.")
                if entry.is_dir():
                    continue
                if name in seen or not name.endswith((".c", ".h")):
                    raise InvalidInput("Include unique .c and .h files only.")
                seen.add(name)
                total += entry.file_size
                if total > limit:
                    raise InvalidInput("Unpacked project sources exceed 512 KiB.")
                source_count += name.endswith(".c")
                with project.open(entry) as member:
                    data = member.read(entry.file_size + 1)
                if len(data) != entry.file_size:
                    raise InvalidInput("ZIP member size does not match its metadata.")
                item = tarfile.TarInfo(name)
                item.mode = 0o444
                item.size = len(data)
                output.addfile(item, BytesIO(data))
            if not source_count:
                raise InvalidInput("The project must contain at least one .c file.")
    except (BadZipFile, RuntimeError, NotImplementedError, OSError, ValueError) as error:
        raise InvalidInput("Expected a readable, unencrypted ZIP of C source and headers.") from error
    return payload.getvalue()


def compile_c(source, *, project=False):
    if not project and (not source or len(source) > 128 * 1024):
        raise InvalidInput("Submit a single C source file of at most 128 KiB.")
    name = "sparegrid-compile-" + uuid4().hex
    try:
        result = subprocess.run(
            ["docker", "run", "--rm", "--interactive", "--name", name, "--pull", "never",
             "--network", "none", "--read-only", "--cap-drop", "ALL",
             "--security-opt", "no-new-privileges", "--pids-limit", "32",
             "--memory", "256m", "--memory-swap", "256m", "--cpus", "1",
             "--tmpfs", "/work:rw,noexec,nosuid,nodev,size=16m,mode=1777",
             "--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=16m,mode=1777",
             COMPILER_IMAGE, "project" if project else "single"],
            input=source, capture_output=True, timeout=12,
        )
    except subprocess.TimeoutExpired as error:
        try:
            subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=3)
        except (OSError, subprocess.TimeoutExpired):
            pass
        raise InvalidInput("Compilation exceeded the worker time limit.") from error
    except OSError as error:
        raise InvalidInput("Docker is unavailable on the selected worker.") from error
    if result.returncode:
        detail = result.stderr.decode(errors="replace").strip()[:1024]
        raise InvalidInput(detail or "Compilation failed within the worker limits.")
    if not result.stdout.startswith(b"\x7fELF"):
        raise InvalidInput("Compiler did not produce a Linux executable.")
    return base64.b64encode(result.stdout).decode()


def thumbnail(source):
    from PIL import Image, ImageOps, UnidentifiedImageError

    try:
        with Image.open(BytesIO(source), formats=("JPEG", "PNG", "WEBP")) as image:
            limit = IMAGE_LIMITS[image.format]
            if image.width * image.height > limit:
                raise InvalidInput(f"{image.format} exceeds {limit // 1_000_000} megapixels.")
            if getattr(image, "is_animated", False):
                raise InvalidInput("Animated images are not supported.")
            if image.format == "JPEG":
                image.draft("RGB", THUMBNAIL_SIZE)
            image.thumbnail(THUMBNAIL_SIZE)
            oriented = ImageOps.exif_transpose(image)
            transparent = "A" in oriented.getbands() or "transparency" in oriented.info
            oriented = oriented.convert("RGBA" if transparent else "RGB")
            result = BytesIO()
            oriented.save(result, format="PNG")
    except (UnidentifiedImageError, Image.DecompressionBombError, OSError, ValueError) as error:
        raise InvalidInput("Expected a readable JPEG, PNG, or WebP image.") from error
    return base64.b64encode(result.getvalue()).decode()


def execute(kind, source):
    if kind == "checksum":
        return hashlib.sha256(source).hexdigest()
    if kind == "compress":
        return base64.b64encode(zlib.compress(source)).decode()
    if kind == "thumbnail":
        return thumbnail(source)
    if kind == "c-build":
        return compile_c(source)
    if kind == "c-project":
        return compile_c(project_archive(source), project=True)
    raise InvalidInput("Unsupported task type.")
