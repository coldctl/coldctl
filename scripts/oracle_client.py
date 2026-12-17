"""Fetch the pinned Oracle Instant Client Basic Light and extract the files the Oracle
connector loads, unmodified, with Oracle's license. Never uploads or publishes.

Oracle Free Distribution, Hosting, and Use Terms: redistribution of unmodified
programs is allowed with the license included and without extra fees."""
import argparse
import hashlib
import io
from pathlib import Path
import urllib.request
import zipfile

VERSION = "23.26.4.0.0"
BASE = "https://download.oracle.com/otn_software"
CLIENTS = {
    "x86_64-unknown-linux-gnu": {
        "url": f"{BASE}/linux/instantclient/2326400/instantclient-basiclite-linux.x64-{VERSION}.zip",
        "sha256": "d049e593bba0041feb15c14ea894e2f1a437377462b99d9bdb6b7ab30b2dd660",
        # The connector links libclntsh.so to libclntsh.so.23.1 at start; packages hold no links.
        "files": {
            "libclntsh.so.23.1": "libclntsh.so.23.1",
            "libclntshcore.so.23.1": "libclntshcore.so.23.1",
            "libnnz.so": "libnnz.so",
            "libociicus.so": "libociicus.so",
            "legacy.so": "legacy.so",
        },
    },
    "x86_64-pc-windows-msvc": {
        "url": f"{BASE}/nt/instantclient/2326400/instantclient-basiclite-windows.x64-{VERSION}.zip",
        "sha256": "7586c02a2926f619a0b16a9ae32e85bb3605798aa177155b065fffb48a1ee0b8",
        "files": {
            "oci.dll": "oci.dll",
            "oraociicus.dll": "oraociicus.dll",
            "orannz.dll": "orannz.dll",
        },
    },
}
DOCUMENTS = {"BASIC_LITE_LICENSE": "BASIC_LITE_LICENSE", "BASIC_LITE_README": "BASIC_LITE_README"}


def extract(target: str, out: Path, archive: bytes) -> list[Path]:
    spec = CLIENTS[target]
    if hashlib.sha256(archive).hexdigest() != spec["sha256"]:
        raise SystemExit("Instant Client archive checksum mismatch")
    out.mkdir(parents=True, exist_ok=False)
    wanted = dict(spec["files"], **DOCUMENTS)
    written = []
    with zipfile.ZipFile(io.BytesIO(archive)) as z:
        members = {Path(m).name: m for m in z.namelist() if m.startswith("instantclient_23_26/") and not m.endswith("/")}
        for source, name in sorted(wanted.items()):
            if source not in members:
                raise SystemExit("Instant Client archive lacks " + source)
            info = z.getinfo(members[source])
            # A zip symlink stores the link target as its content; require real files.
            if (info.external_attr >> 16) & 0o170000 == 0o120000:
                raise SystemExit("Instant Client file is a link: " + source)
            path = out / name
            path.write_bytes(z.read(info))
            written.append(path)
    return written


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--target", choices=sorted(CLIENTS), required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--archive", type=Path, help="Use an already downloaded zip instead of fetching")
    args = parser.parse_args()
    if args.archive:
        data = args.archive.read_bytes()
    else:
        request = urllib.request.Request(CLIENTS[args.target]["url"], headers={"User-Agent": "coldctl-release"})
        with urllib.request.urlopen(request, timeout=300) as response:
            data = response.read()
    for path in extract(args.target, args.out, data):
        print(path.name)


if __name__ == "__main__":
    main()
