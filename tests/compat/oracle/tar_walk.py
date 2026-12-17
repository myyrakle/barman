"""Oracle helper for tar tests, using barman's own code paths.

  tar_walk.py walk <src> <out.tar> <exclude.json> [<include.json>]
      CloudUploadController.upload_directory(src, exclude, include) into a
      local TarFileIgnoringTruncate (what the data.tar upload contains)
  tar_walk.py read <file.tar>
      read with tarfile.open(mode="r|"); one JSON line per member
"""
import hashlib
import json
import sys
import tarfile

from barman.cloud import CloudUploadController, TarFileIgnoringTruncate


def walk(src, out, exclude_path, include_path=None):
    exclude = json.load(open(exclude_path))
    include = json.load(open(include_path)) if include_path else None
    tar = TarFileIgnoringTruncate(out, mode="w")
    ctl = CloudUploadController.__new__(CloudUploadController)
    ctl._get_tar = lambda name: tar
    ctl._build_dest_name = lambda name, count=0: name
    ctl.upload_directory("test", src, "data", exclude=exclude, include=include)
    tar.close()


def read(path):
    with open(path, "rb") as f, tarfile.open(fileobj=f, mode="r|") as tar:
        for m in tar:
            data = b""
            if m.isreg():
                data = tar.extractfile(m).read()
            print(
                json.dumps(
                    {
                        "name": m.name.encode("utf-8", "surrogateescape").hex(),
                        "type": m.type.decode(),
                        "size": m.size,
                        "len": len(data),
                        "mode": m.mode,
                        "uid": m.uid,
                        "gid": m.gid,
                        "mtime": int(m.mtime),
                        "linkname": m.linkname.encode("utf-8", "surrogateescape").hex(),
                        "sha256": hashlib.sha256(data).hexdigest(),
                    }
                )
            )


if __name__ == "__main__":
    cmd = sys.argv[1]
    if cmd == "walk":
        walk(*sys.argv[2:])
    elif cmd == "read":
        read(sys.argv[2])
    else:
        sys.exit("unknown command %s" % cmd)
