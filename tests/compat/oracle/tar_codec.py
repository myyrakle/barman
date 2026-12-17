"""Oracle helper for compression tests, using barman's own code paths.

  tar_codec.py read <ext> <file>   list tar members (name size sha256) reading
                                   through barman's DecompressingStreamingIO
  tar_codec.py writegz <file>      write a fixed tar with tarfile mode "w|gz"
                                   (what CloudTarUploader does for .gz)
  tar_codec.py wal-zst <in> <out>  barman.clients.cloud_compression.compress zstd
  tar_codec.py wal-unzst <in> <out> decompress_to_file zstd
"""
import hashlib
import io
import sys
import tarfile

from barman.clients import cloud_compression
from barman.cloud import DecompressingStreamingIO

MEMBERS = [("a.txt", b"hello\n" * 1000), ("dir/b.bin", bytes(range(256)) * 400)]


def read(ext, path):
    comp = cloud_compression.get_compressor(ext) if ext else None
    with open(path, "rb") as f:
        fileobj = DecompressingStreamingIO(f, comp) if comp else f
        with tarfile.open(fileobj=fileobj, mode="r|") as tar:
            for m in tar:
                data = tar.extractfile(m).read()
                print(m.name, len(data), hashlib.sha256(data).hexdigest())


def writegz(path):
    mode = cloud_compression.get_streaming_tar_mode("w", "gz")
    assert mode == "w|gz"
    with open(path, "wb") as f, tarfile.open(fileobj=f, mode=mode, bufsize=64 << 10) as tar:
        for name, data in MEMBERS:
            ti = tarfile.TarInfo(name)
            ti.size = len(data)
            tar.addfile(ti, io.BytesIO(data))


def main(argv):
    cmd = argv[1]
    if cmd == "read":
        read(argv[2], argv[3])
    elif cmd == "writegz":
        writegz(argv[2])
    elif cmd == "wal-zst":
        with open(argv[2], "rb") as f, open(argv[3], "wb") as o:
            o.write(cloud_compression.compress(f, "zstd", None).read())
    elif cmd == "wal-ungz":
        with open(argv[2], "rb") as f, open(argv[3], "wb") as o:
            cloud_compression.decompress_to_file(f, o, "gzip")
    elif cmd == "wal-unzst":
        with open(argv[2], "rb") as f, open(argv[3], "wb") as o:
            cloud_compression.decompress_to_file(f, o, "zstd")
    else:
        sys.exit("bad cmd")


main(sys.argv)
