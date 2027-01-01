"""Run with python3 remote_smoke.py /path/to/libibscan.so (S3 enabled)."""
import ctypes as c
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import sys
from tempfile import TemporaryFile
from threading import Thread
from urllib.parse import unquote


class Failure(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.server.seen.append(("HEAD", unquote(self.path)))
        self.send_response(404 if "missing" in self.path else 200)
        self.send_header("Content-Length", "4096")
        self.end_headers()

    def do_GET(self):
        self.server.seen.append(("GET", self.headers.get("Range")))
        if "busy" in self.path:
            self.send_error(503)
            return
        self.send_response(206)
        self.send_header("Content-Range", "bytes 1-4096/4097")
        self.send_header("Content-Length", "4096")
        self.end_headers()
        self.wfile.write(bytes(4096))


def check(lib, server):
    session = lib.ibsc_session(0)
    assert session
    try:
        for case in ("missing", "busy", "wrong"):
            server.seen = []
            path = f"/bench/{case} 10%.parquet"
            uri = ("s3:/" + path).encode()
            handle = lib.ibsc_open(session, uri, len(uri))
            try:
                assert server.seen == [("HEAD", path)], server.seen
                if case == "missing":
                    assert not handle
                    continue
                assert handle
                assert lib.ibsc_field(handle, 0, c.create_string_buffer(256), 256) == -1
                assert ("GET", "bytes=0-4095") in server.seen, server.seen
            finally:
                if handle:
                    lib.ibsc_close(handle)
    finally:
        lib.ibsc_free(session)


if __name__ == "__main__":
    lib = c.CDLL(sys.argv[1])
    ptr = c.c_void_p
    lib.ibsc_session.argtypes = [c.c_size_t]
    lib.ibsc_session.restype = ptr
    lib.ibsc_open.argtypes = [ptr, c.c_char_p, c.c_size_t]
    lib.ibsc_open.restype = ptr
    lib.ibsc_field.argtypes = [ptr, c.c_uint64, ptr, c.c_size_t]
    for fn in (lib.ibsc_free, lib.ibsc_close):
        fn.argtypes = [ptr]
        fn.restype = None
    with ThreadingHTTPServer(("127.0.0.1", 0), Failure) as server:
        os.environ["SCANDAL_S3_ENDPOINT"] = f"http://127.0.0.1:{server.server_port}"
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            # Verify the transport rejected the response before a decoder
            # could report a generic file error for the dummy payload.
            with TemporaryFile() as errors:
                saved = os.dup(2)
                try:
                    os.dup2(errors.fileno(), 2)
                    check(lib, server)
                finally:
                    os.dup2(saved, 2)
                    os.close(saved)
                errors.seek(0)
                log = errors.read()
                for status in (b"HTTP 404", b"HTTP 503", b"HTTP 206, invalid range response"):
                    assert status in log, log
        finally:
            server.shutdown()
