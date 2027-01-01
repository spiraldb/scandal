"""Run with python3 remote_smoke.py /path/to/libibscan.so (S3 enabled)."""
import ctypes as c
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import sys
from tempfile import TemporaryFile
from threading import Thread
from urllib.parse import unquote


class Failure(BaseHTTPRequestHandler):
    def do_GET(self):
        path = unquote(self.path)
        self.server.seen.append((path, self.headers.get("Range")))
        if "missing" in path or "busy" in path:
            self.send_error(404 if "missing" in path else 503)
            return
        content_range = {
            "wrong": "bytes 1-4096/4097",
            "unknown": "bytes 0-4095/*",
            "short": "bytes 0-4095/4096",
            "valid": "bytes 0-4095/4096",
        }[path.split("/")[-1].split()[0]]
        length = 4095 if "short" in path else 4096
        self.send_response(206)
        self.send_header("Content-Range", content_range)
        self.send_header("Content-Length", str(length))
        self.end_headers()
        self.wfile.write(bytes(length))


def check(lib, server):
    session = lib.ibsc_session(0)
    assert session
    try:
        for case in ("missing", "busy", "wrong", "unknown", "short", "valid"):
            server.seen = []
            path = f"/bench/{case} 10%.parquet"
            uri = ("s3:/" + path).encode()
            handle = lib.ibsc_open(session, uri, len(uri))
            try:
                assert server.seen == [(path, "bytes=-65535")], server.seen
                if case == "valid":
                    assert handle
                    # The dummy object fails decoding without a second GET.
                    assert lib.ibsc_field(handle, 0, c.create_string_buffer(256), 256) == -1
                    assert len(server.seen) == 1, server.seen
                else:
                    assert not handle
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
