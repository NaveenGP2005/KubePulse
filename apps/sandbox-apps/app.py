import os
import sys
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PORT = int(os.getenv("PORT", "8080"))
_retained_buffers = []


class SandboxHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/alloc":
            qs = parse_qs(parsed.query)
            mb = int(qs.get("mb", ["80"])[0])
            print(f"ERROR: Memory allocation spike {mb}MiB", file=sys.stderr, flush=True)
            self.send_response(202)
            self.end_headers()
            self.wfile.write(f"Allocating {mb}MiB\n".encode("utf-8"))
            self.wfile.flush()
            buf = bytearray(mb * 1024 * 1024)
            for i in range(0, len(buf), 4096):
                buf[i] = 1
            _retained_buffers.append(buf)
        elif parsed.path == "/crash":
            self.send_response(500)
            self.end_headers()
            self.wfile.write(b"Crashing flaky-api\n")
            self.wfile.flush()
            try:
                raise RuntimeError("Simulated unrecoverable failure in flaky-api")
            except RuntimeError:
                traceback.print_exc(file=sys.stderr)
                sys.stderr.flush()
            os._exit(1)
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        return


def main():
    server = ThreadingHTTPServer(("0.0.0.0", PORT), SandboxHandler)
    print(f"Sandbox app listening on :{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()

