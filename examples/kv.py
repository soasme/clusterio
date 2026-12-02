"""An etcd-like key-value store over HTTP.

clusterio run examples/kv.py:serve        # PORT=8080 by default

curl -X PUT localhost:8080/greeting -d hello
curl localhost:8080/greeting
curl -X PUT 'localhost:8080/greeting?prev=hello' -d hi    # compare-and-set: 409 if it changed
curl -X DELETE localhost:8080/greeting
"""

import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import clusterio

store = clusterio.dict("kv")


@clusterio.transaction
def compare_and_set(key, prev, value):
    if store.get(key) != prev:
        return False
    store[key] = value
    return True


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        key = urlsplit(self.path).path
        if key in store:
            self.reply(200, store[key])
        else:
            self.reply(404, "")

    def do_PUT(self):
        url = urlsplit(self.path)
        value = self.rfile.read(int(self.headers.get("Content-Length", 0))).decode()
        prev = parse_qs(url.query).get("prev")
        if prev is None:
            store[url.path] = value
            self.reply(200, value)
        elif compare_and_set(url.path, prev[0], value):
            self.reply(200, value)
        else:
            self.reply(409, store.get(url.path, ""))

    def do_DELETE(self):
        self.reply(200, store.pop(urlsplit(self.path).path, ""))

    def reply(self, status, body):
        data = body.encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


def serve():
    ThreadingHTTPServer(("127.0.0.1", int(os.environ.get("PORT", 8080))), Handler).serve_forever()
