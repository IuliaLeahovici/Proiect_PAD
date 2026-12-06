from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
flag = Path('/tmp/failing')
flag.write_text('1')
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(503 if flag.exists() else 200)
        self.end_headers()
        self.wfile.write(b'fixture')
    def log_message(self, *args): pass
HTTPServer(('0.0.0.0',8080),Handler).serve_forever()
