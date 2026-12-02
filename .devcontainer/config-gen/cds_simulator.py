"""Minimal, unauthenticated CDS fixture for the isolated devcontainer network."""

import json
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        parameters = parse_qs(self.rfile.read(size).decode())
        method = parameters.get("method", [""])[0]
        required = {
            ("/network.cgi", "get_networks"): {"name": ["Config Gen Fixture"]},
            ("/network.cgi", "get_cds_consumers"): {"name": ["Measurement"]},
            ("/node.cgi", "get_node_roles"): {"network_id": ["1"]},
            ("/node.cgi", "get_node_management_addresses"): {
                "network_id": ["1"], "node_role_id": ["3"],
            },
            ("/node.cgi", "get_nodes"): {
                "network_id": ["1"], "cds_consumer_id": ["2"], "node_role_code": ["rtr"],
            },
        }
        key = (self.path, method)
        if key not in required:
            self.send_error(404)
            return
        if any(parameters.get(name) != value for name, value in required[key].items()):
            self.send_error(400)
            return
        replies = {
            ("/network.cgi", "get_networks"): [{"network_id": 1}],
            ("/network.cgi", "get_cds_consumers"): [{"cds_consumer_id": 2}],
            ("/node.cgi", "get_node_roles"): [{"role_code": "rtr", "node_role_id": 3}],
            ("/node.cgi", "get_node_management_addresses"): [],
        }
        if (self.path, method) == ("/node.cgi", "get_nodes"):
            replies[(self.path, method)] = [{
                "network_id": 1,
                "node_id": 10,
                "name": "snmp-simulator",
                "management_address": socket.gethostbyname("snmp-simulator"),
                "snmp_community": "public",
                "device_type_vendor": "Example",
                "device_type_model_number": "Simulator",
            }]
        body = json.dumps({"error": 0, "results": replies[key]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
