"""Exercise Kubernetes list/watch, TLS auth, translation, and proxy apply."""

import http.client
import http.server
import json
import base64
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit, parse_qs


class Origin(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"controller-origin"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


class Kubernetes(http.server.BaseHTTPRequestHandler):
    event_sent = False
    auth_ok = True
    expected_token = "integration-token"
    list_count = 0
    watch_count = 0
    secret_fetched = False
    secret_missing = False
    route_status = None
    other_route_status = None
    gateway_status = None
    other_status = None
    other_watched = False
    gateway_class_status = None
    status_patch_count = 0
    namespace_allowed = True
    route_present = True
    other_route_present = False
    gateway_present = True

    def do_PATCH(self):
        if self.headers.get("Authorization") != f"Bearer {Kubernetes.expected_token}":
            Kubernetes.auth_ok = False
            self.send_error(401)
            return
        parsed = urlsplit(self.path)
        patch = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert patch["metadata"]["resourceVersion"] == "1"
        if parsed.path == "/apis/gateway.networking.k8s.io/v1/namespaces/apps/httproutes/app/status":
            Kubernetes.route_status = patch["status"]
            Kubernetes.status_patch_count += 1
            status = Kubernetes.route_status
        elif parsed.path == "/apis/gateway.networking.k8s.io/v1/namespaces/apps/httproutes/other/status":
            Kubernetes.other_route_status = patch["status"]
            Kubernetes.status_patch_count += 1
            status = Kubernetes.other_route_status
        elif parsed.path == "/apis/gateway.networking.k8s.io/v1/gatewayclasses/seimbang/status":
            Kubernetes.gateway_class_status = patch["status"]
            status = Kubernetes.gateway_class_status
        elif parsed.path == "/apis/gateway.networking.k8s.io/v1/namespaces/edge/gateways/public/status":
            Kubernetes.gateway_status = patch["status"]
            status = Kubernetes.gateway_status
        elif parsed.path == "/apis/gateway.networking.k8s.io/v1/namespaces/edge/gateways/other/status":
            Kubernetes.other_status = patch["status"]
            status = Kubernetes.other_status
        else:
            self.send_error(404)
            return
        body = json.dumps({"status": status}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.headers.get("Authorization") != f"Bearer {Kubernetes.expected_token}":
            Kubernetes.auth_ok = False
            self.send_error(401)
            return
        parsed = urlsplit(self.path)
        watching = parse_qs(parsed.query).get("watch") == ["true"]
        if watching and parsed.path == "/api/v1/namespaces/edge/secrets/other-cert":
            Kubernetes.other_watched = True
        if not watching and parsed.path in ("/api/v1/namespaces/edge/secrets/web-cert", "/api/v1/namespaces/edge/secrets/other-cert"):
            name = parsed.path.rsplit("/", 1)[1]
            if name == "web-cert":
                Kubernetes.secret_fetched = True
            if name == "web-cert" and Kubernetes.secret_missing:
                self.send_error(404)
                return
            cert_pem, key_pem = self.server.gateway_cert if name == "web-cert" else self.server.other_cert
            body = json.dumps({"metadata": {"namespace": "edge", "name": name, "resourceVersion": "1"}, "type": "kubernetes.io/tls", "data": {"tls.crt": base64.b64encode(cert_pem).decode(), "tls.key": base64.b64encode(key_pem).decode()}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if watching:
            Kubernetes.watch_count += 1
            if not Kubernetes.event_sent:
                Kubernetes.event_sent = True
                body = json.dumps({"type": "MODIFIED", "object": {"metadata": {"resourceVersion": "2"}}}).encode() + b"\n"
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
            return
        if parse_qs(parsed.query).get("limit") != ["500"]:
            self.send_error(400)
            return
        Kubernetes.list_count += 1
        resources = {
            "/apis/gateway.networking.k8s.io/v1/gatewayclasses": [{"metadata": {"name": "seimbang", "resourceVersion": "1", "generation": 1}, "spec": {"controllerName": "seimbang.io/gateway-controller"}, "status": Kubernetes.gateway_class_status or {}}],
            "/apis/gateway.networking.k8s.io/v1/gateways": ([{"metadata": {"namespace": "edge", "name": "public", "resourceVersion": "1", "generation": 1}, "status": Kubernetes.gateway_status or {}, "spec": {"gatewayClassName": "seimbang", "listeners": [{"name": "web", "port": self.server.public_port, "protocol": "HTTP", "hostname": "app.test", "allowedRoutes": {"namespaces": {"from": "Selector", "selector": {"matchLabels": {"routing": "public"}, "matchExpressions": [{"key": "region", "operator": "In", "values": ["east", "west"]}]}}}}, {"name": "secure", "port": self.server.secure_port, "protocol": "HTTPS", "hostname": "app.test", "allowedRoutes": {"namespaces": {"from": "Selector", "selector": {"matchLabels": {"routing": "public"}, "matchExpressions": [{"key": "region", "operator": "In", "values": ["east", "west"]}]}}}, "tls": {"mode": "Terminate", "certificateRefs": [{"name": "web-cert"}]}}]}}] if Kubernetes.gateway_present else []),
            "/apis/gateway.networking.k8s.io/v1/httproutes": (([{"metadata": {"namespace": "apps", "name": "app", "resourceVersion": "1", "generation": 1}, "status": Kubernetes.route_status or {}, "spec": {"parentRefs": [{"namespace": "edge", "name": "public", "sectionName": "web"}, {"namespace": "edge", "name": "public", "sectionName": "secure"}], "hostnames": ["app.test"], "rules": [{"matches": [{"path": {"type": "PathPrefix", "value": "/api"}}], "backendRefs": [{"name": "api", "port": 8080}]}]}}] if Kubernetes.route_present else []) + ([{"metadata": {"namespace": "apps", "name": "other", "resourceVersion": "1", "generation": 1}, "status": Kubernetes.other_route_status or {}, "spec": {"parentRefs": [{"namespace": "edge", "name": "public", "sectionName": "web"}], "hostnames": ["app.test"], "rules": [{"matches": [{"path": {"type": "PathPrefix", "value": "/other"}}], "backendRefs": [{"name": "api", "port": 8080}]}]}}] if Kubernetes.other_route_present else [])),
            "/apis/gateway.networking.k8s.io/v1/grpcroutes": [],
            "/api/v1/services": [{"metadata": {"namespace": "apps", "name": "api"}, "spec": {"ports": [{"port": 8080, "targetPort": self.server.origin_port}]}}],
            "/api/v1/namespaces": [{"metadata": {"name": "apps", "labels": {"routing": "public" if Kubernetes.namespace_allowed else "private", "region": "east"}}}, {"metadata": {"name": "edge", "labels": {"routing": "gateway"}}}],
            "/apis/discovery.k8s.io/v1/endpointslices": [{"metadata": {"namespace": "apps", "labels": {"kubernetes.io/service-name": "api"}}, "ports": [{"port": self.server.origin_port}], "endpoints": [{"addresses": ["127.0.0.1"], "conditions": {"ready": True}}]}],
            "/apis/gateway.networking.k8s.io/v1beta1/referencegrants": [],
        }
        if Kubernetes.gateway_present:
            resources["/apis/gateway.networking.k8s.io/v1/gateways"].append({
                "metadata": {"namespace": "edge", "name": "other", "resourceVersion": "1", "generation": 1},
                "status": Kubernetes.other_status or {},
                "spec": {"gatewayClassName": "seimbang", "listeners": [{
                    "name": "other", "protocol": "HTTPS", "port": self.server.secure_port,
                    "hostname": "other.test", "tls": {"certificateRefs": [{"name": "other-cert"}]},
                }]},
            })
        items = resources.get(parsed.path)
        if items is None:
            self.send_error(404)
            return
        body = json.dumps({"metadata": {"resourceVersion": "1", "continue": ""}, "items": items}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def free_ports(count):
    listeners = []
    try:
        for _ in range(count):
            listener = socket.socket()
            listener.bind(("127.0.0.1", 0))
            listeners.append(listener)
        return [listener.getsockname()[1] for listener in listeners]
    finally:
        for listener in listeners:
            listener.close()


def active_generation(proxy_binary, socket_path):
    result = subprocess.run([proxy_binary, "status", "--socket", socket_path], capture_output=True, text=True, check=True, timeout=5)
    return json.loads(result.stdout)["generation"]


def tls_request_fails(port):
    for secure in (True, False):
        try:
            connection_type = http.client.HTTPSConnection if secure else http.client.HTTPConnection
            kwargs = {"context": ssl._create_unverified_context()} if secure else {}
            connection = connection_type("127.0.0.1", port, timeout=2, **kwargs)
            connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            response = connection.getresponse()
            status = response.status
            response.read()
            connection.close()
        except (OSError, ssl.SSLError, http.client.HTTPException):
            continue
        raise AssertionError(f"TLS listener without Secret served HTTP {status}, secure={secure}")


def expired_certificate(root, key):
    # Use a real past validity interval. Newer OpenSSL rejects negative lifetimes.
    (root / "index.txt").touch()
    (root / "serial").write_text("01\n")
    (root / "ca.cnf").write_text("""[ca]
default_ca = test
[test]
database = index.txt
serial = serial
new_certs_dir = .
default_md = sha256
policy = subject
x509_extensions = extensions
[subject]
commonName = supplied
[extensions]
subjectAltName = DNS:other.test
""")
    subprocess.run(["openssl", "req", "-new", "-key", key, "-subj", "/CN=other.test",
                    "-out", "other.csr"], cwd=root, check=True)
    cert = subprocess.check_output([
        "openssl", "ca", "-config", "ca.cnf", "-batch", "-selfsign", "-keyfile", key,
        "-in", "other.csr", "-notext", "-startdate", "200101000000Z", "-enddate", "200102000000Z",
    ], cwd=root)
    # A missing or malformed certificate would also set InvalidCertificateRef.
    dates = subprocess.check_output(["openssl", "x509", "-noout", "-dates"], input=cert)
    start, end = [ssl.cert_time_to_seconds(line.split("=", 1)[1]) for line in dates.decode().splitlines()]
    assert start < end < time.time(), dates
    return cert


def main(proxy_binary, controller_binary):
    proxy_binary = str(Path(proxy_binary).resolve())
    controller_binary = str(Path(controller_binary).resolve())
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        cert, key = root / "api.crt", root / "api.key"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost", "-keyout", key, "-out", cert], check=True, capture_output=True)
        gateway_cert, gateway_key = root / "gateway.crt", root / "gateway.key"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=app.test", "-addext", "subjectAltName=DNS:app.test", "-keyout", gateway_key, "-out", gateway_cert], check=True, capture_output=True)
        # Same HTTPS bind, separate Gateway with an expired leaf on cold start.
        other_cert, other_key = root / "other.crt", root / "other.key"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                        "-subj", "/CN=other.test", "-addext", "subjectAltName=DNS:other.test",
                        "-keyout", other_key, "-out", other_cert], check=True, capture_output=True)
        expired = expired_certificate(root, other_key)
        token = root / "token"
        token.write_text("integration-token\n")
        origin = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin)
        origin_thread = threading.Thread(target=origin.serve_forever, daemon=True)
        origin_thread.start()
        public, secure, admin = free_ports(3)
        control = str(root / "proxy.sock")
        config_path = root / "proxy.json"
        admin_address = f"127.0.0.1:{admin}"
        config_path.write_text(json.dumps({"schema_version": 1, "listeners": [{"name": "public-web", "address": f"0.0.0.0:{public}", "h2c": True}, {"name": "public-secure", "address": f"0.0.0.0:{secure}", "tls": True}], "routes": [], "backend_groups": [], "admin": {"address": admin_address}, "control": {"socket": control}}))
        proxy = subprocess.Popen([proxy_binary, "serve", "--managed", "--config", str(config_path)], stdout=subprocess.DEVNULL)
        api = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Kubernetes)
        api.public_port = public
        api.secure_port = secure
        api.origin_port = origin.server_port
        api.gateway_cert = (gateway_cert.read_bytes(), gateway_key.read_bytes())
        api.other_cert = (expired, other_key.read_bytes())
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        api.socket = tls.wrap_socket(api.socket, server_side=True)
        api_thread = threading.Thread(target=api.serve_forever, daemon=True)
        api_thread.start()
        controller = subprocess.Popen([controller_binary, "--api-server", f"https://localhost:{api.server_port}", "--token-file", str(token), "--ca-file", str(cert), "--gateway-class", "seimbang", "--proxy-socket", control, "--admin-address", admin_address], stdout=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 15
            status = 503
            while time.monotonic() < deadline and proxy.poll() is None and controller.poll() is None:
                try:
                    connection = http.client.HTTPConnection("127.0.0.1", public, timeout=1)
                    connection.request("GET", "/api/v1", headers={"Host": "app.test"})
                    response = connection.getresponse()
                    status, body = response.status, response.read()
                    connection.close()
                    if status == 200:
                        assert body == b"controller-origin", body
                        if Kubernetes.watch_count >= 1:
                            break
                except (OSError, http.client.HTTPException):
                    pass
                time.sleep(0.1)
            assert status == 200, f"controller failed to apply route; status={status}"
            assert Kubernetes.auth_ok, "controller did not use bearer identity"
            conditions = {c["type"]: c for c in Kubernetes.other_status["listeners"][0]["conditions"]}
            assert conditions["ResolvedRefs"]["reason"] == "InvalidCertificateRef", conditions
            assert conditions["Programmed"]["status"] == "False", conditions
            assert Kubernetes.secret_fetched, "controller did not fetch referenced TLS Secret"
            secure_connection = http.client.HTTPSConnection("127.0.0.1", secure, timeout=2, context=ssl._create_unverified_context())
            secure_connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            secure_response = secure_connection.getresponse()
            assert (secure_response.status, secure_response.read()) == (200, b"controller-origin")
            secure_connection.close()

            token.write_text("rotated-token\n")
            Kubernetes.expected_token = "rotated-token"

            Kubernetes.namespace_allowed = False
            change_deadline = time.monotonic() + 10
            while active_generation(proxy_binary, control) < 3 and time.monotonic() < change_deadline:
                time.sleep(0.1)
            assert active_generation(proxy_binary, control) == 3, "namespace selector change was not reconciled"
            connection = http.client.HTTPConnection("127.0.0.1", public, timeout=2)
            connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            response = connection.getresponse()
            assert response.status == 404, response.status
            response.read()
            connection.close()
            status_deadline = time.monotonic() + 5
            conditions = {}
            while time.monotonic() < status_deadline:
                conditions = {condition["type"]: condition for condition in Kubernetes.route_status["parents"][0]["conditions"]}
                if conditions.get("Accepted", {}).get("status") == "False":
                    break
                time.sleep(0.05)
            assert conditions["Accepted"]["status"] == "False", conditions
            assert conditions["Programmed"]["status"] == "False", conditions

            Kubernetes.namespace_allowed = True
            change_deadline = time.monotonic() + 10
            while active_generation(proxy_binary, control) < 4 and time.monotonic() < change_deadline:
                time.sleep(0.1)
            assert active_generation(proxy_binary, control) == 4, "namespace selector re-admission was not reconciled"
            connection = http.client.HTTPConnection("127.0.0.1", public, timeout=2)
            connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            response = connection.getresponse()
            assert (response.status, response.read()) == (200, b"controller-origin")
            connection.close()
            status_deadline = time.monotonic() + 5
            while time.monotonic() < status_deadline:
                conditions = {condition["type"]: condition for condition in Kubernetes.route_status["parents"][0]["conditions"]}
                if conditions.get("Accepted", {}).get("status") == "True" and all(listener["attachedRoutes"] == 1 for listener in Kubernetes.gateway_status["listeners"]):
                    break
                time.sleep(0.05)
            assert Kubernetes.list_count >= 7, Kubernetes.list_count
            assert Kubernetes.watch_count >= 1, Kubernetes.watch_count
            status_deadline = time.monotonic() + 5
            while Kubernetes.status_patch_count == 0 and time.monotonic() < status_deadline:
                time.sleep(0.05)
            assert Kubernetes.status_patch_count >= 1, "controller did not publish route status"
            status_deadline = time.monotonic() + 5
            while (Kubernetes.gateway_class_status is None or Kubernetes.gateway_status is None) and time.monotonic() < status_deadline:
                time.sleep(0.05)
            for status in (Kubernetes.gateway_class_status, Kubernetes.gateway_status):
                conditions = {condition["type"]: condition for condition in status["conditions"]}
                assert conditions["Accepted"]["status"] == "True", conditions
                assert conditions["Programmed"]["status"] == "True", conditions
            listeners = Kubernetes.gateway_status["listeners"]
            assert len(listeners) == 2, listeners
            for listener in listeners:
                assert listener["attachedRoutes"] == 1, listener
                assert len(listener["supportedKinds"]) == 2, listener
                conditions = {condition["type"]: condition for condition in listener["conditions"]}
                assert conditions["Accepted"]["status"] == "True", conditions
                assert conditions["ResolvedRefs"]["status"] == "True", conditions
                assert conditions["Programmed"]["status"] == "True", conditions
            parents = Kubernetes.route_status["parents"]
            assert len(parents) == 2, parents
            for parent in parents:
                conditions = {condition["type"]: condition for condition in parent["conditions"]}
                assert conditions["Accepted"]["status"] == "True", conditions
                assert conditions["ResolvedRefs"]["status"] == "True", conditions
                assert conditions["Programmed"]["status"] == "True", conditions
            relist_deadline = time.monotonic() + 10
            while Kubernetes.list_count < 14 and time.monotonic() < relist_deadline:
                time.sleep(0.05)
            assert Kubernetes.list_count >= 14, "watch event did not trigger reconciliation"
            assert Kubernetes.status_patch_count == 3, f"status changes should patch once each, got {Kubernetes.status_patch_count}"
            assert active_generation(proxy_binary, control) == 4
            active_listeners = json.loads(subprocess.run([proxy_binary, "status", "--socket", control], capture_output=True, text=True, check=True, timeout=5).stdout)["listeners"]
            assert any(listener["h2c"] for listener in active_listeners), active_listeners

            assert Kubernetes.other_watched, "rejected Secret must remain under watch"
            Kubernetes.secret_missing = True
            change_deadline = time.monotonic() + 10
            while active_generation(proxy_binary, control) < 5 and time.monotonic() < change_deadline:
                time.sleep(0.1)
            assert active_generation(proxy_binary, control) == 5, "Secret deletion was not reconciled"
            tls_request_fails(secure)

            Kubernetes.secret_missing = False
            change_deadline = time.monotonic() + 10
            while active_generation(proxy_binary, control) < 6 and time.monotonic() < change_deadline:
                time.sleep(0.1)
            assert active_generation(proxy_binary, control) == 6, "Secret recreation was not reconciled"
            secure_connection = http.client.HTTPSConnection("127.0.0.1", secure, timeout=2, context=ssl._create_unverified_context())
            secure_connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            secure_response = secure_connection.getresponse()
            assert (secure_response.status, secure_response.read()) == (200, b"controller-origin")
            secure_connection.close()

            probe_statuses = []
            probe_stop = threading.Event()

            def probe_unchanged_route():
                while not probe_stop.is_set():
                    try:
                        connection = http.client.HTTPConnection("127.0.0.1", public, timeout=2)
                        connection.request("GET", "/api/v1", headers={"Host": "app.test"})
                        response = connection.getresponse()
                        probe_statuses.append(response.status)
                        response.read()
                        connection.close()
                    except (OSError, http.client.HTTPException) as error:
                        probe_statuses.append(str(error))
                    time.sleep(0.01)

            probe_thread = threading.Thread(target=probe_unchanged_route, daemon=True)
            probe_thread.start()
            try:
                Kubernetes.other_route_present = True
                change_deadline = time.monotonic() + 10
                while active_generation(proxy_binary, control) < 7 and time.monotonic() < change_deadline:
                    time.sleep(0.1)
                assert active_generation(proxy_binary, control) == 7, "unrelated HTTPRoute addition was not reconciled"
                usage_deadline = time.monotonic() + 0.5
                while time.monotonic() < usage_deadline:
                    connection = http.client.HTTPConnection("127.0.0.1", public, timeout=2)
                    connection.request("GET", "/api/v1", headers={"Host": "app.test"})
                    response = connection.getresponse()
                    assert (response.status, response.read()) == (200, b"controller-origin")
                    connection.close()
                    time.sleep(0.02)
                Kubernetes.other_route_present = False
                change_deadline = time.monotonic() + 10
                while active_generation(proxy_binary, control) < 8 and time.monotonic() < change_deadline:
                    time.sleep(0.1)
                assert active_generation(proxy_binary, control) == 8, "unrelated HTTPRoute removal was not reconciled"
            finally:
                probe_stop.set()
                probe_thread.join(timeout=2)
            assert probe_statuses and all(status == 200 for status in probe_statuses), probe_statuses[:20]

            Kubernetes.route_present = False
            change_deadline = time.monotonic() + 10
            while active_generation(proxy_binary, control) < 9 and time.monotonic() < change_deadline:
                time.sleep(0.1)
            assert active_generation(proxy_binary, control) == 9, "route deletion was not reconciled"
            connection = http.client.HTTPConnection("127.0.0.1", public, timeout=2)
            connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            response = connection.getresponse()
            assert response.status == 404, response.status
            response.read()
            connection.close()

            Kubernetes.gateway_present = False
            change_deadline = time.monotonic() + 10
            while active_generation(proxy_binary, control) < 10 and time.monotonic() < change_deadline:
                time.sleep(0.1)
            assert active_generation(proxy_binary, control) == 10, "final Gateway deletion did not preserve proxy listeners"
            connection = http.client.HTTPConnection("127.0.0.1", public, timeout=2)
            connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            response = connection.getresponse()
            assert response.status == 404, response.status
            response.read()
            connection.close()
            tls_request_fails(secure)

            proxy.terminate()
            proxy.wait(timeout=5)
            proxy = subprocess.Popen([proxy_binary, "serve", "--managed", "--config", str(config_path)], stdout=subprocess.DEVNULL)
            restart_deadline = time.monotonic() + 10
            generation = 0
            while generation < 2 and time.monotonic() < restart_deadline and proxy.poll() is None:
                try:
                    generation = active_generation(proxy_binary, control)
                except (OSError, subprocess.CalledProcessError, json.JSONDecodeError):
                    pass
                time.sleep(0.1)
            assert generation == 2, f"controller did not restore identical snapshot after proxy restart: generation={generation}"
            connection = http.client.HTTPConnection("127.0.0.1", public, timeout=2)
            connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            response = connection.getresponse()
            assert response.status == 404, response.status
            response.read()
            connection.close()
            tls_request_fails(secure)

            # Renewing the rejected Secret must restore SNI without a controller restart.
            Kubernetes.gateway_present = True
            Kubernetes.route_present = True
            deadline = time.monotonic() + 10
            while active_generation(proxy_binary, control) < 3 and time.monotonic() < deadline:
                time.sleep(0.1)
            assert active_generation(proxy_binary, control) == 3
            api.other_cert = (other_cert.read_bytes(), other_key.read_bytes())
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                conditions = {c["type"]: c for c in Kubernetes.other_status["listeners"][0]["conditions"]}
                if conditions["Programmed"]["status"] == "True":
                    break
                time.sleep(0.1)
            assert conditions["Programmed"]["status"] == "True", conditions
            context = ssl.create_default_context(cafile=str(other_cert))
            with socket.create_connection(("127.0.0.1", secure), timeout=2) as sock:
                with context.wrap_socket(sock, server_hostname="other.test") as tls_sock:
                    assert tls_sock.getpeercert()

            # A mismatched replacement must remove only that binding on a live proxy.
            api.other_cert = (other_cert.read_bytes(), gateway_key.read_bytes())
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                conditions = {c["type"]: c for c in Kubernetes.other_status["listeners"][0]["conditions"]}
                if conditions["Programmed"]["status"] == "False":
                    break
                time.sleep(0.1)
            assert conditions["Programmed"]["status"] == "False", conditions
            assert active_generation(proxy_binary, control) == 5
            secure_connection = http.client.HTTPSConnection("127.0.0.1", secure, timeout=2, context=ssl._create_unverified_context())
            secure_connection.request("GET", "/api/v1", headers={"Host": "app.test"})
            response = secure_connection.getresponse()
            assert (response.status, response.read()) == (200, b"controller-origin")
            secure_connection.close()
        finally:
            controller.terminate()
            controller.wait(timeout=5)
            if proxy.poll() is None:
                subprocess.run([proxy_binary, "shutdown", "--socket", control], capture_output=True, timeout=5)
                proxy.wait(timeout=5)
            api.shutdown()
            api.server_close()
            api_thread.join(timeout=2)
            origin.shutdown()
            origin_thread.join(timeout=2)
        print("Kubernetes TLS auth, Secret fetch, HTTP/HTTPS route translation, list/watch, and managed proxy apply passed")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
