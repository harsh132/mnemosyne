"""
Mnemosyne Sync Server
=====================
HTTP sync server using Python stdlib (no FastAPI, no external deps).

Provides endpoints for peer-to-peer memory synchronization:
- POST /sync/pull   — pull events from the server's event log
- POST /sync/push   — push events to the server
- GET  /sync/status — server sync statistics
- GET  /sync/ws     — the same requests over one WebSocket, with event
                      deliveries (needs the optional ``websockets`` package;
                      see docs/sync-websocket.md)
"""

import base64
import hashlib
import hmac
import importlib
import json
import logging
import socket
import sys
import threading
from datetime import datetime, timezone
from http.server import HTTPServer, BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional, Any, Tuple

# Full-suite tests and embedded hosts can leave sys.modules["logging"] in a
# partially shadowed state. Recover the stdlib module instead of failing at
# import time; sync serving should not depend on global module-cache hygiene.
if not hasattr(logging, "getLogger"):
    sys.modules.pop("logging", None)
    logging = importlib.import_module("logging")

logger = logging.getLogger(__name__)


def _websockets_available() -> bool:
    try:
        import websockets.server  # noqa: F401
    except ImportError:
        return False
    return True


class _WebSocketClient:
    """One accepted /sync/ws connection. Use only while holding the hub lock."""

    def __init__(self, sock: Any, protocol: Any, token: str) -> None:
        self.sock = sock
        self.protocol = protocol
        self.token = token
        self.hello = False
        self.device_id: Optional[str] = None
        self.cursor: Optional[str] = None

    def flush(self) -> None:
        for data in self.protocol.data_to_send():
            if data:
                self.sock.sendall(data)
            else:
                try:
                    self.sock.shutdown(socket.SHUT_WR)
                except OSError:
                    pass

    def send(self, message: dict) -> None:
        self.protocol.send_text(json.dumps(message, default=str).encode("utf-8"))
        self.flush()

    def close(self) -> None:
        try:
            self.protocol.send_close(1001, "relay closing")
            self.flush()
            self.sock.shutdown(socket.SHUT_RDWR)
        except Exception:
            pass


class _WebSocketHub:
    """Shared state of one relay: the engine lock and the open WebSocket clients."""

    def __init__(self) -> None:
        # ponytail: one lock for the engine, all sockets and all sends. A client
        # that stops reading can stall the relay; add per-client send queues if
        # relays get many slow clients.
        self.lock = threading.RLock()
        self.clients: set = set()

    def broadcast(self, engine: Any, exclude: Optional[_WebSocketClient] = None) -> None:
        """Send each other client the events it has not seen (caller holds the lock)."""
        for client in list(self.clients):
            if client is exclude or not client.hello:
                continue
            try:
                page = engine.pull_changes(
                    since_cursor=client.cursor, limit=1000, device_id=client.device_id
                )
                if not page["events"]:
                    continue
                client.send(
                    {"v": 1, "op": "events", "since": client.cursor, "body": page}
                )
                client.cursor = page["next_cursor"]
            except Exception as exc:
                logger.warning("WebSocket delivery failed: %s", exc)
                self.clients.discard(client)
                client.close()

    def close_all(self) -> None:
        with self.lock:
            for client in list(self.clients):
                client.close()
            self.clients.clear()


class SyncHTTPHandler(BaseHTTPRequestHandler):
    """HTTP handler for Mnemosyne sync endpoints.

    Relies on the class attribute *sync_engine* (set before the server
    starts, e.g. via run_sync_server()) to dispatch requests.
    """

    # Set externally by run_sync_server()
    sync_engine: Any = None
    api_key: Optional[str] = None
    jwt_secret: Optional[str] = None
    max_body_bytes: int = 10 * 1024 * 1024
    ws_hub: _WebSocketHub = _WebSocketHub()

    # Silence default HTTP server logs (we use our own logger)
    def log_message(self, fmt: str, *args: Any) -> None:
        logger.debug("HTTP: " + fmt, *args)

    def _send_json(
        self, status: int, data: dict, headers: Optional[dict] = None
    ) -> None:
        """Send a JSON response."""
        body = json.dumps(data, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if headers:
            for k, v in headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, status: int, message: str) -> None:
        self._send_json(status, {"error": message})

    def _read_body(self) -> Optional[dict]:
        """Read and parse a bounded request body as JSON."""
        self._body_error_sent = False
        try:
            content_length = int(self.headers.get("Content-Length", 0))
        except (TypeError, ValueError):
            self._body_error_sent = True
            self._send_error(400, "Invalid Content-Length")
            return None
        if content_length < 0:
            self._body_error_sent = True
            self._send_error(400, "Invalid Content-Length")
            return None
        if content_length > self.max_body_bytes:
            self._body_error_sent = True
            self._send_error(413, "Request body too large")
            return None
        if content_length == 0:
            self._last_raw_body = b""
            return None
        try:
            raw = self.rfile.read(content_length)
            self._last_raw_body = raw
            return json.loads(raw.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            self._body_error_sent = True
            self._send_error(400, f"Invalid JSON body: {e}")
            return None
        except Exception as e:
            self._body_error_sent = True
            self._send_error(400, f"Failed to read body: {e}")
            return None

    @staticmethod
    def _decode_jwt_part(value: str) -> dict:
        """Decode one base64url-encoded JWT JSON segment."""
        padding = "=" * (-len(value) % 4)
        try:
            raw = base64.urlsafe_b64decode((value + padding).encode("ascii"))
            decoded = json.loads(raw.decode("utf-8"))
        except Exception as e:
            raise ValueError("invalid JWT encoding") from e
        if not isinstance(decoded, dict):
            raise ValueError("invalid JWT JSON")
        return decoded

    def _validate_jwt(self, token: str) -> dict:
        """Validate a compact HS256 JWT using the configured shared secret."""
        if not self.jwt_secret:
            raise ValueError("JWT secret is not configured")

        parts = token.split(".")
        if len(parts) != 3:
            raise ValueError("invalid JWT format")

        header = self._decode_jwt_part(parts[0])
        payload = self._decode_jwt_part(parts[1])
        algorithm = header.get("alg")
        if algorithm != "HS256":
            raise ValueError("unsupported JWT algorithm")

        signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
        expected = hmac.new(
            self.jwt_secret.encode("utf-8"), signing_input, hashlib.sha256
        ).digest()
        expected_sig = base64.urlsafe_b64encode(expected).decode("ascii").rstrip("=")
        try:
            valid_signature = hmac.compare_digest(parts[2], expected_sig)
        except TypeError as e:
            raise ValueError("invalid JWT signature") from e
        if not valid_signature:
            raise ValueError("invalid JWT signature")

        exp = payload.get("exp")
        if exp is not None:
            try:
                if float(exp) < datetime.now(timezone.utc).timestamp():
                    raise ValueError("token expired")
            except (TypeError, ValueError) as e:
                if isinstance(e, ValueError) and str(e) == "token expired":
                    raise
                raise ValueError("invalid JWT exp") from e
        return payload

    def _check_auth(self) -> bool:
        """Check API key / JWT authentication.

        Returns True if request is authorized, otherwise sends 401
        and returns False.
        """
        if self.api_key is None and self.jwt_secret is None:
            return True  # No auth configured

        if self.api_key:
            auth = self.headers.get("Authorization", "")
            if auth.startswith("Bearer "):
                token = auth[7:]
                if hmac.compare_digest(
                    token.encode("utf-8"), self.api_key.encode("utf-8")
                ):
                    return True
            self._send_error(401, "Invalid or missing API key")
            return False

        if self.jwt_secret:
            auth = self.headers.get("Authorization", "")
            if not auth.startswith("Bearer "):
                self._send_error(401, "Missing Bearer token")
                return False

            try:
                self._validate_jwt(auth[7:])
                return True
            except ValueError as e:
                self._send_error(401, f"JWT validation failed: {e}")
                return False

        return True  # No auth configured

    def _check_body_mac(self) -> bool:
        """Authenticate the exact POST body with the bearer credential."""
        if self.api_key is None and self.jwt_secret is None:
            return True
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            self._send_error(401, "Missing Bearer token for body authentication")
            return False
        supplied = self.headers.get("X-Mnemosyne-Body-MAC", "")
        expected = hmac.new(
            auth[7:].encode("utf-8"),
            getattr(self, "_last_raw_body", b""),
            hashlib.sha256,
        ).hexdigest()
        if not supplied or not hmac.compare_digest(supplied, expected):
            self._send_error(401, "Invalid or missing request body MAC")
            return False
        return True

    # Browser access is intentionally disabled. Sync clients do not need CORS,
    # and enabling it broadens the bearer-token attack surface.
    def do_OPTIONS(self) -> None:
        self._send_error(405, "Method not allowed")

    # --- POST /sync/pull ---
    def do_POST(self) -> None:
        parsed = self._parse_path(self.path)
        if parsed is None:
            self._send_error(404, f"Not found: {self.path}")
            return

        endpoint, _ = parsed

        if endpoint == "/sync/pull":
            self._handle_pull()
        elif endpoint == "/sync/push":
            self._handle_push()
        else:
            self._send_error(404, f"Not found: {self.path}")

    # --- GET /healthz or /sync/status ---
    def do_GET(self) -> None:
        parsed = self._parse_path(self.path)
        if parsed is None:
            self._send_error(404, f"Not found: {self.path}")
            return

        endpoint, _ = parsed

        if endpoint == "/healthz":
            self._send_json(200, {"status": "ok"})
        elif endpoint == "/sync/status":
            self._handle_status()
        elif endpoint == "/sync/ws":
            self._handle_websocket()
        else:
            self._send_error(404, f"Not found: {self.path}")

    @staticmethod
    def _parse_path(path: str):
        """Parse request path, strip query string, return (path, query)."""
        if "?" in path:
            path, query = path.split("?", 1)
        else:
            query = ""
        # Ensure trailing slash doesn't break matching
        path = path.rstrip("/") or "/"
        return path, query

    def _handle_pull(self) -> None:
        """Handle POST /sync/pull — return events since cursor."""
        if not self._check_auth():
            return

        if self.sync_engine is None:
            self._send_error(500, "Sync engine not initialized")
            return

        body = self._read_body()
        if body is None and getattr(self, "_body_error_sent", False):
            return
        if body is None:
            body = {}
        if not self._check_body_mac():
            return
        self._send_json(*self._do_pull(body))

    # The _do_* methods are shared by HTTP and WebSocket requests.
    # They return (HTTP status, response body).
    def _do_pull(self, body: Any) -> Tuple[int, dict]:
        if not isinstance(body, dict):
            return 400, {"error": "request body must be an object"}
        since = body.get("since") or body.get("since_token")
        try:
            limit = int(body.get("limit", 1000))
        except (TypeError, ValueError):
            return 400, {"error": "'limit' must be an integer"}
        if not 1 <= limit <= 10000:
            return 400, {"error": "'limit' must be between 1 and 10000"}
        device_id = body.get("device_id")

        try:
            with self.ws_hub.lock:
                return 200, self.sync_engine.pull_changes(
                    since_cursor=since, limit=limit, device_id=device_id
                )
        except Exception as e:
            logger.exception("Error in pull_changes")
            return 500, {"error": f"Pull failed: {e}"}

    def _handle_push(self) -> None:
        """Handle POST /sync/push — accept and apply events."""
        if not self._check_auth():
            return

        if self.sync_engine is None:
            self._send_error(500, "Sync engine not initialized")
            return

        body = self._read_body()
        if body is None and getattr(self, "_body_error_sent", False):
            return
        if body is None:
            self._send_error(400, "Request body required")
            return
        if not self._check_body_mac():
            return
        self._send_json(*self._do_push(body))

    def _do_push(
        self, body: Any, sender: Optional[_WebSocketClient] = None
    ) -> Tuple[int, dict]:
        if not isinstance(body, dict):
            return 400, {"error": "request body must be an object"}
        events = body.get("events", [])
        if not isinstance(events, list):
            return 400, {"error": "'events' must be a list"}

        authenticated_events = []
        for event in events:
            if not isinstance(event, dict):
                return 400, {"error": "each event must be an object"}
            authenticated = dict(event)
            authenticated["_transport_authenticated"] = True
            authenticated_events.append(authenticated)

        try:
            with self.ws_hub.lock:
                result = self.sync_engine.push_changes(authenticated_events)
                if result.get("accepted"):
                    self.ws_hub.broadcast(self.sync_engine, exclude=sender)
                return 200, result
        except Exception as e:
            logger.exception("Error in push_changes")
            return 500, {"error": f"Push failed: {e}"}

    def _do_status(self) -> Tuple[int, dict]:
        try:
            with self.ws_hub.lock:
                status = self.sync_engine.get_status()
        except Exception as e:
            logger.exception("Error in get_status")
            return 500, {"error": f"Status failed: {e}"}
        if _websockets_available():
            status["transports"] = ["http", "ws"]
        return 200, status

    def _handle_status(self) -> None:
        """Handle GET /sync/status — return server sync stats."""
        if not self._check_auth():
            return

        if self.sync_engine is None:
            self._send_error(500, "Sync engine not initialized")
            return
        self._send_json(*self._do_status())

    def _handle_websocket(self) -> None:
        """Handle GET /sync/ws: upgrade, then serve requests until the socket closes.

        The websockets sans-I/O ServerProtocol runs over this handler's socket in
        this handler thread (ThreadingHTTPServer gives each connection a thread).
        """
        # WebSocket clients accept only HTTP/1.1 status lines, also for a 401.
        self.protocol_version = "HTTP/1.1"
        self.close_connection = True
        if not self._check_auth():
            return
        if self.sync_engine is None:
            self._send_error(500, "Sync engine not initialized")
            return
        try:
            from websockets.datastructures import Headers
            from websockets.frames import Opcode
            from websockets.http11 import Request
            from websockets.protocol import State
            from websockets.server import ServerProtocol
        except ImportError:
            self._send_error(501, "WebSocket transport needs the 'websockets' package")
            return

        # http.server already parsed the request, so one protocol object only
        # builds the handshake response and a second one, already OPEN, parses
        # frames. No extensions are offered, so frames are never compressed.
        request =Request(self.path, Headers(self.headers.items()))
        response = ServerProtocol().accept(request)
        self.connection.sendall(response.serialize())
        if response.status_code != 101:
            return
        # ponytail: auth (and a JWT's exp) is checked only on the upgrade; a
        # long connection outlives a token's exp. Re-check per message if needed.
        protocol = ServerProtocol(max_size=self.max_body_bytes, state=State.OPEN)
        auth = self.headers.get("Authorization", "")
        client = _WebSocketClient(self.connection, protocol, auth[7:])
        hub = self.ws_hub
        with hub.lock:
            hub.clients.add(client)

        fragments: list = []
        try:
            while True:
                data = self.connection.recv(65536)
                with hub.lock:
                    if data:
                        protocol.receive_data(data)
                    else:
                        protocol.receive_eof()
                    frames = protocol.events_received()
                    client.flush()  # pong and close replies
                    for frame in frames:
                        if frame.opcode not in (Opcode.TEXT, Opcode.CONT):
                            continue
                        fragments.append(frame.data)
                        if frame.fin:
                            text = b"".join(fragments)
                            fragments = []
                            client.send(self._ws_dispatch(client, text))
                if not data or protocol.close_expected():
                    break
        except OSError:
            pass
        finally:
            with hub.lock:
                hub.clients.discard(client)

    def _ws_dispatch(self, client: _WebSocketClient, text: bytes) -> dict:
        """Answer one WebSocket request (caller holds the hub lock)."""
        request_id = None
        try:
            message = json.loads(text.decode("utf-8"))
            request_id = message.get("id")
            op, body_text = message.get("op"), message.get("body")
            if not isinstance(request_id, int) or not isinstance(body_text, str):
                raise ValueError("'id' must be an integer and 'body' a JSON string")
            if self.api_key is not None or self.jwt_secret is not None:
                expected = hmac.new(
                    client.token.encode("utf-8"), body_text.encode("utf-8"), hashlib.sha256
                ).hexdigest()
                supplied = message.get("mac")
                if not isinstance(supplied, str) or not hmac.compare_digest(
                    supplied, expected
                ):
                    return {"v": 1, "id": request_id, "ok": False, "status": 401,
                            "error": "Invalid or missing request body MAC"}
            body = json.loads(body_text)
        except Exception as exc:
            return {"v": 1, "id": request_id, "ok": False, "status": 400,
                    "error": f"Invalid message: {exc}"}

        if op == "hello":
            if not isinstance(body, dict):
                status, result = 400, {"error": "request body must be an object"}
            else:
                client.hello = True
                client.device_id = body.get("device_id")
                client.cursor = body.get("cursor")
                status, result = 200, {"protocol": 1}
        elif op == "pull":
            status, result = self._do_pull(body)
            if status == 200:
                client.cursor = result.get("next_cursor")
        elif op == "push":
            status, result = self._do_push(body, sender=client)
        elif op == "status":
            status, result = self._do_status()
        else:
            status, result = 400, {"error": f"unknown op: {op!r}"}
        if status != 200:
            return {"v": 1, "id": request_id, "ok": False, "status": status,
                    "error": result.get("error")}
        return {"v": 1, "id": request_id, "ok": True, "body": result}


def run_sync_server(
    host: str = "127.0.0.1",
    port: int = 8765,
    beam_instance=None,
    device_id: Optional[str] = None,
    api_key: Optional[str] = None,
    jwt_secret: Optional[str] = None,
    tls_cert: Optional[str] = None,
    tls_key: Optional[str] = None,
    daemon: bool = False,
    max_body_bytes: int = 10 * 1024 * 1024,
    require_encrypted_payloads: bool = True,
    initialize_surface: bool = False,
    behind_tls_proxy: bool = False,
) -> HTTPServer:
    """Start a Mnemosyne sync HTTP server.

    Uses only stdlib ``http.server`` — no FastAPI, no external deps.

    Parameters
    ----------
    host : str
        Bind address (default 127.0.0.1).
    port : int
        Bind port (default 8765).
    beam_instance :
        Mnemosyne or BeamMemory instance to sync against.
    device_id : str, optional
        Device ID for the server's sync engine.
    api_key : str, optional
        Shared API key for bearer-token auth.
    jwt_secret : str, optional
        JWT secret for token validation (minimal decode, no lib).
    tls_cert : str, optional
        Path to TLS certificate file (for HTTPS).
    tls_key : str, optional
        Path to TLS key file (for HTTPS).
    daemon : bool
        If True, start in a background thread. Default False (blocking).
    max_body_bytes : int
        Maximum accepted JSON request size (default 10 MiB).
    require_encrypted_payloads : bool
        Reject plaintext sync events while relaying opaque ciphertext (default True).
    initialize_surface : bool
        Explicitly initialize a new dedicated relay DB marker (default False).
    behind_tls_proxy : bool
        Explicitly allow cleartext on a non-loopback bind only behind a trusted TLS proxy.

    Returns
    -------
    HTTPServer
    """
    # Lazy import to avoid circular at import time
    from mnemosyne.core.sync import SyncEngine

    if beam_instance is None:
        raise ValueError("beam_instance is required")
    if bool(tls_cert) != bool(tls_key):
        raise ValueError("tls_cert and tls_key must be configured together")
    loopback_hosts = {"127.0.0.1", "::1", "localhost"}
    if host not in loopback_hosts and not (api_key or jwt_secret):
        raise ValueError("authentication is required when binding beyond loopback")
    if host not in loopback_hosts and not (tls_cert and tls_key) and not behind_tls_proxy:
        raise ValueError(
            "HTTPS is required beyond loopback unless behind_tls_proxy is explicitly enabled"
        )
    if max_body_bytes <= 0:
        raise ValueError("max_body_bytes must be positive")

    engine = SyncEngine(
        beam_instance,
        device_id=device_id,
        require_encryption=require_encrypted_payloads,
        relay_mode=True,
        surface_only=require_encrypted_payloads,
        initialize_surface=initialize_surface,
        claim_surface_rows=False,
    )
    hub = _WebSocketHub()
    handler_class = type(
        "BoundSyncHTTPHandler",
        (SyncHTTPHandler,),
        {
            "sync_engine": engine,
            "api_key": api_key,
            "jwt_secret": jwt_secret,
            "max_body_bytes": int(max_body_bytes),
            "ws_hub": hub,
        },
    )
    # Threaded so that open WebSocket connections do not block HTTP requests;
    # hub.lock serializes every use of the engine and its SQLite connection.
    server = ThreadingHTTPServer((host, port), handler_class)
    server.ws_hub = hub

    if tls_cert and tls_key:
        try:
            import ssl
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(tls_cert, tls_key)
            server.socket = ctx.wrap_socket(server.socket, server_side=True)
        except Exception as e:
            logger.error("Failed to configure TLS: %s", e)
            raise

    if daemon:
        t = threading.Thread(
            target=server.serve_forever, daemon=True, name="sync-server"
        )
        t.start()
        logger.info(
            "Sync server started on %s:%s (background thread)", host, port
        )
    else:
        logger.info("Sync server listening on %s:%s", host, port)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            logger.info("Shutting down sync server")
            server.shutdown()

    return server


# ---------------------------------------------------------------------------
# CLI-friendly entry point
# ---------------------------------------------------------------------------

def main(args: Optional[list] = None) -> None:
    """Run the sync server from command-line args (matched to cli.py)."""
    if args is None:
        args = sys.argv[1:]

    import argparse
    parser = argparse.ArgumentParser(description="Mnemosyne Sync Server")
    parser.add_argument("--host", default="127.0.0.1", help="Bind address")
    parser.add_argument("--port", type=int, default=8765, help="Bind port")
    parser.add_argument(
        "--db-path", required=True, help="Explicit relay SQLite database path"
    )
    parser.add_argument(
        "--initialize-surface",
        action="store_true",
        help="Explicitly initialize a new dedicated relay DB",
    )
    parser.add_argument(
        "--behind-tls-proxy",
        action="store_true",
        help="Allow non-loopback cleartext only behind a trusted TLS proxy",
    )
    parser.add_argument("--device-id", help="Device identifier for this server")
    api_group = parser.add_mutually_exclusive_group()
    api_group.add_argument("--api-key", help="API key (visible in process arguments)")
    api_group.add_argument("--api-key-file", help="Private file containing the API key")
    jwt_group = parser.add_mutually_exclusive_group()
    jwt_group.add_argument("--jwt-secret", help="JWT secret (visible in process arguments)")
    jwt_group.add_argument("--jwt-secret-file", help="Private file containing the JWT secret")
    parser.add_argument("--tls-cert", help="TLS certificate file path")
    parser.add_argument("--tls-key", help="TLS key file path")
    parser.add_argument("--debug", action="store_true", help="Enable debug logging")

    parsed = parser.parse_args(args)

    from mnemosyne.cli import _read_secret_file

    api_key = parsed.api_key
    if parsed.api_key_file:
        api_key = _read_secret_file(parsed.api_key_file, "API key")
    jwt_secret = parsed.jwt_secret
    if parsed.jwt_secret_file:
        jwt_secret = _read_secret_file(parsed.jwt_secret_file, "JWT secret")

    if parsed.debug:
        logging.basicConfig(level=logging.DEBUG)
    else:
        logging.basicConfig(level=logging.INFO)

    # Resolve beam instance
    if parsed.db_path:
        from mnemosyne.core.memory import Mnemosyne
        beam_instance = Mnemosyne(db_path=parsed.db_path)
    else:
        from mnemosyne.core.memory import Mnemosyne
        beam_instance = Mnemosyne()

    run_sync_server(
        host=parsed.host,
        port=parsed.port,
        beam_instance=beam_instance,
        device_id=parsed.device_id,
        api_key=api_key,
        jwt_secret=jwt_secret,
        tls_cert=parsed.tls_cert,
        tls_key=parsed.tls_key,
        initialize_surface=parsed.initialize_surface,
        behind_tls_proxy=parsed.behind_tls_proxy,
    )


if __name__ == "__main__":
    main()
