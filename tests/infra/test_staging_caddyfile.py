"""infra/staging/Caddyfile: the public gateway is an explicit allowlist (LM-048).

The Caddyfile's named matchers and `handle` blocks are parsed and replayed
in order by a tiny router, so each allowed route is checked to reach the
right upstream with the right path, and each internal or write route is
checked to fall through to the catch-all 404. Grafana, Jaeger and the LM-052
sign-in demo inbox are the only routes behind the viewer login: the router
answers 401 for them unless the request is authenticated. The live proof (the
real Caddy, encoded paths included) is part of local validation and the
LM-050 hosted smoke suite.
"""

import re
from dataclasses import dataclass, field
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
CADDYFILE = (ROOT / "infra" / "staging" / "Caddyfile").read_text()
UUID = "0b5c6c0e-9a4f-4d0c-8f5e-3f2a1b0c9d8e"


def path_matches(pattern: str, path: str) -> bool:
    # Caddy's path matcher: exact, or a prefix when the pattern ends in `*`.
    if pattern.endswith("*"):
        return path.startswith(pattern[:-1])
    return path == pattern


@dataclass
class Matcher:
    method: str | None = None
    paths: list[str] | None = None
    regexp: str | None = None

    def matches(self, method: str, path: str) -> bool:
        if self.method and method not in self.method.split():
            return False
        if self.paths is not None:
            return any(path_matches(pattern, path) for pattern in self.paths)
        if self.regexp is not None:
            return re.search(self.regexp, path) is not None
        return True


@dataclass
class Handle:
    matcher: str | None
    directives: list[list[str]] = field(default_factory=list)


def strip_comments(text: str) -> list[str]:
    return [
        line.strip()
        for line in text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def block(lines: list[str], index: int) -> tuple[list[list[str]], int]:
    """The directives inside the block opened on lines[index], nested ones
    flattened in order, and the index of its closing brace."""
    directives: list[list[str]] = []
    depth = 1
    index += 1
    while True:
        line = lines[index]
        if line == "}":
            depth -= 1
            if depth == 0:
                return directives, index
        else:
            directives.append(line.removesuffix("{").split())
            if line.endswith("{"):
                depth += 1
        index += 1


def snippet(text: str, name: str) -> list[list[str]]:
    lines = strip_comments(text)
    directives, _ = block(lines, lines.index(f"({name}) {{"))
    return directives


def parse_site(text: str) -> tuple[dict[str, Matcher], list[Handle]]:
    lines = strip_comments(text)
    start = lines.index("{$LEDGERMESH_SITE_ADDRESS} {")
    matchers: dict[str, Matcher] = {}
    handles: list[Handle] = []
    index = start + 1
    while lines[index] != "}":
        line = lines[index]
        if line.startswith("@") and line.endswith("{"):
            name = line.split()[0]
            matcher = Matcher()
            index += 1
            while lines[index] != "}":
                key, value = lines[index].split(maxsplit=1)
                if key == "method":
                    matcher.method = value
                elif key == "path":
                    matcher.paths = value.split()
                elif key == "path_regexp":
                    matcher.regexp = value
                else:
                    raise AssertionError(f"unexpected matcher option: {lines[index]}")
                index += 1
            matchers[name] = matcher
        elif line.startswith("handle"):
            parts = line.split()
            handle = Handle(parts[1] if len(parts) == 3 else None)
            handle.directives, index = block(lines, index)
            handles.append(handle)
        elif line.endswith("{"):  # tls, request_body, header blocks
            while lines[index] != "}":
                index += 1
        index += 1
    return matchers, handles


def parse_snippets(text: str) -> dict[str, list[list[str]]]:
    """Top-level directives of each ``(name) { ... }`` snippet; nested options skipped."""
    lines = strip_comments(text)
    snippets: dict[str, list[list[str]]] = {}
    index = 0
    while index < len(lines):
        match = re.fullmatch(r"\((\w+)\) \{", lines[index])
        if not match:
            index += 1
            continue
        directives: list[list[str]] = []
        depth = 1
        index += 1
        while depth:
            line = lines[index]
            if line == "}":
                depth -= 1
            else:
                if depth == 1:
                    directives.append(line.removesuffix("{").split())
                if line.endswith("{"):
                    depth += 1
            index += 1
        snippets[match[1]] = directives
    return snippets


MATCHERS, HANDLES = parse_site(CADDYFILE)
SNIPPETS = parse_snippets(CADDYFILE)


def expanded(handle: Handle) -> list[list[str]]:
    """A handle's directives with ``import <snippet>`` replaced by the snippet's.

    ``import viewer_login`` is kept as it is: ``route`` checks it as the login.
    """
    directives = []
    for directive in handle.directives:
        if directive[0] == "import" and directive[1] != "viewer_login":
            directives.extend(SNIPPETS[directive[1]])
        else:
            directives.append(directive)
    return directives


def route(method: str, path: str, *, login: bool = False) -> tuple[str, str] | int:
    """(upstream, upstream path) for a proxied request, or the status code.

    ``login``: the request carries the viewer's valid basic auth credentials.
    """
    for handle in HANDLES:
        if handle.matcher is not None and not MATCHERS[handle.matcher].matches(method, path):
            continue
        rewritten = path
        for directive in expanded(handle):
            if directive == ["import", "viewer_login"]:
                if not login:
                    return 401
            elif directive[0] == "redir":
                if path_matches(directive[1], rewritten):
                    return int(directive[3])
            elif directive[0] == "rewrite":
                rewritten = directive[-1]
            elif directive[:2] == ["uri", "strip_prefix"]:
                assert rewritten.startswith(directive[2])
                rewritten = rewritten[len(directive[2]) :]
            elif directive[0] == "reverse_proxy":
                return directive[1], rewritten
            elif directive[0] == "respond":
                return int(directive[1])
        raise AssertionError(f"handle without a response: {handle}")
    raise AssertionError("no catch-all handle")


ALLOWED = [
    ("GET", "/health", "coordinator:8000", "/health"),
    ("POST", "/v1/redemptions", "coordinator:8000", "/v1/redemptions"),
    ("GET", f"/v1/redemptions/{UUID}", "coordinator:8000", f"/v1/redemptions/{UUID}"),
    ("GET", "/health/coordinator", "coordinator:8000", "/health"),
    ("GET", "/health/wallet", "wallet:8001", "/health"),
    ("GET", "/health/catalog", "catalog:8002", "/health"),
    ("GET", "/health/audit-ledger", "audit-ledger:8003", "/health"),
    ("GET", "/wallet/v1/wallets/user-001", "wallet:8001", "/v1/wallets/user-001"),
    ("GET", "/wallet/v1/wallets/smoke.run_1-a", "wallet:8001", "/v1/wallets/smoke.run_1-a"),
    ("GET", "/catalog/v1/rewards", "catalog:8002", "/v1/rewards"),
    ("GET", "/catalog/v1/rewards/reward-001", "catalog:8002", "/v1/rewards/reward-001"),
    (
        "GET",
        f"/audit/v1/transactions/{UUID}/events",
        "audit-ledger:8003",
        f"/v1/transactions/{UUID}/events",
    ),
    # Public landing page and guest demo (LM-051).
    ("GET", "/", "web:8080", "/"),
    ("GET", "/demo", "web:8080", "/demo"),
    ("GET", "/static/demo.js", "web:8080", "/static/demo.js"),
    ("GET", "/static/ui.js", "web:8080", "/static/ui.js"),
    ("GET", "/static/polling.js", "web:8080", "/static/polling.js"),
    ("GET", "/static/styles.css", "web:8080", "/static/styles.css"),
    ("POST", "/api/guest-sessions", "web:8080", "/api/guest-sessions"),
    ("GET", "/api/guest-sessions/current", "web:8080", "/api/guest-sessions/current"),
    ("DELETE", "/api/guest-sessions/current", "web:8080", "/api/guest-sessions/current"),
    ("GET", "/api/rewards", "web:8080", "/api/rewards"),
    ("POST", "/api/demo/redemptions", "web:8080", "/api/demo/redemptions"),
    ("GET", f"/api/demo/redemptions/{UUID}", "web:8080", f"/api/demo/redemptions/{UUID}"),
    # Passwordless sign-in through the web app (LM-052).
    ("GET", "/signin", "web:8080", "/signin"),
    ("GET", "/auth/verify", "web:8080", "/auth/verify"),
    ("GET", "/static/signin.js", "web:8080", "/static/signin.js"),
    ("POST", "/api/auth/login-requests", "web:8080", "/api/auth/login-requests"),
    ("POST", "/api/auth/verify", "web:8080", "/api/auth/verify"),
    ("POST", "/api/auth/logout", "web:8080", "/api/auth/logout"),
    ("GET", "/api/me", "web:8080", "/api/me"),
    # Failure scenario lab (LM-058): page, assets and the web app's lab API.
    ("GET", "/lab", "web:8080", "/lab"),
    ("GET", "/static/lab.js", "web:8080", "/static/lab.js"),
    ("GET", "/static/lab-view.js", "web:8080", "/static/lab-view.js"),
    ("GET", "/api/lab", "web:8080", "/api/lab"),
    ("POST", "/api/lab/access", "web:8080", "/api/lab/access"),
    ("DELETE", "/api/lab/access", "web:8080", "/api/lab/access"),
    ("POST", "/api/lab/runs", "web:8080", "/api/lab/runs"),
    ("GET", "/api/lab/runs", "web:8080", "/api/lab/runs"),
    (
        "GET",
        "/api/lab/runs/20261208T000000Z-saga-race-abc123",
        "web:8080",
        "/api/lab/runs/20261208T000000Z-saga-race-abc123",
    ),
]

DENIED = [
    # Coordinator internals and 2PC triggers.
    ("GET", "/internal/v1/2pc/in-doubt"),
    ("POST", "/internal/v1/2pc/recovery/run"),
    ("POST", f"/internal/v1/redemptions/{UUID}/execute-2pc"),
    ("GET", f"/internal/v1/redemptions/{UUID}/transitions"),
    ("GET", f"/v1/redemptions/{UUID}/transitions"),
    ("GET", "/v1/redemptions"),
    ("POST", f"/v1/redemptions/{UUID}"),
    ("DELETE", f"/v1/redemptions/{UUID}"),
    ("GET", "/v1/redemptions/not-a-uuid"),
    # Wallet writes and participant routes.
    ("POST", "/wallet/v1/wallets/user-001/deductions"),
    ("POST", "/wallet/v1/wallets/user-001/refunds"),
    ("GET", "/wallet/v1/wallets/user-001/deductions"),
    ("POST", "/wallet/v1/wallets/user-001"),
    # Guest demo wallets are created by the web app only (LM-051).
    ("PUT", "/wallet/v1/guest-wallets/guest-0123456789abcdef0123456789abcdef"),
    ("PUT", "/v1/guest-wallets/guest-0123456789abcdef0123456789abcdef"),
    ("GET", "/wallet/v1/guest-wallets/guest-0123456789abcdef0123456789abcdef"),
    ("GET", f"/wallet/v1/transactions/{UUID}"),
    ("POST", f"/wallet/v1/transactions/{UUID}/prepare"),
    ("POST", f"/wallet/v1/transactions/{UUID}/commit"),
    ("POST", f"/wallet/v1/transactions/{UUID}/abort"),
    ("GET", "/v1/wallets/user-001"),
    # Catalog writes and participant routes.
    ("POST", "/catalog/v1/rewards/reward-001/reservations"),
    ("POST", "/catalog/v1/rewards/reward-001/releases"),
    ("POST", "/catalog/v1/rewards/reward-001/fulfillments"),
    ("POST", f"/catalog/v1/transactions/{UUID}/prepare"),
    ("GET", f"/catalog/v1/transactions/{UUID}"),
    ("POST", "/catalog/v1/rewards"),
    # Audit writes.
    ("POST", "/audit/v1/audit-events"),
    ("GET", "/audit/v1/audit-events"),
    ("POST", f"/audit/v1/transactions/{UUID}/events"),
    # FastAPI documentation.
    ("GET", "/docs"),
    ("GET", "/openapi.json"),
    ("GET", "/wallet/docs"),
    ("GET", "/catalog/openapi.json"),
    # Traversal and look-alikes.
    ("GET", "/wallet/v1/wallets/.."),
    ("GET", "/wallet/v1/wallets/."),
    ("GET", "/wallet/v1/wallets/..%2Fv1%2Fwallets%2Fx%2Fdeductions"),
    ("GET", "/wallet/v1/wallets/../../internal/v1/2pc/in-doubt"),
    ("GET", "/catalog/v1/rewards/.."),
    ("GET", "/catalog/v1/rewards/x/../../v1/rewards/x/reservations"),
    ("GET", "/health/"),
    ("GET", "/health/kafka"),
    ("POST", "/health"),
    ("HEAD", "/health"),
    # The LM-011 console and its open API stay local-only (LM-051).
    ("GET", "/console"),
    ("GET", "/static/console.html"),
    ("GET", "/static/app.js"),
    ("GET", "/static/landing.html"),
    ("GET", "/static/"),
    ("GET", "/static/../main.py"),
    ("GET", "/api/users/user-alice/wallet"),
    ("POST", "/api/redemptions"),
    ("GET", f"/api/redemptions/{UUID}"),
    # Demo API: only the guest flow's own methods and shapes.
    ("POST", "/"),
    ("POST", "/demo"),
    ("GET", "/api/guest-sessions"),
    ("PUT", "/api/guest-sessions/current"),
    ("POST", "/api/rewards"),
    ("GET", "/api/demo/redemptions"),
    ("GET", "/api/demo/redemptions/not-a-uuid"),
    ("DELETE", f"/api/demo/redemptions/{UUID}"),
    ("GET", "/demo/"),
    ("GET", "/health/web"),
    # Sign-in (LM-052): the Identity Service itself is never public.
    ("POST", "/signin"),
    ("GET", "/signin/"),
    ("GET", "/static/signin.html"),
    ("GET", "/api/auth/login-requests"),
    ("GET", "/api/auth/verify"),
    ("POST", "/api/auth/sessions"),
    ("POST", "/api/me"),
    ("GET", "/v1/auth/verify"),
    ("POST", "/v1/auth/login-requests"),
    ("GET", "/v1/me"),
    ("GET", "/v1/sessions/introspect"),
    ("GET", "/v1/operator/auth-events"),
    ("GET", "/identity/v1/me"),
    # The lab service and the Coordinators' leadership routes are never public.
    ("GET", "/leadership"),
    ("POST", "/internal/v1/leadership/step-down"),
    ("GET", "/v1/scenarios"),
    ("POST", "/v1/runs"),
    ("GET", "/lab/"),
    ("PUT", "/api/lab/access"),
    ("GET", "/api/lab/access"),
    ("DELETE", "/api/lab/runs"),
    ("GET", "/api/lab/runs/a.b"),
    ("GET", "/api/lab/runs/../../health"),
    ("POST", f"/api/lab/runs/{UUID}"),
    ("GET", "/static/lab.html"),
]


def test_coordinator_routes_go_to_the_elected_leader():
    # LM-058: both Coordinators, the first healthy one wins, and a Coordinator
    # is healthy only while /leadership answers 200 (the leader).
    (proxy,) = [d for d in SNIPPETS["coordinator_leader"] if d[0] == "reverse_proxy"]
    assert proxy[1:] == ["coordinator:8000", "coordinator-b:8000"]
    block = CADDYFILE[CADDYFILE.index("(coordinator_leader) {") :]
    block = block[: block.index("\n}\n")]
    for option in (
        "lb_policy first",
        "health_uri /leadership",
        "health_status 200",
        "lb_try_duration 10s",
    ):
        assert option in block, option
    coordinator_handles = [
        h for h in HANDLES if any("coordinator" in " ".join(d) for d in expanded(h))
    ]
    assert len(coordinator_handles) == 4
    for handle in coordinator_handles:
        assert ["import", "coordinator_leader"] in handle.directives


@pytest.mark.parametrize(("method", "path", "upstream", "upstream_path"), ALLOWED)
def test_allowed_routes_reach_the_right_service_and_path(method, path, upstream, upstream_path):
    assert route(method, path) == (upstream, upstream_path)


@pytest.mark.parametrize(("method", "path"), DENIED)
def test_everything_else_is_404(method, path):
    assert route(method, path) == 404


def test_the_last_handle_is_a_catch_all_404():
    assert HANDLES[-1].matcher is None
    assert HANDLES[-1].directives == [["respond", "404"]]


def test_every_proxied_upstream_is_a_service_api():
    upstreams = {u for h in HANDLES for d in expanded(h) if d[0] == "reverse_proxy" for u in d[1:]}
    assert upstreams == {
        "coordinator:8000",
        "coordinator-b:8000",  # LM-058: the second Coordinator
        "wallet:8001",
        "catalog:8002",
        "audit-ledger:8003",
        "web:8080",  # LM-051: landing page and guest demo
        "grafana:3000",  # behind the viewer login
        "jaeger:16686",  # behind the viewer login
        "mailpit:8025",  # LM-052 sign-in demo inbox, behind the viewer login
    }


# ---- Grafana and Jaeger, behind the viewer login ---------------------------------------

OBSERVABILITY = [
    ("GET", "/grafana/", "grafana:3000"),
    ("GET", "/grafana/d/ledgermesh-comparison", "grafana:3000"),
    ("GET", "/grafana/api/health", "grafana:3000"),
    ("POST", "/grafana/api/ds/query", "grafana:3000"),
    ("GET", "/grafana/explore", "grafana:3000"),
    ("GET", "/jaeger/", "jaeger:16686"),
    ("GET", "/jaeger/search", "jaeger:16686"),
    ("GET", "/jaeger/api/traces", "jaeger:16686"),
    ("GET", "/jaeger/static/index.js", "jaeger:16686"),
    # The failure lab's trace links (LM-058, LAB_TRACE_URL).
    ("GET", "/jaeger/trace/4bf92f3577b34da6a3ce929d0e0e4736", "jaeger:16686"),
    ("GET", "/jaeger/api/traces/4bf92f3577b34da6a3ce929d0e0e4736", "jaeger:16686"),
    # The sign-in demo inbox (LM-052): Mailpit UI and API under /inbox/.
    ("GET", "/inbox/", "mailpit:8025"),
    ("GET", "/inbox/api/v1/messages", "mailpit:8025"),
    ("GET", "/inbox/api/events", "mailpit:8025"),
    ("PUT", "/inbox/api/v1/messages", "mailpit:8025"),
    ("DELETE", "/inbox/api/v1/messages", "mailpit:8025"),
]


@pytest.mark.parametrize(("method", "path", "upstream"), OBSERVABILITY)
def test_observability_routes_need_the_viewer_login(method, path, upstream):
    assert route(method, path) == 401
    # The prefix is kept: Grafana serves from /grafana, Jaeger from /jaeger.
    assert route(method, path, login=True) == (upstream, path)


@pytest.mark.parametrize("path", ["/grafana", "/jaeger", "/inbox"])
def test_the_bare_prefixes_redirect_only_after_the_login(path):
    assert route("GET", path) == 401
    assert route("GET", path, login=True) == 308


@pytest.mark.parametrize(
    "path",
    [
        "/grafanas",
        "/grafana-x",
        "/jaegerui",
        "/jaeger.json",
        "/api/grafana/",
        "/3000",
        "/inboxes",
        "/inbox.html",
        "/8025",
    ],
)
def test_look_alike_prefixes_are_404(path):
    assert route("GET", path, login=True) == 404


@pytest.mark.parametrize(("method", "path", "upstream", "upstream_path"), ALLOWED)
def test_the_public_routes_need_no_login(method, path, upstream, upstream_path):
    assert route(method, path, login=False) == (upstream, upstream_path)


def test_the_viewer_login_is_one_bcrypt_user_from_the_environment():
    assert snippet(CADDYFILE, "viewer_login") == [
        ["basic_auth"],
        ["viewer", "{$LEDGERMESH_VIEWER_PASSWORD_HASH}"],
    ]


def handle_for(upstream: str) -> Handle:
    (handle,) = [h for h in HANDLES if ["reverse_proxy", upstream] in h.directives]
    return handle


def proxy_block(upstream: str) -> list[list[str]]:
    directives = handle_for(upstream).directives
    return directives[directives.index(["reverse_proxy", upstream]) + 1 :]


@pytest.mark.parametrize("upstream", ["grafana:3000", "jaeger:16686", "mailpit:8025"])
def test_the_login_is_checked_first_and_never_forwarded(upstream):
    # `route` keeps the written order, so the login comes before the redirect.
    assert handle_for(upstream).directives[:2] == [["route"], ["import", "viewer_login"]]
    assert ["header_up", "-Authorization"] in proxy_block(upstream)


def test_only_the_observability_routes_and_the_demo_inbox_use_the_login():
    with_login = {
        d[1]
        for h in HANDLES
        if ["import", "viewer_login"] in h.directives
        for d in h.directives
        if d[0] == "reverse_proxy"
    }
    assert with_login == {"grafana:3000", "jaeger:16686", "mailpit:8025"}


def test_grafana_gets_the_caddy_authenticated_user_only():
    # Grafana's auth.proxy trusts this header; Caddy overwrites whatever the
    # client sent with the user it authenticated.
    assert ["header_up", "X-WEBAUTH-USER", "{http.auth.user.id}"] in proxy_block("grafana:3000")
    assert not any("X-WEBAUTH-USER" in d for d in proxy_block("jaeger:16686"))


def test_no_forbidden_words_outside_comments():
    code = "\n".join(strip_comments(CADDYFILE))
    for word in (
        "internal/",
        "deductions",
        "refunds",
        "prepare",
        "commit",
        "abort",
        "reservations",
        "releases",
        "fulfillments",
        "audit-events",
        "guest-wallets",
        "kafka",
        "-db:",
        "2019",
    ):
        assert word not in code.replace("admin localhost:2019", ""), word


def test_tls_and_http3_settings():
    lines = strip_comments(CADDYFILE)
    assert "tls {$LEDGERMESH_TLS}" in lines
    assert "protocols h1 h2" in lines  # TCP only; the firewall does not allow UDP
    assert "admin localhost:2019" in lines
