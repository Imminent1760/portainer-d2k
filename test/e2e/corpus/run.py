#!/usr/bin/env python3
"""Real-world compose apps run end to end against d2k's standalone instance.

Each app in CORPUS is a published compose project (image: only, pinned tags)
kept at test/e2e/corpus/<app>/compose.yaml, with its source noted in the
file. For each app this script drives the lifecycle a real user would:

    up -d, wait, check it works (HTTP, or a write and read back)
    logs / ps / exec
    down, up again, check the data is still there
    up -d after a label change, check the container was recreated and still works
    down -v, check every object d2k created is gone

Usage:
    test/e2e/corpus/run.py            every app
    test/e2e/corpus/run.py n8n minio  only the named apps (directory names)
"""
import http.cookiejar
import json
import os
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
E2E = os.path.dirname(HERE)
CONTEXT = os.environ.get("CONTEXT", "kind-d2k")
STANDALONE = os.environ.get("STANDALONE", "tcp://localhost:31112")
PKI = os.environ.get("PKI", os.path.join(E2E, ".pki", "client"))
NS = "d2k"
ENV = dict(os.environ, DOCKER_HOST=STANDALONE, DOCKER_TLS_VERIFY="1", DOCKER_CERT_PATH=PKI)
# COMPOSE_CMD picks the compose binary/plugin invocation: "docker compose" (default, the
# CLI plugin) or a standalone binary such as a pinned docker-compose release, e.g.
# COMPOSE_CMD=/path/to/docker-compose-v2.40.3 (no "compose" subcommand for a standalone binary).
COMPOSE = shlex.split(os.environ.get("COMPOSE_CMD", "docker compose"))


def sh(*args, timeout=60, env=ENV, cwd=None):
    return subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)


def compose(cwd, project, *args, timeout=240, env=ENV):
    return sh(*COMPOSE, "-p", project, *args, cwd=cwd, timeout=timeout, env=env)


def kubectl(*args, timeout=60):
    return sh("kubectl", "--context", CONTEXT, *args, env=os.environ.copy(), timeout=timeout)


def eventually(timeout, fn, interval=3):
    """Retry fn() (returns truthy/falsy) until it succeeds or timeout elapses."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            if fn():
                return True
        except Exception as e:
            last = e
        time.sleep(interval)
    if last:
        print(f"         last error: {last}")
    return False


def http_get(port, path, timeout=5):
    req = urllib.request.Request(f"http://localhost:{port}{path}", headers={"User-Agent": "corpus"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read().decode("utf-8", "replace")


def http_ok(port, path, want, timeout=5):
    try:
        status, body = http_get(port, path, timeout)
        return status < 500 and want in body
    except (urllib.error.URLError, ConnectionError, TimeoutError, OSError):
        return False


def http_with_jar(port, path, cookiejar, fields=None, timeout=10):
    """GET (fields=None) or POST, through a cookiejar an earlier call's Set-Cookie
    feeds into the next call's request -- a real browser's session, not one isolated
    request each time."""
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cookiejar))
    data = urllib.parse.urlencode(fields).encode() if fields is not None else None
    req = urllib.request.Request(f"http://localhost:{port}{path}", data=data, headers={"User-Agent": "corpus"})
    with opener.open(req, timeout=timeout) as r:
        return r.status, r.geturl(), r.read().decode("utf-8", "replace")


class PortForward:
    """A published port becomes a LoadBalancer Service, which a bare kind cluster never
    assigns an external IP to (no cloud load balancer), so the app's host:// ports are not
    reachable from the test runner the way they would be on real Docker. `kubectl
    port-forward` to the pod reaches the app the same way a real operator would from outside
    the cluster, and does not depend on kind's node-to-host port mapping.

    `compose up -d` returns as soon as the container is created, well before its pod is
    Running (docker compose does not wait for a health check unless the service declares
    one). `kubectl port-forward deploy/<x>` run right after that exits immediately with
    "pod is not running. Current status=Pending" instead of waiting, so a single attempt
    started too early fails for good. Retry starting it until the deadline.

    A compose "Recreate" (e.g. after a label change) makes a Deployment/Service that keep
    whatever throwaway name docker compose's create-then-rename dance first gave them --
    `docker rename` only patches an annotation (internal/adapter/container.go
    RenameContainer), it never renames the Deployment -- so `<project>-<service>-1` can
    stop existing even though `docker ps` still shows the container by that name. Resolve
    the target by the compose labels a rename never touches instead of assuming the name."""

    def __init__(self, project, service, local_port, remote_port, ready_timeout=90):
        self.project, self.service = project, service
        self.local_port, self.remote_port = local_port, remote_port
        self.ready_timeout = ready_timeout
        self.proc = None

    def _resolve(self):
        out = kubectl("-n", NS, "get", "deploy", "-l",
                      f"com.docker.compose.project={self.project},com.docker.compose.service={self.service}",
                      "-o", "name")
        if out.returncode:
            raise RuntimeError(out.stderr)
        names = out.stdout.split()
        if len(names) > 1:
            raise RuntimeError(f"ambiguous deployment for {self.project}/{self.service}: {names}")
        return names[0] if names else f"deploy/{self.project}-{self.service}-1"

    def _spawn(self):
        target = self._resolve()
        self.proc = subprocess.Popen(
            ["kubectl", "--context", CONTEXT, "-n", NS, "port-forward", target,
             "--address", "127.0.0.1", f"{self.local_port}:{self.remote_port}"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def __enter__(self):
        deadline = time.time() + self.ready_timeout
        while True:
            self._spawn()
            while self.proc.poll() is None and not self._listening() and time.time() < deadline:
                time.sleep(0.5)
            if self.proc.poll() is None or time.time() >= deadline:
                return self  # listening, or out of time either way
            time.sleep(1)  # the forward exited (pod not Running yet) -- retry it

    def ensure_up(self):
        """kubectl port-forward exits -- not just logs and keeps going -- the moment a
        proxied connection fails while the app inside is still starting up ("lost
        connection to pod"), so the forward can die well before the app, and well before
        a caller polling it for up to an app's whole startup budget would expect. Callers
        doing their own polling loop call this each iteration to respawn it."""
        if self.proc.poll() is not None:
            self._spawn()

    def _listening(self):
        try:
            with urllib.request.urlopen(f"http://localhost:{self.local_port}/", timeout=1):
                pass
            return True
        except urllib.error.HTTPError:
            return True  # any HTTP response means the forward is up
        except (urllib.error.URLError, ConnectionError, TimeoutError, OSError):
            return False

    def __exit__(self, *exc):
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


class Result:
    def __init__(self, app):
        self.app = app
        self.steps = []  # (name, ok, detail)

    def step(self, name, ok, detail=""):
        self.steps.append((name, ok, detail))
        mark = "PASS" if ok else "FAIL"
        print(f"  {mark}  {name}" + (f": {detail}" if detail and not ok else ""))
        return ok

    @property
    def failed(self):
        return any(not ok for _, ok, _ in self.steps)


# ---------------------------------------------------------------- apps

def default_recreate(app, r):
    """Flip the corpus.mark label on the main service and confirm it is still reachable."""
    if not app.get("main_service") or not app.get("http"):
        return
    with open(os.path.join(app["dir"], "compose.yaml")) as f:
        original = f.read()
    changed = original.replace('corpus.mark: "v1"', 'corpus.mark: "v2"', 1)
    if changed == original:
        return
    path = os.path.join(app["dir"], "compose.yaml")
    name = f"{app['project']}-{app['main_service']}-1"
    before = container_id(name)
    try:
        with open(path, "w") as f:
            f.write(changed)
        up = compose(app["dir"], app["project"], "up", "-d", env=dict(ENV, **app.get("env", {})))
        if r.step("compose up after a label change", up.returncode == 0, up.stderr):
            r.step("service container identity changed", before != container_id(name))
            check_http(r, app["project"], app["http"], app["up_timeout"], "after the recreate")
    finally:
        with open(path, "w") as f:
            f.write(original)


# Each http entry is (service, local_port, remote_port, path, want): local_port is only
# the kubectl port-forward's local end (see PortForward); it need not match the compose
# file's published port, since a bare kind cluster never routes a LoadBalancer Service's
# port to the host (no cloud load balancer assigns it an external IP).
CORPUS = [
    dict(name="wordpress-mysql", dir=os.path.join(HERE, "wordpress-mysql"), project="corpus-wp",
         main_service="wordpress", services=["wordpress", "db"],
         http=[("wordpress", 18180, 80, "/wp-login.php", "user_login")], up_timeout=420),
    dict(name="gitea-postgres", dir=os.path.join(HERE, "gitea-postgres"), project="corpus-gitea",
         main_service="gitea", services=["gitea", "db"],
         http=[("gitea", 18181, 3000, "/api/v1/version", "version")], up_timeout=180),
    dict(name="nextcloud", dir=os.path.join(HERE, "nextcloud"), project="corpus-nc",
         main_service="nextcloud", services=["nextcloud", "db", "redis"],
         http=[("nextcloud", 18182, 80, "/status.php", '"installed":true')], up_timeout=300),
    dict(name="prometheus-grafana", dir=os.path.join(HERE, "prometheus-grafana"), project="corpus-promgraf",
         main_service="grafana", services=["prometheus", "grafana"],
         http=[("prometheus", 18183, 9090, "/-/ready", "Ready"),
               ("grafana", 18184, 3000, "/api/health", '"database": "ok"')], up_timeout=120),
    dict(name="traefik-whoami", dir=os.path.join(HERE, "traefik-whoami"), project="corpus-traefik",
         main_service="whoami", services=["traefik", "whoami"],
         http=[("traefik", 18185, 80, "/", "Hostname:")], up_timeout=60,
         # traefik/whoami:v1.10 is a scratch image with no shell or coreutils; exec into
         # traefik (alpine-based) instead, same as a real operator would have to.
         exec_service="traefik"),
    dict(name="paperless-ngx", dir=os.path.join(HERE, "paperless-ngx"), project="corpus-paperless",
         main_service="webserver", services=["webserver", "db", "broker"],
         http=[("webserver", 18187, 8000, "/api/", "correspondents")], up_timeout=300),
    dict(name="n8n-postgres", dir=os.path.join(HERE, "n8n-postgres"), project="corpus-n8n",
         main_service="n8n", services=["n8n", "db"],
         http=[("n8n", 18188, 5678, "/healthz", '"status":"ok"')], up_timeout=180),
    dict(name="uptime-kuma", dir=os.path.join(HERE, "uptime-kuma"), project="corpus-kuma",
         main_service="uptime-kuma", services=["uptime-kuma"],
         http=[("uptime-kuma", 18189, 3001, "/", "Uptime Kuma")], up_timeout=120),
    dict(name="minio", dir=os.path.join(HERE, "minio"), project="corpus-minio",
         main_service="minio", services=["minio", "init"],
         http=[("minio", 18190, 9000, "/minio/health/live", "")], up_timeout=120),
    dict(name="ghost-mysql", dir=os.path.join(HERE, "ghost-mysql"), project="corpus-ghost",
         main_service="ghost", services=["ghost", "db"],
         http=[("ghost", 18192, 2368, "/", "Ghost")], up_timeout=420),
    dict(name="secrets-configs", dir=os.path.join(HERE, "secrets-configs"), project="corpus-secrets",
         main_service="app", services=["app"],
         http=[("app", 18193, 80, "/health", "ok")], up_timeout=60,
         env={"API_TOKEN": "s3cret-token"}, secret_check=("app", 18193, 80, "/token", "s3cret-token")),
    dict(name="migrate-once", dir=os.path.join(HERE, "migrate-once"), project="corpus-migrate",
         main_service="app", services=["migrate", "app"], http=[], up_timeout=60),
    dict(name="metabase-postgres", dir=os.path.join(HERE, "metabase-postgres"), project="corpus-metabase",
         main_service="metabase", services=["metabase", "db"],
         http=[("metabase", 18194, 3000, "/api/health", '"status":"ok"')], up_timeout=240),
]


def check_http(r, project, app_http, timeout, label):
    ok = True
    for service, local_port, remote_port, path, want in app_http:
        with PortForward(project, service, local_port, remote_port) as pf:
            def probe(p=local_port, h=path, w=want, pf=pf):
                pf.ensure_up()
                return http_ok(p, h, w)
            this_ok = eventually(timeout, probe)
        ok = r.step(f"{label}: {path} answers as expected", this_ok) and ok
    return ok


WP_ADMIN = dict(user="admin", password="CorpusPass123!", email="admin@example.com")


def provision_wordpress(r, project, http_entry, timeout, install=True):
    """A fresh wordpress image is never installed: wp-login.php redirects to the
    install wizard until someone completes it, exactly like a real user's first visit.
    Drive that wizard the way a browser would, so later checks see a working site
    (and can log in), not a perpetual installer redirect."""
    service, local_port, remote_port, _, _ = http_entry
    jar = http.cookiejar.CookieJar()

    def install_and_login(pf):
        pf.ensure_up()
        _, url, _ = http_with_jar(local_port, "/wp-login.php", jar)
        if "/install.php" in url:
            if not install:
                return False
            http_with_jar(local_port, "/wp-admin/install.php?step=1", jar, {"language": "en_US"})
            http_with_jar(local_port, "/wp-admin/install.php?step=2", jar, {
                "weblog_title": "Corpus Test", "user_name": WP_ADMIN["user"],
                "admin_password": WP_ADMIN["password"], "admin_password2": WP_ADMIN["password"],
                "pw_weak": "1", "admin_email": WP_ADMIN["email"],
                "Submit": "Install WordPress", "language": "",
            })
        # wp-login.php refuses to log in without the wordpress_test_cookie a plain GET
        # of the login page sets first -- a real browser always has it by the time it
        # submits the form.
        http_with_jar(local_port, "/wp-login.php", jar)
        _, url, _ = http_with_jar(local_port, "/wp-login.php", jar, {
            "log": WP_ADMIN["user"], "pwd": WP_ADMIN["password"], "wp-submit": "Log In",
            "redirect_to": f"http://localhost:{local_port}/wp-admin/", "testcookie": "1",
        })
        return urllib.parse.urlparse(url).path.startswith("/wp-admin/") and "/install.php" not in url and "/upgrade.php" not in url

    with PortForward(project, service, local_port, remote_port) as pf:
        ok = eventually(timeout, lambda: install_and_login(pf))
    r.step("WordPress admin login" if install else "WordPress original admin can still log in", ok)


def compose_services(result):
    if result.returncode:
        raise RuntimeError(result.stderr or "compose ps failed")
    raw = result.stdout.strip()
    rows = json.loads(raw) if raw.startswith("[") else [json.loads(line) for line in raw.splitlines() if line.strip()]
    return sorted(row["Service"] for row in rows)


def managed_objects():
    out = kubectl("-n", NS, "get", "deploy,rs,pod,svc,pvc,secret,configmap",
                  "-l", "d2k.portainer.io/managed-by=d2k", "-o", "json")
    if out.returncode:
        raise RuntimeError(out.stderr or "kubectl object inventory failed")
    return {(item["kind"], item["metadata"]["name"], item["metadata"]["uid"])
            for item in json.loads(out.stdout)["items"]}


def container_id(name):
    result = sh("docker", "inspect", "--format", "{{.Id}}", name)
    if result.returncode or not result.stdout.strip():
        raise RuntimeError(result.stderr or f"missing container identity: {name}")
    return result.stdout.strip()


def exec_equals(name, expected, *args):
    result = sh("docker", "exec", name, *args)
    return result.returncode == 0 and result.stdout.strip() == expected


def run_app(app):
    r = Result(app["name"])
    print(f"== {app['name']} ({app['project']})")
    dir_, project = app["dir"], app["project"]
    baseline = None
    try:
        baseline = managed_objects()
        run_app_body(app, r, dir_, project, baseline)
    except subprocess.TimeoutExpired as e:
        output = (e.stderr or b"") + (e.stdout or b"")
        r.step(f"timed out: {e.cmd}", False, f"{e}\n{output[-2000:].decode('utf-8', 'replace')}")
    except Exception as e:
        r.step(f"crashed: {type(e).__name__}", False, str(e))
    finally:
        if baseline is not None:
            if r.failed:
                try:
                    print(compose(dir_, project, "logs", "--tail", "100", timeout=30,
                                  env=dict(ENV, **app.get("env", {}))).stdout)
                except subprocess.TimeoutExpired:
                    print("  diagnostic log retrieval timed out")
            try:
                cleanup = compose(dir_, project, "down", "-v", "-t", "5", timeout=90,
                                  env=dict(ENV, **app.get("env", {})))
                if cleanup.returncode != 0:
                    r.step("cleanup down -v", False, cleanup.stderr.strip()[-1000:])
                else:
                    r.step("all newly created managed objects removed",
                           eventually(60, lambda: not managed_objects() - baseline))
            except Exception as e:
                r.step("cleanup verification", False, str(e))
    return r


def run_app_body(app, r, dir_, project, baseline):
    env = dict(ENV, **app.get("env", {}))

    up = sh(*COMPOSE, "-p", project, "up", "-d", cwd=dir_, env=env, timeout=app["up_timeout"] + 30)
    if not r.step("compose up", up.returncode == 0, (up.stdout + up.stderr)[-800:]):
        return

    if app["name"] == "wordpress-mysql":
        provision_wordpress(r, project, app["http"][0], app["up_timeout"])

    check_http(r, project, app["http"], app["up_timeout"], "HTTP")

    marker = str(time.time_ns())
    marker_name = f"{project}-{app['main_service']}-1"
    marker_read = None
    if app["name"] == "minio":
        def init_done():
            logs = compose(dir_, project, "logs", "init", env=env)
            return logs.returncode == 0 and "init-done" in logs.stdout
        r.step("mc init job created the bucket", eventually(60, init_done))
        result = sh("docker", "exec", marker_name, "sh", "-c",
                    'mc alias set probe http://127.0.0.1:9000 minioadmin minioadmin >/dev/null && printf "%s" "$1" | mc pipe probe/corpus-bucket/d2k-probe',
                    "sh", marker)
        r.step("write S3 persistence marker", result.returncode == 0, result.stderr)
        marker_read = ("sh", "-c", "mc alias set probe http://127.0.0.1:9000 minioadmin minioadmin >/dev/null && mc cat probe/corpus-bucket/d2k-probe")

    if app["name"] == "migrate-once":
        r.step("the app only started after the migration completed",
               eventually(60, lambda: exec_equals(marker_name, "done", "cat", "/shared/migrated")))
        result = sh("docker", "exec", marker_name, "sh", "-c",
                    'printf "%s" "$1" >/shared/d2k-probe', "sh", marker)
        r.step("write shared-volume persistence marker", result.returncode == 0, result.stderr)
        marker_read = ("cat", "/shared/d2k-probe")

    if "secret_check" in app:
        service, local_port, remote_port, path, want = app["secret_check"]
        with PortForward(project, service, local_port, remote_port) as pf:
            def probe(p=local_port, h=path, w=want, pf=pf):
                pf.ensure_up()
                return http_ok(p, h, w)
            r.step("the secret from `environment` reached the container", eventually(30, probe))

    # -a: a one-shot init/migration service (restart: "no", already exited 0) is exactly
    # as real `docker compose ps` without it would drop it, not a d2k thing to check for.
    ps = compose(dir_, project, "ps", "-a", "--format", "json")
    r.step("compose ps lists exactly the project's services", compose_services(ps) == sorted(app["services"]), ps.stdout)

    logs = compose(dir_, project, "logs", app["main_service"])
    r.step("compose logs returns output", logs.returncode == 0 and bool(logs.stdout.strip() or logs.stderr.strip()), logs.stderr)

    exec_ctr = f"{project}-{app.get('exec_service', app['main_service'])}-1"
    ex = sh("docker", "exec", exec_ctr, "sh", "-c", "echo corpus-exec-ok")
    r.step("exec runs in the main service's container", ex.returncode == 0 and "corpus-exec-ok" in ex.stdout)

    claims = {obj for obj in managed_objects() - baseline if obj[0] == "PersistentVolumeClaim"}
    down = compose(dir_, project, "down", "-t", "5", timeout=90, env=env)
    if not r.step("compose down", down.returncode == 0, down.stderr):
        return

    r.step("compose down keeps original claims and removes workload controllers",
           eventually(60, lambda: claims <= managed_objects() and
                      not any(obj[0] in {"Deployment", "ReplicaSet", "Pod"}
                              for obj in managed_objects() - baseline)))

    up2 = compose(dir_, project, "up", "-d", timeout=app["up_timeout"] + 30, env=env)
    if not r.step("compose up again", up2.returncode == 0, up2.stderr):
        return
    r.step("persistent claim identities survived down/up",
           claims == {obj for obj in managed_objects() - baseline if obj[0] == "PersistentVolumeClaim"})
    check_http(r, project, app["http"], app["up_timeout"], "HTTP after down/up")
    if app["name"] == "wordpress-mysql":
        provision_wordpress(r, project, app["http"][0], app["up_timeout"], install=False)
    if marker_read is not None:
        r.step("original persistence marker survived down/up",
               eventually(60, lambda: exec_equals(marker_name, marker, *marker_read)))

    default_recreate(app, r)
    r.step("persistent claim identities survived recreate",
           claims == {obj for obj in managed_objects() - baseline if obj[0] == "PersistentVolumeClaim"})


def main(argv):
    unknown = set(argv) - {a["name"] for a in CORPUS}
    if unknown:
        print(f"unknown apps: {', '.join(sorted(unknown))}", file=sys.stderr)
        return 2
    apps = [a for a in CORPUS if not argv or a["name"] in argv]
    if not apps:
        print("no matching app", file=sys.stderr)
        return 2
    results = [run_app(a) for a in apps]
    print()
    failed = [r.app for r in results if r.failed]
    for r in results:
        print(f"{'FAIL' if r.failed else 'PASS'}  {r.app}")
    if failed:
        print(f"\n{len(failed)} app(s) broke: {', '.join(failed)}")
        return 1
    print(f"\nall {len(results)} app(s) work")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
