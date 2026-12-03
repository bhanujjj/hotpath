"""Host-side MongoDB replica-set helpers using directConnection over mapped localhost ports."""

import time
from pymongo import MongoClient
from pymongo.errors import PyMongoError

NODE_PORTS = {
    "mongo1:27017": 27017,
    "mongo2:27017": 27018,
    "mongo3:27017": 27019,
}
TOXIPROXY_PORTS = {
    "mongo1:27017": 27117,
    "mongo2:27017": 27118,
    "mongo3:27017": 27119,
}


def direct_uri(port: int) -> str:
    return f"mongodb://localhost:{port}/?directConnection=true"


def discover_primary(timeout_ms: int = 800) -> tuple[str, int]:
    """Return `(node_name, host_port)` of the current writable primary."""
    for node_name, port in NODE_PORTS.items():
        client = MongoClient(
            direct_uri(port),
            directConnection=True,
            serverSelectionTimeoutMS=timeout_ms,
            connectTimeoutMS=timeout_ms,
            socketTimeoutMS=timeout_ms,
        )
        try:
            hello = client.admin.command("hello")
            if hello.get("isWritablePrimary"):
                return node_name, port
        except PyMongoError:
            pass
        finally:
            client.close()
    raise RuntimeError("No writable primary found on localhost:27017-27019")


def get_primary_client(timeout_ms: int = 2500) -> MongoClient:
    _, port = discover_primary(timeout_ms=min(timeout_ms, 1000))
    return MongoClient(
        direct_uri(port),
        directConnection=True,
        serverSelectionTimeoutMS=timeout_ms,
        connectTimeoutMS=timeout_ms,
        socketTimeoutMS=timeout_ms,
        retryWrites=False,
    )


def wait_for_primary(timeout_s: float = 30.0) -> tuple[str, int]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            return discover_primary(timeout_ms=600)
        except Exception:
            time.sleep(0.25)
    raise TimeoutError("Timed out waiting for replica set primary")


def wait_for_all_healthy(timeout_s: float = 45.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for port in NODE_PORTS.values():
            c = MongoClient(direct_uri(port), directConnection=True, serverSelectionTimeoutMS=600)
            try:
                st = c.admin.command("replSetGetStatus")
                members = st.get("members", [])
                healthy = [
                    m for m in members if m.get("health") == 1 and m.get("stateStr") in ("PRIMARY", "SECONDARY")
                ]
                primaries = [m for m in members if m.get("stateStr") == "PRIMARY"]
                if len(healthy) == 3 and len(primaries) == 1:
                    return
            except Exception:
                pass
            finally:
                c.close()
        time.sleep(0.4)
    raise TimeoutError("Replica set did not recover all 3 healthy members")


def restore_mongo1_primary(timeout_s: float = 45.0) -> None:
    wait_for_all_healthy(timeout_s=timeout_s)
    deadline = time.monotonic() + timeout_s
    last_stepdown = 0.0
    while time.monotonic() < deadline:
        try:
            node_name, port = discover_primary(timeout_ms=700)
            if node_name == "mongo1:27017":
                probe = MongoClient(direct_uri(port), directConnection=True, serverSelectionTimeoutMS=1500)
                try:
                    probe["hotpath"]["_probe"].replace_one(
                        {"_id": "ready"}, {"_id": "ready", "ts": time.time()}, upsert=True
                    )
                    time.sleep(1.0)
                    n2, _ = discover_primary(timeout_ms=700)
                    if n2 == "mongo1:27017":
                        return
                finally:
                    probe.close()
            elif time.monotonic() - last_stepdown > 4.0:
                last_stepdown = time.monotonic()
                c = MongoClient(direct_uri(port), directConnection=True, serverSelectionTimeoutMS=1500)
                try:
                    c.admin.command("replSetStepDown", 10, force=True)
                except Exception:
                    pass
                finally:
                    c.close()
        except Exception:
            pass
        time.sleep(0.5)
    raise TimeoutError("Failed to restore mongo1:27017 as PRIMARY")
