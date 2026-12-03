"""MongoDB replica set + per-node direct clients (for hedged reads and lag monitoring)."""

import asyncio
from datetime import timezone
import time
from typing import Any

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase
from pymongo import ReadPreference, WriteConcern

from hotpath.config import Settings, parse_direct_node_uris
from hotpath.metrics import MONGO_REPLICATION_LAG


class MongoManager:
    """Manages RS Motor client and per-node direct Motor clients (via Toxiproxy when configured)."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.rs_client = AsyncIOMotorClient(
            settings.mongo_uri,
            serverSelectionTimeoutMS=2000,
            connectTimeoutMS=1500,
            socketTimeoutMS=2000,
            retryWrites=True,
        )
        self.db: AsyncIOMotorDatabase = self.rs_client[settings.mongo_db]

        self.node_uris = parse_direct_node_uris(settings.direct_node_uris)
        self.direct_clients: dict[str, AsyncIOMotorClient] = {}
        for node_name, uri in self.node_uris.items():
            self.direct_clients[node_name] = AsyncIOMotorClient(
                uri,
                directConnection=True,
                serverSelectionTimeoutMS=500,
                connectTimeoutMS=500,
                socketTimeoutMS=1000,
            )

        self.primary_node: str | None = None
        self.secondary_nodes: list[str] = []
        self._lag_task: asyncio.Task | None = None

    def get_collection_for_node(
        self, node_name: str, coll_name: str, *, secondary_ok: bool = True
    ) -> Any:
        client = self.direct_clients.get(node_name)
        if client is None:
            pref = ReadPreference.SECONDARY_PREFERRED if secondary_ok else ReadPreference.PRIMARY
            return self.db.get_collection(coll_name, read_preference=pref)
        pref = ReadPreference.PRIMARY_PREFERRED if secondary_ok else ReadPreference.PRIMARY
        return client[self.settings.mongo_db].get_collection(coll_name, read_preference=pref)

    def get_write_collection(self, coll_name: str, w: str | int = "majority") -> Any:
        wc = WriteConcern(w=w, wtimeout=1500)
        return self.db.get_collection(coll_name, write_concern=wc)

    async def refresh_topology_and_lag(self) -> dict[str, float]:
        """Inspect `replSetGetStatus` to track current primary, secondaries, and replication lag."""
        lags: dict[str, float] = {}
        try:
            status = await self.rs_client.admin.command("replSetGetStatus")
            members = status.get("members", [])
            primary_optime = None
            primary_name = None
            secondaries: list[str] = []

            for m in members:
                name = m.get("name", "")
                state_str = m.get("stateStr", "")
                if state_str == "PRIMARY":
                    primary_name = name
                    primary_optime = m.get("optimeDate")
                elif state_str == "SECONDARY" and m.get("health", 0) == 1:
                    secondaries.append(name)

            if primary_name:
                self.primary_node = primary_name
            self.secondary_nodes = secondaries

            if primary_optime is not None:
                if primary_optime.tzinfo is None:
                    primary_optime = primary_optime.replace(tzinfo=timezone.utc)
                for m in members:
                    name = m.get("name", "")
                    optime = m.get("optimeDate")
                    if optime is not None:
                        if optime.tzinfo is None:
                            optime = optime.replace(tzinfo=timezone.utc)
                        lag_s = max(0.0, (primary_optime - optime).total_seconds())
                        lags[name] = lag_s
                        MONGO_REPLICATION_LAG.labels(member=name).set(lag_s)
        except Exception:
            # Fallback: try direct clients to discover primary/secondaries if RS monitor momentarily errors
            for node_name, client in self.direct_clients.items():
                try:
                    hello = await asyncio.wait_for(client.admin.command("hello"), timeout=0.4)
                    if hello.get("isWritablePrimary"):
                        self.primary_node = node_name
                    elif hello.get("secondary"):
                        if node_name not in self.secondary_nodes:
                            self.secondary_nodes.append(node_name)
                except Exception:
                    pass
        return lags

    def pick_read_targets(self) -> tuple[str | None, str | None]:
        """Return `(primary_or_first_node, alternate_replica_node)` for primary & hedged reads."""
        nodes = list(self.direct_clients.keys())
        if not nodes:
            return None, None
        primary = self.primary_node if self.primary_node in self.direct_clients else nodes[0]
        secondaries = [n for n in self.secondary_nodes if n in self.direct_clients and n != primary]
        if secondaries:
            # Rotate deterministically by current second to spread load across secondaries
            idx = int(time.time() * 10) % len(secondaries)
            alt = secondaries[idx]
        else:
            others = [n for n in nodes if n != primary]
            alt = others[0] if others else primary
        return primary, alt

    async def start_monitor(self) -> None:
        await self.refresh_topology_and_lag()
        self._lag_task = asyncio.create_task(self._monitor_loop())

    async def _monitor_loop(self) -> None:
        while True:
            await asyncio.sleep(2.0)
            await self.refresh_topology_and_lag()

    async def ensure_indexes(self) -> None:
        memories = self.db["memories"]
        facts = self.db["facts"]
        await memories.create_index([("agent_id", 1), ("created_at", -1), ("importance", 1)], name="idx_agent_created_imp")
        await memories.create_index([("agent_id", 1), ("session_id", 1), ("created_at", -1)], name="idx_agent_session_created")
        await memories.create_index([("agent_id", 1), ("metadata.topic", 1), ("created_at", -1)], name="idx_agent_topic_created")
        await memories.create_index([("expires_at", 1)], expireAfterSeconds=0, name="idx_memories_ttl")
        await facts.create_index([("agent_id", 1), ("key", 1)], unique=True, name="idx_facts_agent_key")

    async def close(self) -> None:
        if self._lag_task is not None:
            self._lag_task.cancel()
            try:
                await self._lag_task
            except asyncio.CancelledError:
                pass
        self.rs_client.close()
        for c in self.direct_clients.values():
            c.close()
