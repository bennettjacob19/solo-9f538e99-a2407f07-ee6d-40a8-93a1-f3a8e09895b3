"""NFSv3 write-back drill on a single-file export, with a bounded dirty cache.

Simulates an NFSv3 server whose "disk" is one local file:

  - WRITE(UNSTABLE) lands in an in-memory dirty-block cache only. The cache
    holds at most ``cache_limit`` *distinct* block numbers: writing the same
    block again overwrites its one slot instead of consuming another.
  - When a new block arrives at a full cache, the oldest dirty block is
    flushed to disk first (eviction) to free a slot; if the cache limit is 0
    the just-written block itself is forced straight to disk. A WRITE reply
    therefore reports the *actual* landing state: UNSTABLE (still cached) or
    FILE_SYNC (already on disk), including the list of blocks evicted to make
    room.
  - POST /nfs/cache-limit adjusts the cap online. Lowering the cap below the
    current dirty-block count only registers a desired (pending) cap; it takes
    effect once the dirty count has dropped to within the new cap. With
    drain=true the server additionally tries to flush enough old blocks to
    shrink immediately; a flush failure fails the whole adjustment and leaves
    the previous cap in place.
  - COMMIT(block range) flushes dirty blocks in [from_block, to_block) with
    one fsync and marks them persisted. Blocks forced to disk early (eviction
    or a stable WRITE) are also confirmed by a later COMMIT while the write
    verifier is unchanged; re-sending the same COMMIT confirms them again. A
    fresh UNSTABLE write to a confirmed block invalidates that confirmation
    until the newest content is flushed.
  - /stats reports the effective cap, the pending desired cap and the current
    cache usage alongside the dirty/persisted block lists.
  - /admin/fault injects disk flush failures. On failure the current WRITE or
    cap adjustment is rejected and no cache state changes; previously cached,
    unflushed blocks remain dirty and can still be committed after the fault
    is cleared.
  - /admin/restart simulates a reboot: uncommitted writes are lost and the
    8-byte write verifier (writeverf3) is regenerated.
"""
from __future__ import annotations

import os
import secrets
import threading
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

BLOCK_SIZE = int(os.environ.get("BLOCK_SIZE", "128"))
CACHE_LIMIT = int(os.environ.get("CACHE_LIMIT", "64"))
DATA_FILE = Path(os.environ.get("DATA_FILE", "data/export.bin"))
MAX_BLOCKS = 1 << 16
STABLE_HOWS = {"UNSTABLE", "DATA_SYNC", "FILE_SYNC"}


def new_verifier() -> str:
    """NFSv3 writeverf3 is 8 bytes; regenerated on every (re)boot."""
    return secrets.token_hex(8)


class DiskFlushError(OSError):
    """Raised when the simulated disk refuses a flush (fault injection)."""


class NFSServer:
    """Bounded in-memory write-back cache in front of one local file."""

    def __init__(self, path: Path, block_size: int, cache_limit: int) -> None:
        self.path = path
        self.block_size = block_size
        # dirty block_no -> {"data": bytes, "verifier": str}; dict order is
        # insertion order, used to pick the oldest block for eviction.
        self.dirty: dict[int, dict[str, object]] = {}
        # block_no -> verifier under which its *latest* content reached disk.
        # A newer UNSTABLE write removes the entry until the next flush.
        self.persisted: dict[int, str] = {}
        self.effective_limit = cache_limit
        self.desired_limit: int | None = None  # pending lower cap
        self.verifier = new_verifier()
        self.boot = 1
        self.flush_fault = False  # injected disk failure switch
        # simulator metrics (kept across simulated reboots on purpose)
        self.requests = 0
        self.writes = 0
        self.commits = 0
        self.reads = 0
        self.syncs = 0
        self.evictions = 0
        self.limit_adjustments = 0
        self.lock = threading.Lock()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)

    # ----- helpers (caller must hold self.lock) -----

    def _flush_blocks(self, blocks: dict[int, bytes]) -> None:
        """Write blocks to the export file with one fsync.

        Raises DiskFlushError without touching any state when a disk fault is
        injected or the real write fails.
        """
        if self.flush_fault:
            raise DiskFlushError("simulated disk flush failure")
        try:
            with open(self.path, "r+b") as f:
                for blk, data in blocks.items():
                    f.seek(blk * self.block_size)
                    f.write(data)
                f.flush()
                os.fsync(f.fileno())
        except OSError as exc:  # real I/O failure: same contract as injection
            raise DiskFlushError(str(exc)) from exc
        self.syncs += 1  # one sync-to-disk per flushed batch

    def _evict_oldest(self) -> int:
        """Flush the oldest dirty block to disk and free its cache slot."""
        block_no = next(iter(self.dirty))
        entry = self.dirty[block_no]
        self._flush_blocks({block_no: entry["data"]})  # may raise
        del self.dirty[block_no]
        self.persisted[block_no] = entry["verifier"]  # type: ignore[assignment]
        self.evictions += 1
        return block_no

    def _apply_due_limit(self) -> None:
        """Adopt the pending desired cap once usage fits inside it."""
        if (
            self.desired_limit is not None
            and len(self.dirty) <= self.desired_limit
        ):
            self.effective_limit = self.desired_limit
            self.desired_limit = None

    def _cache_view(self) -> dict:
        return {
            "limit": self.effective_limit,
            "desired_limit": self.desired_limit,
            "used": len(self.dirty),
        }

    # ----- NFS operations -----

    def write(self, block_no: int, data: bytes, stable_how: str) -> dict:
        with self.lock:
            self.requests += 1
            self.writes += 1
            evicted: list[int] = []
            if stable_how == "UNSTABLE":
                if block_no in self.dirty:
                    # repeated write to one block: overwrite the single slot,
                    # never allocate a second one
                    self.dirty[block_no] = {
                        "data": data,
                        "verifier": self.verifier,
                    }
                else:
                    # reserve-then-shrink: if an eviction flush fails the
                    # insert is rolled back so a failed WRITE changes nothing
                    self.dirty[block_no] = {
                        "data": data,
                        "verifier": self.verifier,
                    }
                    self.persisted.pop(block_no, None)
                    self._apply_due_limit()
                    try:
                        while len(self.dirty) > self.effective_limit:
                            evicted.append(self._evict_oldest())
                    except DiskFlushError:
                        self.dirty.pop(block_no, None)
                        raise
                    # eviction itself may have shrunk usage into the pending cap
                    self._apply_due_limit()
                committed = (
                    "UNSTABLE" if block_no in self.dirty else "FILE_SYNC"
                )
            else:  # DATA_SYNC / FILE_SYNC: straight to disk
                self._flush_blocks({block_no: data})  # may raise
                self.dirty.pop(block_no, None)
                self.persisted[block_no] = self.verifier
                committed = "FILE_SYNC"
            return {
                "block_no": block_no,
                "committed": committed,
                "evicted_to_disk": sorted(evicted),
                "cache": self._cache_view(),
                "verifier": self.verifier,
            }

    def commit(self, from_block: int, to_block: int) -> dict:
        with self.lock:
            self.requests += 1
            self.commits += 1
            in_range = {
                b: entry
                for b, entry in self.dirty.items()
                if from_block <= b < to_block
            }
            payload = {b: entry["data"] for b, entry in in_range.items()}
            self._flush_blocks(payload)  # fsync even when empty; may raise
            for b, entry in in_range.items():
                del self.dirty[b]
                self.persisted[b] = entry["verifier"]  # type: ignore[assignment]
            self._apply_due_limit()
            # Confirm every in-range block whose latest content is on disk
            # under the current verifier: freshly flushed, evicted earlier,
            # stable-written, or confirmed by a previous COMMIT.
            confirmed = sorted(
                b
                for b, v in self.persisted.items()
                if from_block <= b < to_block and v == self.verifier
            )
            return {
                "from_block": from_block,
                "to_block": to_block,
                "persisted": confirmed,
                "cache": self._cache_view(),
                "verifier": self.verifier,
            }

    def read(self, from_block: int, to_block: int) -> bytes:
        with self.lock:
            self.requests += 1
            self.reads += 1
        start = from_block * self.block_size
        length = (to_block - from_block) * self.block_size
        with open(self.path, "rb") as f:
            f.seek(start)
            data = f.read(length)
        return data.ljust(length, b"\x00")  # never-written tail reads as zeros

    def set_limit(self, new_limit: int, drain: bool) -> dict:
        with self.lock:
            self.requests += 1
            self.limit_adjustments += 1
            if new_limit >= len(self.dirty):
                # usage already inside the new cap: effective immediately
                self.effective_limit = new_limit
                self.desired_limit = None
                status = "effective"
            else:
                # cap below current usage: register desired cap first...
                self.desired_limit = new_limit
                if drain:
                    try:
                        while len(self.dirty) > new_limit:
                            self._evict_oldest()
                    except DiskFlushError:
                        # adjustment fails wholesale; old cap stays valid
                        self.desired_limit = None
                        raise
                self._apply_due_limit()
                status = (
                    "effective"
                    if self.desired_limit is None
                    else "pending_until_usage_drops"
                )
            return {
                "cache_limit": self.effective_limit,
                "desired_limit": self.desired_limit,
                "cache_used": len(self.dirty),
                "status": status,
            }

    def set_fault(self, fail_flush: bool) -> dict:
        with self.lock:
            self.requests += 1
            self.flush_fault = fail_flush
            return {
                "flush_fault": self.flush_fault,
                "cache": self._cache_view(),
            }

    def restart(self) -> dict:
        with self.lock:
            dropped = sorted(self.dirty)
            self.dirty.clear()  # uncommitted writes are lost
            self.persisted.clear()
            self.desired_limit = None
            self.verifier = new_verifier()  # new boot -> new write verifier
            self.boot += 1
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "dropped_unstable_blocks": dropped,
            }

    def reset(self) -> dict:
        """Format the disk (truncate export, drop dirty). Not a reboot."""
        with self.lock:
            self.dirty.clear()
            self.persisted.clear()
            self.desired_limit = None
            with open(self.path, "wb"):
                pass
            return {"truncated": True, "verifier": self.verifier}

    def stats(self) -> dict:
        with self.lock:
            return {
                "boot": self.boot,
                "verifier": self.verifier,
                "block_size": self.block_size,
                "data_file": str(self.path),
                "cache_limit": self.effective_limit,
                "cache_desired_limit": self.desired_limit,
                "cache_used": len(self.dirty),
                "flush_fault": self.flush_fault,
                "requests": self.requests,
                "writes": self.writes,
                "commits": self.commits,
                "reads": self.reads,
                "syncs": self.syncs,
                "evictions": self.evictions,
                "limit_adjustments": self.limit_adjustments,
                "dirty_blocks": sorted(self.dirty),
                "persisted_blocks": sorted(self.persisted),
            }


server = NFSServer(DATA_FILE, BLOCK_SIZE, CACHE_LIMIT)
app = FastAPI(
    title="NFSv3 write-back drill (bounded dirty cache, single-file export)",
    version="2.0",
)


class WriteReq(BaseModel):
    block_no: int = Field(ge=0, lt=MAX_BLOCKS)
    data_hex: str
    stable_how: str = Field(default="UNSTABLE")

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "block_no": 0,
                    "data_hex": "ab" * BLOCK_SIZE,
                    "stable_how": "UNSTABLE",
                }
            ]
        }
    }


class CommitReq(BaseModel):
    from_block: int = Field(ge=0)
    to_block: int = Field(gt=0, le=MAX_BLOCKS)

    model_config = {
        "json_schema_extra": {"examples": [{"from_block": 0, "to_block": 4}]}
    }


class LimitReq(BaseModel):
    cache_limit: int = Field(
        ge=0,
        description="new upper bound on the number of distinct dirty blocks",
    )
    drain: bool = Field(
        default=False,
        description=(
            "default false: when the new cap is below current usage it stays "
            "pending until the dirty count naturally drops within it. Set "
            "true to flush enough old blocks and shrink immediately; on a "
            "flush failure that whole adjustment fails and the old cap stays."
        ),
    )

    model_config = {
        "json_schema_extra": {
            "examples": [
                {"cache_limit": 2, "drain": True},
                {"cache_limit": 1, "drain": False},
            ]
        }
    }


class FaultReq(BaseModel):
    fail_flush: bool = Field(
        description="toggle the simulated disk flush failure on/off"
    )

    model_config = {
        "json_schema_extra": {"example": {"fail_flush": True}}
    }


@app.get("/")
def index() -> dict:
    return {
        "service": "NFSv3 write-back drill with bounded dirty cache",
        "export": str(server.path),
        "block_size": server.block_size,
        "endpoints": [
            "POST /nfs/write",
            "POST /nfs/commit",
            "GET  /nfs/read",
            "POST /nfs/cache-limit",
            "POST /admin/fault",
            "POST /admin/restart",
            "POST /admin/reset",
            "GET  /stats",
            "POST /exercise/run",
            "POST /exercise/cache",
        ],
    }


@app.post("/nfs/write")
def nfs_write(req: WriteReq) -> dict:
    if req.stable_how not in STABLE_HOWS:
        raise HTTPException(422, f"stable_how must be one of {sorted(STABLE_HOWS)}")
    try:
        data = bytes.fromhex(req.data_hex)
    except ValueError:
        raise HTTPException(422, "data_hex is not valid hex")
    if len(data) != server.block_size:
        raise HTTPException(
            422,
            f"fixed-size blocks only: need {server.block_size} bytes, "
            f"got {len(data)}",
        )
    try:
        return server.write(req.block_no, data, req.stable_how)
    except DiskFlushError as exc:
        raise HTTPException(500, f"disk flush failed: {exc}") from exc


@app.post("/nfs/commit")
def nfs_commit(req: CommitReq) -> dict:
    if req.from_block >= req.to_block:
        raise HTTPException(422, "from_block must be < to_block")
    try:
        return server.commit(req.from_block, req.to_block)
    except DiskFlushError as exc:
        raise HTTPException(500, f"disk flush failed: {exc}") from exc


@app.get("/nfs/read")
def nfs_read(
    from_block: int = Query(ge=0),
    to_block: int = Query(gt=0, le=MAX_BLOCKS),
) -> dict:
    if from_block >= to_block:
        raise HTTPException(422, "from_block must be < to_block")
    data = server.read(from_block, to_block)
    return {"from_block": from_block, "to_block": to_block, "data_hex": data.hex()}


@app.post("/nfs/cache-limit")
def nfs_cache_limit(req: LimitReq) -> dict:
    """Adjust the dirty-block cap online (see LimitReq.drain semantics)."""
    try:
        return server.set_limit(req.cache_limit, req.drain)
    except DiskFlushError as exc:
        raise HTTPException(
            500,
            f"cap adjustment failed, previous cap retained: {exc}",
        ) from exc


@app.post("/admin/fault")
def admin_fault(req: FaultReq) -> dict:
    return server.set_fault(req.fail_flush)


@app.post("/admin/restart")
def admin_restart() -> dict:
    return server.restart()


@app.post("/admin/reset")
def admin_reset() -> dict:
    return server.reset()


@app.get("/stats")
def get_stats() -> dict:
    return server.stats()


@app.post("/exercise/run")
async def exercise_run() -> dict:
    """Original drill: write /docs as fixed-size UNSTABLE blocks, simulate a
    server restart, then flush in two block-range segments, rewriting whatever
    the restart lost, and read the disk back for verification."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://nfsdrill"
    ) as c:
        stats0 = (await c.get("/stats")).json()
        await c.post("/admin/reset")  # clean disk so verification is honest
        # this drill assumes an uncapped cache; set an ample cap explicitly so
        # the result is independent of any cap left by another exercise
        await c.post(
            "/nfs/cache-limit", json={"cache_limit": MAX_BLOCKS}
        )

        # 1. fetch /docs and write it as fixed-size UNSTABLE blocks
        src = (await c.get("/docs")).content
        n = max(2, -(-len(src) // BLOCK_SIZE))  # ceil, at least 2 blocks
        src_padded = src.ljust(n * BLOCK_SIZE, b"\x00")
        pending: dict[int, dict] = {}  # block_no -> {data, verifier}
        for i in range(n):
            blk = src_padded[i * BLOCK_SIZE : (i + 1) * BLOCK_SIZE]
            w = (
                await c.post(
                    "/nfs/write",
                    json={
                        "block_no": i,
                        "data_hex": blk.hex(),
                        "stable_how": "UNSTABLE",
                    },
                )
            ).json()
            pending[i] = {"data": blk, "verifier": w["verifier"]}
        verifier_before = pending[0]["verifier"]

        # 2. simulate server restart: unstable writes lost, verifier changes
        rst = (await c.post("/admin/restart")).json()
        verifier_after = rst["verifier"]

        # 3. flush in two block-range segments
        mid = n // 2
        segments = [(0, mid), (mid, n)]
        known_verifier = verifier_before  # verifier the client last believed in
        seg_reports = []
        rewritten_all: list[int] = []
        released_all: list[int] = []
        for a, b in segments:
            c1 = (
                await c.post(
                    "/nfs/commit", json={"from_block": a, "to_block": b}
                )
            ).json()
            commit_verifier = c1["verifier"]
            verifier_changed = commit_verifier != known_verifier
            known_verifier = commit_verifier
            # blocks still unconfirmed whose write verifier is stale
            stale = [
                i
                for i in range(a, b)
                if i in pending and pending[i]["verifier"] != commit_verifier
            ]
            for i in stale:  # rewrite latest content of each stale block
                w = (
                    await c.post(
                        "/nfs/write",
                        json={
                            "block_no": i,
                            "data_hex": pending[i]["data"].hex(),
                            "stable_how": "UNSTABLE",
                        },
                    )
                ).json()
                pending[i]["verifier"] = w["verifier"]
            c2 = (
                await c.post(
                    "/nfs/commit", json={"from_block": a, "to_block": b}
                )
            ).json()
            persisted = sorted(c2["persisted"])
            # release only blocks this flush confirmed as persisted
            released = sorted(i for i in persisted if i in pending)
            for i in released:
                del pending[i]
            rewritten_all.extend(stale)
            released_all.extend(released)
            if verifier_changed:
                note = (
                    "commit verifier changed -> restart detected at flush "
                    "time; rewrote every unconfirmed block in range"
                )
            elif stale:
                note = (
                    "commit verifier unchanged, but pending blocks still "
                    "carried the pre-restart write verifier -> rewrote them"
                )
            else:
                note = "no rewrite needed"
            seg_reports.append(
                {
                    "range": [a, b],
                    "commit_verifier_changed": verifier_changed,
                    "rewritten": stale,
                    "released": released,
                    "pending_after": sorted(pending),
                    "note": note,
                }
            )

        # 4. read the disk back and verify against the source
        rd = (
            await c.get("/nfs/read", params={"from_block": 0, "to_block": n})
        ).json()
        disk = bytes.fromhex(rd["data_hex"])
        mismatch_at = next(
            (k for k in range(len(src_padded)) if disk[k] != src_padded[k]), None
        )
        stats1 = (await c.get("/stats")).json()

    return {
        "source": "/docs",
        "source_bytes": len(src),
        "block_size": BLOCK_SIZE,
        "blocks_total": n,
        "write_verifier": {
            "before_restart": verifier_before,
            "after_restart": verifier_after,
        },
        "restart": {
            "boot": rst["boot"],
            "dropped_unstable_blocks": rst["dropped_unstable_blocks"],
        },
        "segments": seg_reports,
        "rewritten_blocks": rewritten_all,
        "released_blocks": released_all,
        "server_requests": stats1["requests"] - stats0["requests"],
        "request_breakdown": {
            "writes": stats1["writes"] - stats0["writes"],
            "commits": stats1["commits"] - stats0["commits"],
            "reads": stats1["reads"] - stats0["reads"],
        },
        "syncs": stats1["syncs"] - stats0["syncs"],
        "disk_matches_source": mismatch_at is None,
        "first_mismatch_offset": mismatch_at,
        "client_pending_after": sorted(pending),
        "server_dirty_after": stats1["dirty_blocks"],
    }


@app.post("/exercise/cache")
async def exercise_cache() -> dict:
    """Cache-cap drill, all driven through the HTTP API (ASGI transport):

    1. cap the cache at 3 blocks and write 5 blocks -> the oldest two are
       evicted to disk early (reported in evicted_to_disk); each written
       block itself still lands UNSTABLE while the cache holds it;
    2. rewrite one cached block repeatedly -> usage stays at one slot;
    3. COMMIT confirms early-persisted blocks too, and a resent COMMIT
       confirms the same range again;
    4. a re-written block loses its confirmation until re-flushed;
    5. lower the cap below usage without draining -> it stays pending until a
       COMMIT shrinks usage, then takes effect;
    6. inject a flush failure: the full-cache WRITE and the draining cap
       adjustment fail, while previously cached blocks still commit after
       the fault is cleared.
    """
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://nfsdrill"
    ) as c:
        await c.post("/admin/reset")
        await c.post("/admin/fault", json={"fail_flush": False})
        # eviction/sync counters are cumulative across runs; snapshot a base
        # so every assertion below uses deltas and is repeatable
        base_evictions = (await c.get("/stats")).json()["evictions"]
        checks: dict[str, bool] = {}
        trace: list[dict] = []

        def block_data(block_no: int) -> bytes:
            # deterministic, distinct per-block content
            return bytes([(0x10 + block_no) & 0xFF]) * BLOCK_SIZE

        # ---- 1. cap at 3, then five new blocks ---------------------------
        lim = (await c.post("/nfs/cache-limit", json={"cache_limit": 3})).json()
        checks["limit_set_to_3"] = lim["cache_limit"] == 3
        write_reports = []
        for i in range(5):
            r = (
                await c.post(
                    "/nfs/write",
                    json={
                        "block_no": i,
                        "data_hex": block_data(i).hex(),
                        "stable_how": "UNSTABLE",
                    },
                )
            ).json()
            write_reports.append(r)
        stats = (await c.get("/stats")).json()
        checks["full_cache_used_3"] = stats["cache_used"] == 3
        checks["dirty_blocks_234"] = stats["dirty_blocks"] == [2, 3, 4]
        checks["two_evicted_early"] = (
            stats["evictions"] - base_evictions == 2
        )
        # strategy "flush an old block to make room": every written block
        # itself lands UNSTABLE; the evicted old blocks are reported beside
        # the reply of the write that displaced them
        checks["new_blocks_land_unstable_old_evicted"] = [
            r["committed"] for r in write_reports
        ] == ["UNSTABLE"] * 5
        checks["evicted_lists"] = [
            r["evicted_to_disk"] for r in write_reports
        ] == [[], [], [], [0], [1]]
        checks["early_persisted_01"] = stats["persisted_blocks"] == [0, 1]
        trace.append(
            {
                "step": "fill beyond cap 3 with blocks 0..4",
                "write_replies": write_reports,
                "stats": {
                    "cache_used": stats["cache_used"],
                    "dirty_blocks": stats["dirty_blocks"],
                    "persisted_blocks": stats["persisted_blocks"],
                    "evictions_this_run": stats["evictions"]
                    - base_evictions,
                },
            }
        )

        # ---- 2. same block rewritten: still one slot ---------------------
        before = (await c.get("/stats")).json()
        for _ in range(3):
            await c.post(
                "/nfs/write",
                json={
                    "block_no": 2,
                    "data_hex": block_data(2).hex(),
                    "stable_how": "UNSTABLE",
                },
            )
        after = (await c.get("/stats")).json()
        checks["rewrite_keeps_one_slot"] = (
            after["cache_used"] == before["cache_used"] == 3
            and after["dirty_blocks"] == [2, 3, 4]
        )

        # ---- 3. COMMIT confirms early-persisted + flushed; resend works --
        cm1 = (
            await c.post("/nfs/commit", json={"from_block": 0, "to_block": 5})
        ).json()
        checks["commit_confirms_all_five"] = cm1["persisted"] == [0, 1, 2, 3, 4]
        cm2 = (
            await c.post("/nfs/commit", json={"from_block": 0, "to_block": 5})
        ).json()
        checks["repeated_commit_confirms_again"] = cm2["persisted"] == [
            0,
            1,
            2,
            3,
            4,
        ]
        checks["cache_empty_after_commit"] = cm2["cache"]["used"] == 0

        # ---- 4. re-write invalidates confirmation until re-flushed -------
        await c.post(
            "/nfs/write",
            json={
                "block_no": 1,
                "data_hex": block_data(1).hex(),
                "stable_how": "UNSTABLE",
            },
        )
        cm3 = (
            await c.post("/nfs/commit", json={"from_block": 0, "to_block": 1})
        ).json()
        checks["dirty_block_not_confirmed_in_other_range"] = cm3["persisted"] == [
            0
        ]
        cm4 = (
            await c.post("/nfs/commit", json={"from_block": 1, "to_block": 2})
        ).json()
        checks["rewritten_block_confirmed_after_flush"] = cm4["persisted"] == [1]
        rd = (
            await c.get("/nfs/read", params={"from_block": 0, "to_block": 5})
        ).json()
        disk0_4 = bytes.fromhex(rd["data_hex"])
        expect0_4 = b"".join(block_data(i) for i in range(5))
        checks["disk_content_blocks_0_4"] = disk0_4 == expect0_4

        # ---- 5. pending lower cap takes effect once usage drops ----------
        for i in range(10, 13):
            await c.post(
                "/nfs/write",
                json={
                    "block_no": i,
                    "data_hex": block_data(i).hex(),
                    "stable_how": "UNSTABLE",
                },
            )
        pend = (
            await c.post(
                "/nfs/cache-limit", json={"cache_limit": 1, "drain": False}
            )
        ).json()
        checks["lower_cap_pending"] = (
            pend["status"] == "pending_until_usage_drops"
            and pend["cache_limit"] == 3
            and pend["desired_limit"] == 1
            and pend["cache_used"] == 3
        )
        cm5 = (
            await c.post(
                "/nfs/commit", json={"from_block": 10, "to_block": 12}
            )
        ).json()
        checks["pending_cap_adopts_after_usage_drops"] = (
            cm5["cache"]["limit"] == 1
            and cm5["cache"]["desired_limit"] is None
            and cm5["cache"]["used"] == 1
        )
        # cap is now 1: a new block evicts the remaining dirty one
        w_full = (
            await c.post(
                "/nfs/write",
                json={
                    "block_no": 13,
                    "data_hex": block_data(13).hex(),
                    "stable_how": "UNSTABLE",
                },
            )
        ).json()
        checks["write_at_full_cache_evicts_old"] = (
            w_full["committed"] == "UNSTABLE"
            and w_full["evicted_to_disk"] == [12]
            and w_full["cache"]["used"] == 1
        )
        cm6 = (
            await c.post(
                "/nfs/commit", json={"from_block": 12, "to_block": 14}
            )
        ).json()
        checks["evicted_then_committed_12_13"] = cm6["persisted"] == [12, 13]
        rd2 = (
            await c.get("/nfs/read", params={"from_block": 10, "to_block": 14})
        ).json()
        checks["disk_content_blocks_10_13"] = bytes.fromhex(
            rd2["data_hex"]
        ) == b"".join(block_data(i) for i in range(10, 14))
        trace.append(
            {
                "step": "lower cap to 1 (pending), commit, then full-cache write",
                "pending_reply": pend,
                "commit_after_shrink": cm5,
                "full_cache_write": w_full,
                "commit_12_13": cm6,
            }
        )

        # ---- 5b. cap 0: new blocks bypass the cache and hit disk ----------
        lim0 = (
            await c.post("/nfs/cache-limit", json={"cache_limit": 0})
        ).json()
        checks["cap_zero_effective"] = lim0["cache_limit"] == 0
        w0 = (
            await c.post(
                "/nfs/write",
                json={
                    "block_no": 40,
                    "data_hex": block_data(40).hex(),
                    "stable_how": "UNSTABLE",
                },
            )
        ).json()
        checks["cap_zero_write_goes_straight_to_disk"] = (
            w0["committed"] == "FILE_SYNC"
            # cap 0: the block is inserted then immediately self-evicted,
            # i.e. it bypasses the cache and lands on disk
            and w0["evicted_to_disk"] == [40]
            and w0["cache"]["used"] == 0
        )
        cm0 = (
            await c.post(
                "/nfs/commit", json={"from_block": 40, "to_block": 41}
            )
        ).json()
        checks["cap_zero_committed_block_confirmed"] = cm0["persisted"] == [40]
        await c.post("/nfs/cache-limit", json={"cache_limit": 1})

        # ---- 6. flush failure: new write / drain fail, old blocks survive -
        await c.post("/admin/fault", json={"fail_flush": True})
        # cached UNSTABLE write needs no I/O: still accepted with fault on
        w_cached = (
            await c.post(
                "/nfs/write",
                json={
                    "block_no": 20,
                    "data_hex": block_data(20).hex(),
                    "stable_how": "UNSTABLE",
                },
            )
        ).json()
        checks["unstabled_write_accepted_under_fault"] = (
            w_cached["committed"] == "UNSTABLE"
        )
        # cache is at cap 1: this write must evict -> flush fails -> 500,
        # and block 20 must still be cached untouched
        fail_resp = await c.post(
            "/nfs/write",
            json={
                "block_no": 21,
                "data_hex": block_data(21).hex(),
                "stable_how": "UNSTABLE",
            },
        )
        checks["full_cache_write_fails_under_fault"] = fail_resp.status_code == 500
        stats_fault = (await c.get("/stats")).json()
        checks["state_unchanged_after_failed_write"] = (
            stats_fault["dirty_blocks"] == [20]
            and stats_fault["cache_limit"] == 1
        )
        # draining cap adjustment also fails and keeps the old cap
        lim_fail = await c.post(
            "/nfs/cache-limit", json={"cache_limit": 0, "drain": True}
        )
        checks["draining_limit_adjust_fails_under_fault"] = (
            lim_fail.status_code == 500
        )
        stats_fault2 = (await c.get("/stats")).json()
        checks["cap_unchanged_after_failed_adjustment"] = (
            stats_fault2["cache_limit"] == 1
            and stats_fault2["cache_desired_limit"] is None
            and stats_fault2["dirty_blocks"] == [20]
        )
        # a direct stable write fails too, again without mutating the cache
        stable_fail = await c.post(
            "/nfs/write",
            json={
                "block_no": 30,
                "data_hex": block_data(30).hex(),
                "stable_how": "FILE_SYNC",
            },
        )
        checks["stable_write_fails_under_fault"] = stable_fail.status_code == 500
        # clear the fault: previously unflushed block 20 still commits
        await c.post("/admin/fault", json={"fail_flush": False})
        cm7 = (
            await c.post(
                "/nfs/commit", json={"from_block": 20, "to_block": 21}
            )
        ).json()
        checks["old_dirty_block_commits_after_fault_cleared"] = cm7[
            "persisted"
        ] == [20]
        rd3 = (
            await c.get("/nfs/read", params={"from_block": 20, "to_block": 21})
        ).json()
        checks["block_20_content_on_disk"] = bytes.fromhex(
            rd3["data_hex"]
        ) == block_data(20)
        final_stats = (await c.get("/stats")).json()
        trace.append(
            {
                "step": "fault injection and recovery",
                "failed_write_status": fail_resp.status_code,
                "failed_limit_status": lim_fail.status_code,
                "failed_stable_write_status": stable_fail.status_code,
                "commit_after_recovery": cm7,
                "stats_while_faulty": stats_fault2,
            }
        )

    return {
        "exercise": "bounded-cache drill",
        "all_checks_passed": all(checks.values()),
        "checks": checks,
        "trace": trace,
        "final_stats": {
            k: final_stats[k]
            for k in (
                "cache_limit",
                "cache_desired_limit",
                "cache_used",
                "evictions",
                "syncs",
                "dirty_blocks",
                "persisted_blocks",
                "flush_fault",
            )
        },
    }
