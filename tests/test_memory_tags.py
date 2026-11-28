"""Memory tags and scope unification (docs/rfc/0001-tags-and-scope-unification.md)."""

import hashlib
import json
from datetime import datetime, timezone

import pytest

from mnemosyne.core.beam import BeamMemory, _match_tags, _normalize_tags
from mnemosyne.core.memory import Mnemosyne


@pytest.fixture
def beam(tmp_path):
    return BeamMemory(session_id="s1", db_path=tmp_path / "tags.db")


def _stored_tags(mem, memory_id, table="working_memory"):
    row = mem.conn.execute(f"SELECT tags FROM {table} WHERE id = ?", (memory_id,)).fetchone()
    return json.loads(row["tags"])


def _ids(results):
    return [r["id"] for r in results]


# --- write path -------------------------------------------------------------

def test_scope_tag_is_written_automatically(beam):
    session_id = beam.remember("tagsrfc plain session note", scope="session")
    global_id = beam.remember("tagsrfc plain global note", scope="global")
    custom_id = beam.remember("tagsrfc plain custom note", scope="auth")
    tagged_id = beam.remember("tagsrfc tagged note", tags=["area:auth", "project:shop"])

    assert _stored_tags(beam, session_id) == ["scope:session"]
    assert _stored_tags(beam, global_id) == ["scope:global"]
    assert _stored_tags(beam, custom_id) == ["scope:auth"]
    assert _stored_tags(beam, tagged_id) == ["area:auth", "project:shop", "scope:session"]


def test_uppercase_namespace_is_lowercased_and_value_keeps_case():
    assert _normalize_tags(["Area:Auth", " project:MyApp ", "BARE"]) == [
        "area:Auth", "bare", "project:MyApp",
    ]
    assert _normalize_tags(["source:https://example.com"]) == ["source:https://example.com"]


@pytest.mark.parametrize("bad", [[""], ["   "], [None], [3], ["ns:"], [":value"], ["bad ns:x"], "area:auth"])
def test_empty_and_non_string_tags_are_rejected(beam, bad):
    with pytest.raises((TypeError, ValueError)):
        beam.remember("tagsrfc rejected", tags=bad)
    assert beam.conn.execute("SELECT COUNT(*) FROM working_memory").fetchone()[0] == 0


def test_tag_limits_are_rejected_not_truncated():
    with pytest.raises(ValueError):
        _normalize_tags(["a:" + "x" * 200])
    with pytest.raises(ValueError):
        _normalize_tags([f"n:{i}" for i in range(64)], scope="session")


def test_scope_conflict_is_rejected(beam):
    with pytest.raises(ValueError, match="scope tag conflict"):
        beam.remember("tagsrfc conflict", scope="session", tags=["scope:global"])
    # A matching scope tag is allowed and stored once.
    memory_id = beam.remember("tagsrfc agree", scope="global", tags=["scope:global"])
    assert _stored_tags(beam, memory_id) == ["scope:global"]


def test_remember_batch_stores_tags(beam):
    ids = beam.remember_batch([
        {"content": "tagsrfc batch tagged", "tags": ["project:x"]},
        {"content": "tagsrfc batch plain"},
    ])
    assert _stored_tags(beam, ids[0]) == ["project:x", "scope:global"]
    assert _stored_tags(beam, ids[1]) == ["scope:global"]


# --- dedup --------------------------------------------------------------------

def test_same_content_with_different_tags_is_two_memories(beam):
    a = beam.remember("run npm test", tags=["project:a"])
    b = beam.remember("run npm test", tags=["project:b"])
    untagged = beam.remember("run npm test")
    assert len({a, b, untagged}) == 3
    # Same tag set folds into the existing row and keeps its tags.
    assert beam.remember("run npm test", tags=["project:a"]) == a
    assert _stored_tags(beam, a) == ["project:a", "scope:session"]


def test_scope_tag_does_not_split_dedup(beam):
    memory_id = beam.remember("tagsrfc scope move", scope="session", tags=["project:a"])
    assert beam.remember("tagsrfc scope move", scope="global", tags=["project:a"]) == memory_id
    row = beam.conn.execute("SELECT scope FROM working_memory WHERE id = ?", (memory_id,)).fetchone()
    assert row["scope"] == "global"
    assert _stored_tags(beam, memory_id) == ["project:a", "scope:global"]


# --- migration ----------------------------------------------------------------

def test_backfill_gives_legacy_rows_their_scope_tag_and_is_idempotent(tmp_path):
    db_path = tmp_path / "legacy.db"
    mem = BeamMemory(session_id="s1", db_path=db_path)
    session_id = mem.remember("tagsrfc legacy session", scope="session")
    global_id = mem.remember("tagsrfc legacy global", scope="global")
    kept_id = mem.remember("tagsrfc legacy kept", scope="global")
    episodic_id = mem.consolidate_to_episodic("tagsrfc legacy summary", [], scope="global")
    # Rows written before the tags column existed, or by a writer that skips it.
    mem.conn.execute("UPDATE working_memory SET tags = '[]' WHERE id = ?", (session_id,))
    mem.conn.execute("UPDATE working_memory SET tags = NULL WHERE id = ?", (global_id,))
    mem.conn.execute("UPDATE working_memory SET tags = '[\"area:x\"]' WHERE id = ?", (kept_id,))
    mem.conn.execute("UPDATE episodic_memory SET tags = '[]' WHERE id = ?", (episodic_id,))
    mem.conn.commit()

    for _ in range(2):  # the second init must not change anything
        mem = BeamMemory(session_id="s1", db_path=db_path)
        assert _stored_tags(mem, session_id) == ["scope:session"]
        assert _stored_tags(mem, global_id) == ["scope:global"]
        assert _stored_tags(mem, kept_id) == ["area:x", "scope:global"]
        assert _stored_tags(mem, episodic_id, "episodic_memory") == ["scope:global"]


def test_malformed_stored_tags_do_not_break_recall(beam):
    memory_id = beam.remember("tagsrfc malformed json row", scope="global")
    beam.conn.execute("UPDATE working_memory SET tags = '{not json' WHERE id = ?", (memory_id,))
    beam.conn.commit()

    results = beam.recall("tagsrfc malformed json row")
    hit = next(r for r in results if r["id"] == memory_id)
    assert hit["tags"] == ["scope:global"]  # recall-time scope fallback
    assert memory_id in _ids(beam.recall("tagsrfc malformed json row", tags=["scope:global"]))


# --- recall -------------------------------------------------------------------

@pytest.fixture
def scoped(beam):
    ids = {
        "session": beam.remember("tagsrfc deploy note one", scope="session"),
        "global": beam.remember("tagsrfc deploy note two", scope="global"),
        "auth": beam.remember("tagsrfc deploy note three", tags=["area:auth"]),
        "auth_ui": beam.remember("tagsrfc deploy note four", tags=["area:auth", "area:ui"]),
        "bare": beam.remember("tagsrfc deploy note five", tags=["Urgent"]),
    }
    return beam, ids


def test_results_always_carry_a_tags_list(scoped):
    beam, ids = scoped
    results = beam.recall("tagsrfc deploy note")
    assert results and all(isinstance(r["tags"], list) for r in results)
    explained = beam.recall("tagsrfc deploy note", explain=True)
    assert all(isinstance(r["tags"], list) for r in explained["results"])


def test_default_recall_is_unchanged_by_tags(scoped):
    beam, ids = scoped
    assert set(ids.values()) <= set(_ids(beam.recall("tagsrfc deploy note")))


@pytest.mark.parametrize("kwargs, expected", [
    ({"tags": ["scope:global"]}, {"global"}),
    ({"tags": ["scope:session"]}, {"session", "auth", "auth_ui", "bare"}),
    ({"scope": "global"}, {"global"}),
    ({"scope": "session"}, {"session", "auth", "auth_ui", "bare"}),
    ({"tags": ["area:auth"]}, {"auth", "auth_ui"}),
    ({"tags": ["urgent"]}, {"bare"}),
    ({"tags": ["URGENT"]}, {"bare"}),
    ({"tags": ["area:auth", "area:ui"]}, {"auth_ui"}),
    ({"tags": ["area:auth", "area:ui"], "tag_mode": "all"}, {"auth_ui"}),
    ({"tags": ["area:ui", "urgent"], "tag_mode": "any"}, {"auth_ui", "bare"}),
    ({"scope": "session", "tags": ["area:auth"]}, {"auth", "auth_ui"}),
])
def test_tag_filtered_recall(scoped, kwargs, expected):
    beam, ids = scoped
    got = set(_ids(beam.recall("tagsrfc deploy note", **kwargs)))
    assert got == {ids[name] for name in expected}


def test_bare_tag_matches_exactly(scoped):
    beam, ids = scoped
    assert beam.recall("tagsrfc deploy note", tags=["urg"]) == []


def test_unknown_tag_mode_raises(beam):
    with pytest.raises(ValueError, match="unknown tag_mode"):
        beam.recall("anything", tags=["area:auth"], tag_mode="most")
    with pytest.raises(ValueError):
        beam.recall("anything", tag_mode="most")


def test_recall_scope_conflict_raises(beam):
    with pytest.raises(ValueError, match="scope tag conflict"):
        beam.recall("anything", scope="session", tags=["scope:global"])


def test_filtered_recall_finds_a_match_ranked_outside_top_k(beam):
    for i in range(12):
        beam.remember(f"tagsrfc overfetch widget alpha {i}", importance=1.0)
    target = beam.remember("tagsrfc overfetch widget alpha target", importance=0.1, tags=["area:auth"])
    assert target not in _ids(beam.recall("tagsrfc overfetch widget alpha", top_k=3))

    results = beam.recall("tagsrfc overfetch widget alpha", top_k=3, tags=["area:auth"])
    assert _ids(results) == [target]


def test_filtered_recall_trims_to_top_k(beam):
    for i in range(6):
        beam.remember(f"tagsrfc trim gadget {i}", tags=["area:auth"])
    assert len(beam.recall("tagsrfc trim gadget", top_k=2, tags=["area:auth"])) == 2


def test_episodic_results_carry_tags(beam):
    a = beam.remember("first source row", tags=["device:a"])
    b = beam.remember("second source row", tags=["device:b", "scope:session"])
    ep = beam.consolidate_to_episodic("tagsrfc consolidated lighthouse", [a, b], scope="global")
    # Union of the sources' non-scope tags, plus the summary's own scope tag.
    assert _stored_tags(beam, ep, "episodic_memory") == ["device:a", "device:b", "scope:global"]
    hits = [r for r in beam.recall("tagsrfc consolidated lighthouse") if r["id"] == ep]
    assert hits and hits[0]["tags"] == ["device:a", "device:b", "scope:global"]
    assert _ids(beam.recall("tagsrfc consolidated lighthouse", tags=["device:b"])) == [ep]


def test_mnemosyne_wrapper_passes_tags_through(tmp_path):
    mem = Mnemosyne(session_id="s1", db_path=tmp_path / "wrapper.db")
    tagged = mem.remember("tagsrfc wrapper note", tags=["project:x"])
    mem.remember("tagsrfc wrapper note other")
    results = mem.recall("tagsrfc wrapper note", tags=["project:x"])
    assert _ids(results) == [tagged]
    assert results[0]["tags"] == ["project:x", "scope:session"]


# --- context mode -------------------------------------------------------------

CONTEXT = ["device:poseidon", "project:x"]


@pytest.mark.parametrize("memory_tags, expected", [
    ([], True),
    (["device:poseidon"], True),
    (["project:x"], True),
    (["device:poseidon", "project:x"], True),
    (["device:chimera"], False),
    (["device:chimera", "device:poseidon"], True),
    (["project:y"], False),
    (["scope:session", "area:ui"], True),  # other namespaces are ignored
])
def test_context_mode_rule(memory_tags, expected):
    assert _match_tags(memory_tags + ["scope:global"], CONTEXT, "context") is expected


def test_context_mode_recall(beam):
    ids = {
        "untagged": beam.remember("tagsrfc ctx flash tool"),
        "poseidon": beam.remember("tagsrfc ctx flash tool a", tags=["device:poseidon"]),
        "project": beam.remember("tagsrfc ctx flash tool b", tags=["project:x"]),
        "both": beam.remember("tagsrfc ctx flash tool c", tags=["device:poseidon", "project:x"]),
        "chimera": beam.remember("tagsrfc ctx flash tool d", tags=["device:chimera"]),
        "either": beam.remember("tagsrfc ctx flash tool e", tags=["device:chimera", "device:poseidon"]),
        "other": beam.remember("tagsrfc ctx flash tool f", tags=["project:y"]),
    }
    got = set(_ids(beam.recall("tagsrfc ctx flash tool", tags=CONTEXT, tag_mode="context")))
    assert got == {ids[k] for k in ("untagged", "poseidon", "project", "both", "either")}


def test_polyphonic_recall_filters_tags(beam, monkeypatch):
    from mnemosyne.core.polyphonic_recall import PolyphonicResult

    monkeypatch.setenv("MNEMOSYNE_POLYPHONIC_RECALL", "1")
    plain = beam.remember("tagsrfc polyphonic lantern")
    tagged = beam.remember("tagsrfc polyphonic lantern too", tags=["area:auth"])
    asked = []

    class _StubEngine:
        def recall(self, query, query_embedding=None, top_k=10, **kwargs):
            asked.append(top_k)
            return [
                PolyphonicResult(memory_id=mid, combined_score=score, voice_scores={}, metadata={})
                for mid, score in ((plain, 0.9), (tagged, 0.1))
            ]

    monkeypatch.setattr(beam, "_get_polyphonic_engine", lambda: _StubEngine())
    assert _ids(beam.recall("tagsrfc polyphonic lantern", top_k=1)) == [plain]
    results = beam.recall("tagsrfc polyphonic lantern", top_k=1, tags=["area:auth"])
    assert [r["id"] for r in results if r["tier"] == "working"] == [tagged]
    assert results[-1]["tags"] == ["area:auth", "scope:session"]
    assert asked == [2, 100]  # the tag filter widens the engine pool


# --- MCP shared surface ---------------------------------------------------------

@pytest.fixture
def shared(tmp_path, monkeypatch):
    from mnemosyne import mcp_tools

    monkeypatch.setenv("MNEMOSYNE_SHARED_DB_PATH", str(tmp_path / "shared" / "mnemosyne.db"))
    monkeypatch.setenv("MNEMOSYNE_DEVICE", "Chimera")
    monkeypatch.setenv("MNEMOSYNE_PROJECT", "")
    return mcp_tools


def _surface_id(text, tags=()):
    normalized = " ".join(text.lower().split())
    body = f"{','.join(sorted(tags))}|{normalized}" if tags else normalized
    return "sf_" + hashlib.sha256(f"surface:v1:{body}".encode("utf-8")).hexdigest()[:24]


def test_shared_remember_ids_and_tags(shared):
    plain = shared._handle_shared_remember({"content": "Flash with idf.py"})
    assert plain["memory_id"] == _surface_id("Flash with idf.py")  # unchanged formula
    assert shared._handle_shared_remember(
        {"content": "Flash with idf.py", "tags": "global"}
    )["memory_id"] == plain["memory_id"]

    tagged = shared._handle_shared_remember(
        {"content": "Flash with idf.py", "tags": "project:esp32-p4, device:poseidon"}
    )
    assert tagged["memory_id"] == _surface_id(
        "Flash with idf.py", ["device:poseidon", "project:esp32-p4"]
    )
    assert tagged["tags"] == ["device:poseidon", "project:esp32-p4"]
    as_list = shared._handle_shared_remember(
        {"content": "Flash with idf.py", "tags": ["device:poseidon", "project:esp32-p4"]}
    )
    assert as_list["memory_id"] == tagged["memory_id"]

    surface = shared._create_surface_instance()
    assert surface.conn.execute("SELECT COUNT(*) FROM working_memory").fetchone()[0] == 2
    assert _stored_tags(surface, tagged["memory_id"]) == [
        "device:poseidon", "project:esp32-p4", "scope:global",
    ]


@pytest.mark.parametrize("tags", ["global,project:x", ["global", "device:a"], ["scope:session"], [""], 5])
def test_shared_remember_rejects_bad_tags(shared, tags):
    assert "error" in shared._handle_shared_remember({"content": "tagsrfc bad", "tags": tags})


def test_shared_recall_tag_modes(shared):
    shared._handle_shared_remember({"content": "tagsrfc shared flash plain"})
    poseidon = shared._handle_shared_remember(
        {"content": "tagsrfc shared flash p", "tags": "device:poseidon"}
    )["memory_id"]
    chimera = shared._handle_shared_remember(
        {"content": "tagsrfc shared flash c", "tags": "device:chimera"}
    )["memory_id"]

    def recall(**extra):
        out = shared._handle_shared_recall({"query": "tagsrfc shared flash", "limit": 10, **extra})
        return {r["id"] for r in out["results"] if r["id"].startswith("sf_")}

    everything = recall(all_contexts=True)
    assert {poseidon, chimera} <= everything and len(everything) == 3
    assert recall() == everything - {poseidon}  # default: this device (chimera) + global
    assert recall(tags="device:poseidon") == {poseidon}
    assert recall(tags=["device:poseidon", "device:chimera"], tag_mode="any") == {poseidon, chimera}
    assert recall(tags="device:poseidon", tag_mode="context") == everything - {chimera}
    assert "error" in shared._handle_shared_recall({"query": "x", "tag_mode": "most"})
    assert "error" in shared._handle_shared_recall({"query": "x", "tags": ["bad ns:x"]})


def test_shared_current_context(shared, tmp_path, monkeypatch):
    repo = tmp_path / "ESP32-P4"
    (repo / ".git").mkdir(parents=True)
    (repo / "src").mkdir()
    monkeypatch.chdir(repo / "src")
    monkeypatch.delenv("MNEMOSYNE_PROJECT")
    assert shared._current_context() == ["device:chimera", "project:esp32-p4"]

    both = shared._handle_shared_remember({"content": "ctx flash both", "tags": "device,project"})
    assert both["tags"] == ["device:chimera", "project:esp32-p4"]
    assert both["current_context"] == ["device:chimera", "project:esp32-p4"]
    other = shared._handle_shared_remember({"content": "ctx flash other", "tags": "project:other"})["memory_id"]
    plain = shared._handle_shared_remember({"content": "ctx flash plain"})["memory_id"]

    out = shared._handle_shared_recall({"query": "ctx flash", "limit": 10})
    assert out["current_context"] == ["device:chimera", "project:esp32-p4"]
    assert {r["id"] for r in out["results"]} == {both["memory_id"], plain}
    out = shared._handle_shared_recall({"query": "ctx flash", "limit": 10, "all_contexts": True})
    assert other in {r["id"] for r in out["results"]}

    monkeypatch.chdir(tmp_path)  # not in a git repository
    assert shared._current_context() == ["device:chimera"]
    assert "error" in shared._handle_shared_remember({"content": "ctx x", "tags": "project"})


# --- sync -----------------------------------------------------------------------

def test_tags_sync_through_encrypted_relay(tmp_path):
    from mnemosyne.core.sync import SyncEncryption, SyncEngine
    from mnemosyne.core.sync_server import run_sync_server

    relay = Mnemosyne(db_path=tmp_path / "relay.db")
    client_a = Mnemosyne(db_path=tmp_path / "client-a.db")
    client_b = Mnemosyne(db_path=tmp_path / "client-b.db")
    encryption = SyncEncryption.from_config(SyncEncryption.generate_key())
    server = run_sync_server(
        host="127.0.0.1", port=0, beam_instance=relay, device_id="relay",
        api_key="test-api-key", daemon=True, initialize_surface=True,
    )
    remote = f"http://127.0.0.1:{server.server_address[1]}"
    engines = {
        name: SyncEngine(client, device_id=name, encryption=encryption,
                         surface_only=True, initialize_surface=True)
        for name, client in (("client-a", client_a), ("client-b", client_b))
    }

    def sync(name):
        result = engines[name].sync_with(remote, api_key="test-api-key")
        assert not result["errors"]
        return result

    try:
        memory_id = client_a.remember(
            "tagsrfc synced flash recipe", scope="global", tags=["device:poseidon"]
        )
        untagged_id = client_a.remember("tagsrfc synced flash plain", scope="global")
        sync("client-a")
        sync("client-b")
        results = client_b.recall("tagsrfc synced flash", tags=["device:poseidon"])
        assert _ids(results) == [memory_id]
        assert results[0]["tags"] == ["device:poseidon", "scope:global"]
        assert _stored_tags(client_b.beam, untagged_id) == ["scope:global"]

        # A tag change alone is a local mutation and travels as an UPDATE.
        client_a.beam.conn.execute(
            "UPDATE working_memory SET tags = ? WHERE id = ?",
            (json.dumps(["device:chimera", "scope:global"]), memory_id),
        )
        client_a.beam.conn.commit()
        assert sync("client-a")["push"]["discovered"]["updated"] == 1
        sync("client-b")
        assert _stored_tags(client_b.beam, memory_id) == ["device:chimera", "scope:global"]
        assert client_b.recall("tagsrfc synced flash", tags=["device:poseidon"]) == []
    finally:
        server.shutdown()
        server.server_close()


def test_sync_apply_without_tags_keeps_old_clients_working(tmp_path):
    from mnemosyne.core.sync import SyncEngine, SyncEvent

    mem = Mnemosyne(db_path=tmp_path / "old-client.db")
    engine = SyncEngine(mem, device_id="b")

    def apply(event_id, operation, payload):
        event = SyncEvent(event_id=event_id, memory_id="m1", operation=operation,
                          timestamp=datetime.now(timezone.utc).isoformat(), device_id="a")
        engine._apply_memory_event(event, payload)
        engine.conn.commit()

    apply("e1", "CREATE", {"content": "tagsrfc old client row"})
    assert _stored_tags(mem.beam, "m1") == ["scope:global"]
    apply("e2", "UPDATE", {"content": "tagsrfc new client row", "tags": '["device:a","scope:session"]'})
    assert _stored_tags(mem.beam, "m1") == ["device:a", "scope:global"]
    apply("e3", "UPDATE", {"content": "tagsrfc old client edit"})  # no tags key
    assert _stored_tags(mem.beam, "m1") == ["device:a", "scope:global"]


def test_scope_only_tags_do_not_change_sync_fingerprint():
    from mnemosyne.core.sync import SyncEngine

    base = {"content": "x", "importance": 0.5}
    assert SyncEngine._payload_fingerprint(base) == SyncEngine._payload_fingerprint(
        {**base, "tags": '["scope:session"]'}
    )
    assert SyncEngine._payload_fingerprint(base) != SyncEngine._payload_fingerprint(
        {**base, "tags": '["device:a","scope:session"]'}
    )
