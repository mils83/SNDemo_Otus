"""Проверки шардирования Citus: размещение, single-shard маршрутизация, Леди Гага."""
from uuid import uuid4

from conftest import PASSWORD, auth
from dialogs import dialog_id


def test_shards_spread_over_workers(db):
    """Все шарды на активных primary-воркерах, размещение выровнено.

    Покрытие *всех* воркеров — это состояние после ребаланса, а не статический
    инвариант: только что добавленный воркер законно пуст до переноса шардов.
    Покрытие проверяет scripts/reshard_demo.py (shards_on_all_active_workers).
    """
    with db.cursor() as cur:
        cur.execute("""SELECT count(*) AS c FROM pg_dist_shard
                       WHERE logicalrelid = 'messages'::regclass""")
        assert cur.fetchone()["c"] == 8
        # Именно воркеры (primary + shouldhaveshards), а не любые активные узлы:
        # координатор тоже может быть active, но шардов не держит.
        cur.execute(
            "SELECT nodename FROM pg_dist_node "
            "WHERE isactive AND noderole = 'primary' AND shouldhaveshards"
        )
        active = {r["nodename"] for r in cur.fetchall()}
        # узлы различаются nodename (nodeport у всех воркеров 5432)
        cur.execute("""SELECT p.nodename, count(*) AS c
                       FROM pg_dist_shard_placement p
                       JOIN pg_dist_shard s ON s.shardid = p.shardid
                       WHERE s.logicalrelid = 'messages'::regclass
                       GROUP BY p.nodename""")
        per_node = {r["nodename"]: r["c"] for r in cur.fetchall()}
    assert set(per_node) <= active, per_node
    assert sum(per_node.values()) == 8, per_node
    if len(active) >= 2:
        assert len(per_node) >= 2, per_node
    assert max(per_node.values()) - min(per_node.values()) <= 1, per_node


def test_single_shard_routing(db):
    """И INSERT, и SELECT по dialog_id должны идти ровно в один шард."""
    with db.cursor() as cur:
        for sql in (
            "INSERT INTO messages (dialog_id, sender_id, recipient_id, text) "
            "VALUES ('900:901', 900, 901, 'x')",
            "SELECT sender_id, recipient_id, text FROM messages "
            "WHERE dialog_id = '900:901' ORDER BY id",
        ):
            cur.execute("EXPLAIN " + sql)
            plan = "\n".join(r["QUERY PLAN"] for r in cur.fetchall())
            assert "Task Count: 1" in plan, plan
    db.rollback()


def test_lady_gaga_spreads_over_shards(client, users, db):
    """Сверхактивный отправитель: записи расходятся минимум по 4 из 8 шардов."""
    a = users["A"]
    recipients = []
    for i in range(20):
        username = f"ladytest_{uuid4().hex}"
        r = client.post("/user/register", json={
            "username": username, "password": PASSWORD,
            "first_name": "Тест", "last_name": "Тестов",
            "birth_date": "1990-01-01", "gender": "male",
        })
        assert r.status_code == 201, r.text
        recipients.append(r.json()["id"])
    for i, rid in enumerate(recipients):
        r = client.post(f"/dialog/{rid}/send", json={"text": f"lady-gaga-{i}"},
                        headers=auth(a["token"]))
        assert r.status_code == 200, r.text
    shards = set()
    with db.cursor() as cur:
        for rid in recipients:
            cur.execute("SELECT get_shard_id_for_distribution_column('messages', %s) AS s",
                        (dialog_id(a["id"], rid),))
            shards.add(cur.fetchone()["s"])
        cur.execute("DELETE FROM messages WHERE sender_id = %s AND text LIKE 'lady-gaga-%%'",
                    (a["id"],))
    db.commit()
    assert len(shards) >= 4, f"горячий пользователь попал в <4 шардов: {shards}"