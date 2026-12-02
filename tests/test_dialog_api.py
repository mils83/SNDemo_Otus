"""Интеграционные сценарии API диалогов (спека Otus)."""
from conftest import auth


def test_send_list_both_directions(client, users):
    a, b = users["A"], users["B"]
    r = client.post(f"/dialog/{b['id']}/send", json={"text": "привет от A"},
                    headers=auth(a["token"]))
    assert r.status_code == 200
    r = client.post(f"/dialog/{a['id']}/send", json={"text": "ответ B"},
                    headers=auth(b["token"]))
    assert r.status_code == 200
    for who, other in ((a, b), (b, a)):
        r = client.get(f"/dialog/{other['id']}/list", headers=auth(who["token"]))
        assert r.status_code == 200
        body = r.json()
        assert [m["text"] for m in body] == ["привет от A", "ответ B"]
        assert body[0]["from"] == str(a["id"]) and body[0]["to"] == str(b["id"])
        assert body[1]["from"] == str(b["id"]) and body[1]["to"] == str(a["id"])


def test_empty_dialog(client, users):
    # D не участвует в других сценариях: тест не зависит от порядка запуска.
    r = client.get(f"/dialog/{users['D']['id']}/list", headers=auth(users["A"]["token"]))
    assert r.status_code == 200 and r.json() == []


def test_list_isolation(client, users):
    a, b, c = users["A"], users["B"], users["C"]
    r = client.post(f"/dialog/{c['id']}/send", json={"text": "секрет A-C"},
                    headers=auth(a["token"]))
    assert r.status_code == 200
    # сообщения A↔C не видны ни в A↔B, ни в B↔C
    r = client.get(f"/dialog/{b['id']}/list", headers=auth(a["token"]))
    assert "секрет A-C" not in [m["text"] for m in r.json()]
    r = client.get(f"/dialog/{c['id']}/list", headers=auth(b["token"]))
    assert "секрет A-C" not in [m["text"] for m in r.json()]


def test_send_edge_cases(client, users, db):
    a = users["A"]
    h = auth(a["token"])
    assert client.post(f"/dialog/{a['id']}/send", json={"text": "self"}, headers=h).status_code == 400
    assert client.post("/dialog/99999999/send", json={"text": "x"}, headers=h).status_code == 404
    assert client.post(f"/dialog/{users['B']['id']}/send", json={"text": "x"}).status_code == 401
    with db.cursor() as cur:
        cur.execute(
            "SELECT count(*) AS c FROM messages WHERE sender_id = %s AND text IN ('self', 'x')",
            (a["id"],),
        )
        assert cur.fetchone()["c"] == 0