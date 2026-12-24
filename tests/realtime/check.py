"""Check the WebSocket stream on an isolated, security-disabled OzmaDB instance.

Requires websockets>=12. Run python3 tests/realtime/check.py --port 5099 --metrics
with no other subscribers. Omit --metrics to check the wire protocol alone.
"""

import argparse
import json
import re
from collections import Counter
from contextlib import contextmanager
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from websockets.sync.client import connect

SCHEMA = "rt_" + uuid4().hex[:12]
STUDENTS = f"{SCHEMA}.students"
PAYMENTS = f"{SCHEMA}.payments"
ENTRIES = "/views/anonymous/entries"


def post(path, **body):
    request = Request(BASE + path, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def tx(*ops):
    return post("/transaction/", operations=ops)["results"]


def insert(table, schema=SCHEMA, **fields):
    return {"type": "insert", "entity": {"schema": schema, "name": table}, "fields": fields}


def update(table, key, **fields):
    return {"type": "update", "entity": {"schema": SCHEMA, "name": table}, "id": key, "fields": fields}


def delete(table, key):
    return {"type": "delete", "entity": {"schema": SCHEMA, "name": table}, "id": key}


@contextmanager
def fixture():
    schema_id = tx(insert("schemas", "public", name=SCHEMA))[0]["id"]
    try:
        columns = {
            "teachers": {"name": "string"},
            "students": {
                "name": "string",
                "score": "int",
                "note": "string",
                "teacher": f"reference({SCHEMA}.teachers)",
            },
            "payments": {"student": f"reference({STUDENTS})", "amount": "int"},
            "members": {"name": "string"},
        }
        created = tx(*(insert("entities", "public", name=k, schema_id=schema_id) for k in columns))
        tables = {name: row["id"] for name, row in zip(columns, created)}
        tables["scholars"] = tx(
            insert("entities", "public", name="scholars", schema_id=schema_id, parent_id=tables["members"])
        )[0]["id"]
        columns["scholars"] = {"grant_amount": "int"}
        tx(
            *(
                insert(
                    "column_fields", "public", entity_id=tables[table], name=name, type=typ, is_nullable=True
                )
                for table, fields in columns.items()
                for name, typ in fields.items()
            )
        )
        tx(
            insert(
                "user_views",
                "public",
                name="roster",
                schema_id=schema_id,
                query=f"select id, name from {STUDENTS} order by id",
            )
        )
        t1, t2 = [r["id"] for r in tx(insert("teachers", name="A"), insert("teachers", name="B"))]
        students = tx(
            *(
                insert("students", name=name, score=10 * i, teacher=t1 if i <= 2 else t2)
                for i, name in enumerate("abcde", start=1)
            )
        )
        a, b, c, d, e = [r["id"] for r in students]
        payments = tx(*(insert("payments", student=k, amount=n) for k, n in [(a, 2), (a, 3), (b, 5), (d, 8)]))
        _, scholar = tx(insert("members", name="member"), insert("scholars", name="scholar", grant_amount=25))
        yield t1, (a, b, c, d, e), payments[0]["id"], scholar["id"]
    finally:
        tx({"type": "recursiveDelete", "entity": {"schema": "public", "name": "schemas"}, "id": schema_id})


def counters():
    with urlopen(BASE + "/metrics", timeout=10) as response:
        lines = response.read().decode()
    pattern = r'ozmadb_realtime_(refresh|projected_rows)_total\{strategy="(\w+)"\} ([^\s]+)'
    return Counter({(name, mode): float(value) for name, mode, value in re.findall(pattern, lines)})


def apply_patch(result, patch):
    old = result["rows"]
    rows = old[: patch["length"]]
    rows.extend([None] * (patch["length"] - len(rows)))
    for dst, src in patch["moves"]:
        rows[dst] = old[src]
    for entry in patch["rows"]:
        rows[entry["index"]] = entry["row"]
    attrs = ("attributes", "columnAttributes", "argumentAttributes")
    return {"rows": rows, **{k: patch[k] for k in attrs}}


def check_stream(ws, request, steps, *, path=ENTRIES, copies=1, backlog=False, reference_query=None):
    baselines = [post(path, realtimeRows=True, **request) for _ in range(copies)]
    if reference_query:
        request = {**request, "query": reference_query}
        assert baselines[0]["result"] == post(path, **request)["result"]
    if request.get("deferRequestLinesNumber"):
        assert baselines[0]["deferredRequestLinesNumber"]
        assert baselines[0]["result"]["attributes"]["total"] is None
        request = {**request, "deferRequestLinesNumber": False}

    for strategy, projected, *operations in steps:
        print(f"Checking {strategy} on {request.get('query', path)}", flush=True)
        pending = {b["realtime"]["cursor"]: b for b in baselines}
        assert len(pending) == copies
        first = baselines[0]["realtime"]
        before = counters() if METRICS else None
        if backlog:
            # Replay multiple committed revisions from a single, older cursor.
            for op in operations:
                tx(op)
        ws.send(json.dumps({"topics": list(first["topics"]), "cursors": list(pending)}))
        hello = json.loads(ws.recv(timeout=10))
        if not backlog:
            assert hello["topics"] == first["topics"]
            tx(*operations)

        while pending:
            event = json.loads(ws.recv(timeout=10))
            assert "fallback" not in event, "The server requested an HTTP reload"
            if "cursor" not in event:
                continue
            b = pending.pop(event["cursor"])
            assert event["realtime"]["topics"] != b["realtime"]["topics"]
            b["result"] = apply_patch(b["result"], event["patch"])
            b["realtime"] = event["realtime"]

        expected = post(path, **request)
        for b in baselines:
            assert b["result"] == expected["result"], (b["result"], expected["result"])
            assert b["realtime"]["topics"] == expected["realtime"]["topics"]

        if METRICS:
            delta = counters() - before
            refreshes = {mode: n for (kind, mode), n in delta.items() if kind == "refresh"}
            assert refreshes == Counter([strategy] + ["shared"] * (copies - 1)), delta
            if projected is not None:
                assert sum(n for (kind, _), n in delta.items() if kind == "projected_rows") == projected, delta


def check_reconnect(ws, path, student):
    def subscribe(connection, snapshot):
        connection.send(json.dumps({"topics": list(snapshot["topics"]), "cursors": [snapshot["cursor"]]}))
        return json.loads(connection.recv(timeout=10))

    initial = post(path, realtimeRows=True)
    source = initial["realtime"]
    ticket = post("/views/realtime-ticket")["ticket"]
    with connect(BASE.replace("http:", "ws:") + "/views/realtime", close_timeout=1) as other:
        other.send(ticket)
        assert subscribe(ws, source)["topics"] == source["topics"]
        tx(update("students", student, name="before reconnect"))
        assert json.loads(ws.recv(timeout=10))["topics"] != source["topics"]
        first = json.loads(ws.recv(timeout=10))
        assert first["cursor"] == source["cursor"]
        assert subscribe(ws, first["realtime"])["topics"] == first["realtime"]["topics"]
        # Another connection may still have the old cursor when the first acknowledges its patch.
        assert subscribe(other, source)["topics"] == first["realtime"]["topics"]
        late = json.loads(other.recv(timeout=10))
        assert late["cursor"] == source["cursor"] and late["patch"] == first["patch"]
        assert late["realtime"]["cursor"] != first["realtime"]["cursor"]
        assert apply_patch(initial["result"], late["patch"]) == post(path)["result"]


def check_filters_and_history(ws, a, b, e, payment):
    query = f"select id, name, score from {STUDENTS} order by id"
    check_stream(
        ws,
        {"query": query, "chunk": {"limit": 2, "search": "a"}},
        [
            ("row", 1, update("students", a, score=99)),
            ("page", 1, update("students", e, name="match a")),
            ("page", 0, update("students", a, name="other")),
        ],
    )
    where = {"expression": "score > 10", "arguments": {}}
    check_stream(
        ws,
        {"query": query, "chunk": {"offset": 1, "limit": 1, "where": where}},
        [("page", 1, update("students", b, score=2)), ("page", 1, update("students", b, score=66))],
    )
    check_stream(
        ws,
        {"query": f"select @n = (select count(*) from {PAYMENTS}), id, name from {STUDENTS} order by id"},
        [("skip", 0, insert("payments", amount=10, student=a))],
    )
    move = f"update {PAYMENTS} set student={e} where id={payment}"
    remove = f"delete from {PAYMENTS} where student={e}"
    check_stream(
        ws,
        {
            "query": f"select s.id, (select sum(p.amount) from {PAYMENTS} as p where p.student = s.id) "
            f"as total from {STUDENTS} as s order by s.id"
        },
        [
            ("aggregate", 2, {"type": "command", "command": move}),
            ("aggregate", 1, {"type": "command", "command": remove}),
        ],
    )
    payload = ",".join("('bulk', 1)" for _ in range(508))
    bulk = f"insert into {STUDENTS} (name, score) values {payload}"
    check_stream(
        ws,
        {"query": query, "chunk": {"limit": 2}},
        [
            ("page", 0, {"type": "command", "command": bulk}),
            ("full", 2, {"type": "command", "command": f"update {STUDENTS} set name='bulk updated'"}),
        ],
    )


def run():
    with fixture() as (teacher, (a, b, c, d, e), payment, scholar):
        opted_out = post(ENTRIES, query=f"select @realtime = false, id from {STUDENTS}", realtimeRows=True)
        assert not opted_out["realtime"].get("cursor")

        roster = f"/views/by_name/{SCHEMA}/roster/entries"
        before = post(roster)
        try:
            tx(update("students", a, name="rolled back"), update("students", -1, name="missing"))
        except HTTPError as exc:
            assert exc.code == 404 and json.load(exc)["operation"] == 1
        else:
            raise AssertionError("Transaction should have failed")
        assert before == post(roster), "Rollback must not alter rows or topic revisions"

        ticket = post("/views/realtime-ticket")["ticket"]
        with connect(BASE.replace("http:", "ws:") + "/views/realtime", close_timeout=1) as ws:
            ws.send(ticket)
            check_stream(
                ws,
                {},
                [
                    ("row", 2, update("students", a, name="late A"), update("students", b, name="late B")),
                ],
                path=roster,
                backlog=True,
            )
            command = {
                "type": "command",
                "command": f"update {STUDENTS} set name = 'via command' where id = {a}",
            }
            check_stream(
                ws,
                {},
                [
                    ("row", 1, update("students", a, name="renamed")),
                    ("skip", 0, update("students", a, note="not projected")),
                    ("row", 1, update("students", b, name="first"), update("students", b, name="second")),
                    ("row", 1, command),
                ],
                path=roster,
            )
            check_stream(ws, {}, [("row", 1, update("students", d, name="shared"))], path=roster, copies=2)
            check_stream(
                ws,
                {
                    "query": f"select id, name, score from {STUDENTS} where score > 0 order by score, id",
                    "chunk": {"offset": 1, "limit": 2},
                },
                [
                    ("row", 1, update("students", b, name="visible")),
                    ("skip", 0, update("students", e, name="off page")),
                    ("page", 1, update("students", b, score=35)),
                    ("page", 1, update("students", c, score=-1)),
                    ("page", 1, update("students", c, score=15)),
                    ("page", 1, delete("students", c)),
                    ("page", 1, insert("students", name="new", score=10)),
                ],
            )
            # Three students tie across the page boundary. The two lowest IDs must win.
            tied = f"select id, name, score from {STUDENTS} order by score"
            check_stream(
                ws,
                {"query": tied, "chunk": {"limit": 2}},
                [("page", 1, update("students", b, score=10))],
                reference_query=tied + ", id",
            )
            check_stream(
                ws,
                {"query": f"select id, teacher=>name as instructor from {STUDENTS} order by id"},
                [("related", 2, update("teachers", teacher, name="renamed"))],
            )
            check_stream(
                ws,
                {
                    "query": f"select s.id, t.name as instructor from {STUDENTS} as s "
                    f"left join {SCHEMA}.teachers as t on s.teacher = t.id order by s.id"
                },
                [("related", 2, update("teachers", teacher, name="active"))],
            )
            check_stream(
                ws,
                {
                    "query": f"select id, name from {STUDENTS} where teacher=>name = 'active' order by id",
                    "chunk": {"limit": 2},
                },
                [("page", 0, update("teachers", teacher, name="inactive"))],
            )
            check_stream(
                ws,
                {
                    "query": f"select id, name, case when sub_entity oftype {SCHEMA}.scholars "
                    f"then grant_amount else null end as aid from {SCHEMA}.members order by id"
                },
                [("row", 1, update("scholars", scholar, grant_amount=30))],
            )
            check_stream(
                ws,
                {
                    "query": f"select s.id, (select sum(p.amount) from {PAYMENTS} as p "
                    f"where p.student = s.id and p.student=>score > 0) as total from {STUDENTS} as s order by s.id"
                },
                [("aggregate", 1, update("payments", payment, amount=4))],
            )
            check_stream(
                ws,
                {
                    "query": f"select s.id, (select sum(p.amount) from {PAYMENTS} as p where p.student = s.id) "
                    f"as total from {STUDENTS} as s order by s.id"
                },
                [
                    ("aggregate", 1, update("payments", payment, amount=7)),
                    ("aggregate", 2, update("payments", payment, student=b)),
                ],
            )
            check_stream(
                ws,
                {
                    "query": f"select student, sum(amount) as total from {PAYMENTS} "
                    "group by student order by student"
                },
                [
                    ("aggregate", 1, update("payments", payment, amount=9)),
                    ("aggregate", 2, update("payments", payment, student=None)),
                    ("aggregate", 1, update("payments", payment, student=e)),
                    ("aggregate", 0, delete("payments", payment)),
                    ("aggregate", 1, insert("payments", student=e, amount=11)),
                ],
            )
            check_stream(
                ws,
                {
                    "query": "select @total = request_lines_number(), id, name "
                    f"from {STUDENTS} where score > 0 order by id",
                    "chunk": {"limit": 2},
                    "deferRequestLinesNumber": True,
                },
                [
                    ("row", 1, update("students", a, name="counted")),
                    ("page", 1, update("students", a, score=-1)),
                ],
            )
            check_stream(
                ws,
                {
                    "query": "select id, row_number() over (order by score, id) as rn "
                    f"from {STUDENTS} order by id"
                },
                [("full", None, update("students", a, score=75))],
            )
            check_stream(
                ws,
                {"query": f"select distinct id, name from {STUDENTS} order by id"},
                [("full", None, update("students", a, name="distinct"))],
            )
            check_reconnect(ws, roster, a)

    with fixture() as (_, (a, b, _, _, e), payment, _):
        ticket = post("/views/realtime-ticket")["ticket"]
        with connect(BASE.replace("http:", "ws:") + "/views/realtime", close_timeout=1) as ws:
            ws.send(ticket)
            check_filters_and_history(ws, a, b, e, payment)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True, help="Disposable localhost OzmaDB HTTP port")
    parser.add_argument(
        "--metrics", action="store_true", help="Check refresh strategy and projected row counts"
    )
    args = parser.parse_args()
    BASE = f"http://127.0.0.1:{args.port}"
    METRICS = args.metrics
    try:
        run()
    except HTTPError as exc:
        raise RuntimeError(exc.read().decode()) from exc
    print("Realtime checks passed")
