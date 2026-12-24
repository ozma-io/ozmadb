import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import psycopg
import pytest

BASE_URL = os.environ.get("OZMADB_TEST_URL", "http://127.0.0.1:5099")
DATABASE_URL = os.environ.get("OZMADB_TEST_DATABASE_URL", "postgresql://ozmadb_worker_test:ozmadb_worker_test@localhost:55439/ozmadb_worker_test")
SCHEMA = "worker_test"


def check(resp):
    assert resp.status_code == 200, f"{resp.status_code} {resp.text}"
    return resp.json()


def rows(client, query):
    body = check(client.get("/views/anonymous/entries", params={"__query": query}))
    return [[v["value"] for v in row["values"]] for row in body["result"]["rows"]]


def queue_rows(query):
    """Queue tables are not visible from OzmaQL."""
    with psycopg.connect(DATABASE_URL) as conn:
        return [list(row) for row in conn.execute(query).fetchall()]


def transaction(client, *operations):
    return check(client.post("/transaction/", json={"operations": list(operations)}))["results"]


def insert(client, schema, name, /, **fields):
    op = {"type": "insert", "entity": {"schema": schema, "name": name}, "fields": fields}
    return transaction(client, op)[0]["id"]


def update(client, name, id, /, **fields):
    transaction(client, {"type": "update", "entity": {"schema": SCHEMA, "name": name}, "id": id, "fields": fields})


def run_action(client, name, /, **args):
    return client.post(f"/actions/{SCHEMA}/{name}/run", json=args)


def wait_for(condition, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if condition():
            return
        time.sleep(0.1)
    raise AssertionError("Timed out")


def instant(minutes):
    return (datetime.now(timezone.utc) + timedelta(minutes=minutes)).isoformat()


@pytest.fixture(scope="module")
def receiver():
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def handle_any(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
            requests.append((self.command, self.path, body))
            time.sleep(0.3)
            self.send_response(500 if self.path == "/fail" else 200)
            self.end_headers()
            self.wfile.write(b"{}")

        do_GET = do_POST = handle_any

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", requests
    server.shutdown()


@pytest.fixture(scope="module")
def client():
    client = httpx.Client(base_url=BASE_URL, timeout=60)
    for (id,) in rows(client, f"select id from public.schemas where name = '{SCHEMA}'"):
        op = {"type": "recursiveDelete", "entity": {"schema": "public", "name": "schemas"}, "id": id}
        transaction(client, op)

    schema_id = insert(client, "public", "schemas", name=SCHEMA)

    def entity(name, /, **columns):
        id = insert(client, "public", "entities", schema_id=schema_id, name=name)
        for column, type in columns.items():
            insert(client, "public", "column_fields", entity_id=id, name=column, type=type, is_nullable=True)
        return id

    def action(name, body):
        function = "export default async function handler(args) {\n" + body + "\n}\n"
        insert(client, "public", "actions", schema_id=schema_id, name=name, function=function)

    events_id = entity("events", start_at="datetime", end_at="datetime", title="string")
    entity("log", field="string")
    entity("counter", value="int")
    secrets_id = entity("secrets", name="string", owner="string")

    insert(
        client,
        "public",
        "triggers",
        schema_id=schema_id,
        trigger_entity_id=events_id,
        name="on_time",
        time="AFTER",
        on_time_fields=["start_at", "end_at"],
        procedure=f"""export default async function handler(event) {{
    await OzmaDB.insertEntry({{ schema: '{SCHEMA}', name: 'log' }}, {{ field: JSON.stringify(event) }});
}}""",
    )

    entity_ref = f"{{ schema: '{SCHEMA}', name: 'counter' }}"
    increment = f"""
    const rows = (await OzmaDB.getUserView({{ type: 'anonymous', query: 'select id, value from {SCHEMA}.counter' }})).result.rows;
    const [id, value] = rows[0].values.map(v => v.value);
    await OzmaDB.updateEntry({entity_ref}, id, {{ value: value + 1 }});
"""
    action("request_and_increment", "await OzmaDB.httpRequest({ method: args.method, url: args.url, retries: 0 });" + increment)
    action("enqueue", "await OzmaDB.enqueueHttpRequest({ url: args.url, body: args.body, maxRetries: args.maxRetries });")
    action("mute", "OzmaDB.muteEvents(); return { muted: true };")
    action("write_event", "OzmaDB.writeEvent({ marker: args.marker });")

    role_id = insert(client, "public", "roles", schema_id=schema_id, name="limited")
    role_entity_id = insert(
        client, "public", "role_entities", role_id=role_id, entity_id=secrets_id, select="owner = 'me'"
    )
    for field in ("name", "owner"):
        insert(
            client, "public", "role_column_fields", role_entity_id=role_entity_id, column_name=field, select="true"
        )

    def view(name, query):
        insert(client, "public", "user_views", schema_id=schema_id, name=name, query=query)

    view("restricted", f"select name from {SCHEMA}.secrets")
    view("superuser", f"select name from {SCHEMA}.secrets with superuser role")
    view(
        "mixed",
        f"select name, (select count(1) from {SCHEMA}.secrets with superuser role) as total from {SCHEMA}.secrets",
    )
    action(
        "read_view",
        f"""return await OzmaDB.pretendRole({{ schema: '{SCHEMA}', name: 'limited' }}, async () => {{
    const view = await OzmaDB.getUserView({{ type: 'named', ref: {{ schema: '{SCHEMA}', name: args.name }} }});
    return {{ rows: view.result.rows.map(row => row.values.map(v => v.value)) }};
}});""",
    )
    insert(client, SCHEMA, "secrets", name="mine", owner="me")
    insert(client, SCHEMA, "secrets", name="foreign", owner="other")

    yield client
    client.close()


def test_outbox_delivers_once_under_concurrent_enqueues(client, receiver):
    url, requests = receiver
    count = 12
    with ThreadPoolExecutor(6) as pool:
        for resp in pool.map(lambda i: run_action(client, "enqueue", url=f"{url}/once", body=str(i)), range(count)):
            check(resp)

    pending = "select id from public.outbox_messages where completed_at is null"
    wait_for(lambda: not queue_rows(pending), timeout=30)
    bodies = sorted(int(body) for _, path, body in requests if path == "/once")
    assert bodies == list(range(count))


def test_outbox_reports_failure_after_retries(client, receiver):
    url, requests = receiver
    check(run_action(client, "enqueue", url=f"{url}/fail", body="x", maxRetries=0))
    query = f"select last_status_code, attempts from public.outbox_messages where url = '{url}/fail' and completed_at is not null"
    wait_for(lambda: queue_rows(query))
    assert queue_rows(query) == [[500, 1]]
    assert len([r for r in requests if r[1] == "/fail"]) == 1


def test_updating_one_time_field_does_not_refire_another(client):
    count = f"select count(1) as c from {SCHEMA}.log"
    id = insert(client, SCHEMA, "events", start_at=instant(-5), end_at=instant(60))
    wait_for(lambda: rows(client, count) == [["1"]])

    update(client, "events", id, end_at=instant(120))
    update(client, "events", id, title="changed")
    time.sleep(3)
    assert rows(client, count) == [["1"]]

    tasks = f"select field_name from public.time_trigger_tasks where row_id = {id}"
    assert queue_rows(tasks) == [["end_at"]]

    update(client, "events", id, start_at=instant(-1))
    wait_for(lambda: rows(client, count) == [["2"]])

    transaction(client, {"type": "delete", "entity": {"schema": SCHEMA, "name": "events"}, "id": id})
    assert queue_rows(tasks) == []


@pytest.mark.parametrize("method", ["GET", "POST"])
def test_conflicts_do_not_repeat_unsafe_requests(client, receiver, method):
    url, requests = receiver
    for (id,) in rows(client, f"select id from {SCHEMA}.counter"):
        transaction(client, {"type": "delete", "entity": {"schema": SCHEMA, "name": "counter"}, "id": id})
    insert(client, SCHEMA, "counter", value=0)

    path = f"/conflict-{method}"
    count = 4
    with ThreadPoolExecutor(count) as pool:
        call = lambda _: run_action(client, "request_and_increment", url=url + path, method=method)
        codes = [resp.status_code for resp in pool.map(call, range(count))]

    sent = len([r for r in requests if r[1] == path])
    value = rows(client, f"select value from {SCHEMA}.counter")[0][0]
    assert value == codes.count(200)
    if method == "GET":
        assert codes == [200] * count
        assert sent > count
    else:
        assert 503 in codes
        assert sent == count


def test_superuser_reads_do_not_lift_other_restrictions(client):
    def read(name):
        return check(run_action(client, "read_view", name=name))["result"]["rows"]

    assert read("restricted") == [["mine"]]
    assert sorted(read("superuser")) == [["foreign"], ["mine"]]
    assert read("mixed") == [["mine", "2"]]


def test_muted_events_do_not_leak_into_other_requests(client):
    for _ in range(20):
        check(run_action(client, "mute"))
    for i in range(20):
        check(run_action(client, "write_event", marker=f"marker-{i}"))

    query = "select id from public.events where type = 'writeEvent'"
    wait_for(lambda: len(rows(client, query)) >= 20)


def read_query(client, query, **chunk):
    """Runs a query as the limited role. Queries from actions are trusted, so it has to come from the HTTP API."""
    role = {"schema": SCHEMA, "name": "limited"}
    body = {"query": query, "args": {}, "chunk": chunk, "pretendRole": role}
    return client.post("/views/anonymous/entries", json=body)


def result_rows(resp):
    return [[v["value"] for v in row["values"]] for row in check(resp)["result"]["rows"]]


@pytest.mark.parametrize(
    "call",
    [
        "schema_to_xml('worker_test', true, false, '')::string",
        "table_to_xml('worker_test.secrets', true, false, '')::string",
        "query_to_xml('select 1', true, false, '')::string",
        "pg_read_file('PG_VERSION')",
        "current_setting('server_version')",
        "no_such_function(1)",
    ],
)
def test_roles_cannot_call_unsafe_functions(client, call):
    query = f"select {call} as x"
    # The compiled query must not be reused from an earlier privileged request.
    client.get("/views/anonymous/entries", params={"__query": query})
    resp = read_query(client, query)
    assert resp.status_code != 200
    assert "not allowed" in resp.text or "privileged" in resp.text

    where = {"arguments": {}, "expression": f"{call} is not null"}
    resp = read_query(client, f"select name from {SCHEMA}.secrets", where=where)
    assert resp.status_code != 200


def test_roles_can_call_safe_functions(client):
    query = "select md5('a') as a, concat('a', 'b') as b, coalesce(null, trim(' c ')) as c, upper('d') as d"
    assert result_rows(read_query(client, query))[0][1:] == ["ab", "c", "D"]


def test_single_row_attributes_respect_permissions(client):
    query = f"with a as (select name from {SCHEMA}.secrets) select @total = (select count(1) from a), name from a"
    resp = read_query(client, query, limit=1)
    assert result_rows(resp) == [["mine"]]
    assert str(resp.json()["result"]["attributes"]["total"]) == "1"
