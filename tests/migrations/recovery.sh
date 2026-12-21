#!/usr/bin/env bash
# Usage: bash tests/migrations/recovery.sh <OzmaDB image> <published linux-x64 OzmaDB executable>
set -euo pipefail
image=${1:?specify an OzmaDB runtime image}
binary=$(realpath "${2:?specify a published executable}")
network=$(docker network create --internal "ozma-recovery-$$")
pg=
app=
cleanup() {
    if [[ -n "$app" ]]; then docker rm -fv "$app" >/dev/null; fi
    if [[ -n "$pg" ]]; then docker rm -fv "$pg" >/dev/null; fi
    docker network rm "$network" >/dev/null
}
trap cleanup EXIT

pg=$(docker run -d --network "$network" --network-alias db -e POSTGRES_HOST_AUTH_METHOD=trust \
    -e POSTGRES_USER=recovery -e POSTGRES_DB=recovery postgres:19)
sql() {
    docker exec -i "$pg" psql -XAt -U recovery -d recovery -v ON_ERROR_STOP=1 "$@"
}
wait_for() {
    for ((i=0; i<90; i++)); do
        if "$@" 2>/dev/null; then return; fi
        sleep 1
    done
    echo "Timed out waiting for $*" >&2
    exit 1
}
database_ready() { docker exec "$pg" pg_isready -h localhost -U recovery >/dev/null; }
registry_ready() { [[ $(sql -c "select count(*) from public.user_functions") == 0 ]]; }
recovery_failed() { docker logs "$app" 2>&1 | grep 'test_broken() is still missing' >/dev/null; }
recovered() { [[ $(sql -c "select test_preserve(),test_dependent(),test_base('x'),to_regprocedure('test_disabled()') is null") == '42|42|2|t' ]]; }

wait_for database_ready
app=$(docker run -d --network "$network" --platform linux/amd64 -e DB_HOST=db -e DB_USER=recovery \
    -e DB_NAME=recovery -e DB_PASSWORD="$(openssl rand -hex 20)" -e AUTH_AUTHORITY=https://localhost/auth \
    -v "$binary:/opt/ozmadb/OzmaDB:ro" "$image")
wait_for registry_ready
docker stop -t 5 "$app" >/dev/null
sql <<'SQL'
create function public.test_preserve() returns int language sql as 'select 42';
create function public.test_base(text) returns int language sql as 'select 2';
insert into public.user_functions(schema_id,name,signature,ddl,priority,enabled)
select s.id,f.* from public.schemas s cross join (values
('test_preserve','()','invalid sql',0,true),
('test_base','()','create function public.test_base() returns int language sql as ''select 6''',1,true),
('test_dependent','()','create function public.test_dependent() returns int language sql as ''select public.test_base()*7''',2,true),
('test_disabled','()','invalid sql',3,false),
('test_broken','()','select 1',4,true)
) f where s.name='public';
SQL
docker start "$app" >/dev/null
wait_for recovery_failed
docker stop -t 5 "$app" >/dev/null
[[ $(sql -c "select to_regprocedure('test_base()') is null and to_regprocedure('test_dependent()') is null") == t ]]
sql -c "delete from public.user_functions where name='test_broken'"
docker start "$app" >/dev/null
wait_for recovered
