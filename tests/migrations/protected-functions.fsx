// Run with dotnet fsi --lib:<host build output> after a host-native build.
#r "OzmaDB.dll"

open OzmaDB.SQL.AST
open OzmaDB.SQL.DDL
open OzmaDB.Operations.UserDefinedDDL

let viewer schema =
    { Schema = Some(SQLName schema)
      Name = SQLName "bot_viewers" }

let registered = viewer "public"
let other = SODropFunction(viewer "other", [||])
let unrelated = SODropSchema(SQLName "obsolete")
let plan = [| other; SODropFunction(registered, [||]); unrelated |]

let matches expected actual =
    Array.length expected = Array.length actual
    && Array.forall2 (fun x y -> obj.ReferenceEquals(x, y)) expected actual

if
    not (
        protectUserFunctions (Set.singleton registered) plan
        |> matches [| other; unrelated |]
    )
then
    failwith "Only the registered function should survive migration"

if not (protectUserFunctions Set.empty plan |> matches plan) then
    failwith "An empty registry must leave the migration unchanged"
