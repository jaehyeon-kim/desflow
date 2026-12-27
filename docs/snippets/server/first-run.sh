# Commands from the Terminal tabs of docs/server/first-run.md.
# tests/docs/test_docs_server.py runs them in this order against a server of its own.

# --8<-- [start:push]
desflow remote sim push main.yaml --name shop
# --8<-- [end:push]

# --8<-- [start:run]
RUN_ID=$(desflow remote run start shop --until 600)
# --8<-- [end:run]

# --8<-- [start:set]
desflow remote run set $RUN_ID Shop.resources.packers.current_cap=4
# --8<-- [end:set]

# --8<-- [start:stop]
desflow remote run stop $RUN_ID
# --8<-- [end:stop]
