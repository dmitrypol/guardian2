# Guardian

Guardian is a Rust daemon for monitoring Redis and Valkey replication groups. Each group belongs
to one cell of Guardians. All Guardians in that cell monitor the primary and discover replicas
using Valkey GLIDE. Guardians in other cells learn the group's topology through gossip and can
answer client discovery requests.

## Start two local cells

From the checkout, run:

```sh
examples/start-local.sh
```

The script builds Guardian and starts six processes on loopback. The west cell uses HTTP ports
17300–17302 and the east cell uses 17303–17305. Each process also accepts RESP2 connections on
its corresponding port in 26379–26384. The script writes credentials, one TOML file per process,
and logs under `tmp/guardian-local/`. Supply another directory as the first argument to choose a
different location. Ctrl+C stops the processes. Running the script again reuses their saved state.

With a Redis or Valkey primary running on port 6379, use a second terminal to register it through
any Guardian. The response gives the owning cell, current primary, replicas, and failover generation.

```sh
state=tmp/guardian-local
admin=$(cat "$state/admin.token")
api=http://127.0.0.1:17304
curl -fsS -H "Authorization: Bearer $admin" -H 'Content-Type: application/json' \
  -d '{"name":"cache","address":"127.0.0.1:6379"}' "$api/v1/servers"
curl -fsS -H "Authorization: Bearer $admin" "$api/v1/stats"
```

A registration can name the primary or an online replica. Guardian keeps the replication group
together, including replicas discovered later. An unreachable endpoint may be registered ahead of
startup as the expected primary. Registering the same name and primary again is idempotent.
Placement selects the eligible cell with the most free **group slots**, breaking ties by cell name.
Eligibility requires direct responses from the configured quorum and a majority of that cell's
voting roster. Setting a cell's capacity to zero closes it to new groups. Existing groups keep
their assignments.

## Management API

Send the cluster token in the HTTP `Authorization: Bearer` header.

| Endpoint | Behavior |
| --- | --- |
| `POST /v1/servers` | Register a named replication group. Accepts `name` and an IP:port in `address` (also accepted as `primary`). |
| `GET /v1/servers` | Return the local catalog, keyed by group name, including the current primary and known replicas. |
| `GET /v1/stats` | Report total groups and servers and, for every cell, group slots, assigned groups, known servers, and reachable Guardians. Each distinct monitored primary or replica counts once. |
| `GET /v1/config` | Show the responding node, voting roster, catalog revision, and shared settings. |
| `PUT /v1/config` | Replace shared settings, persist the change, then request acknowledgments from every Guardian. |
| `GET /v1/config/status` | Contact all members and compare their settings with the responding node. Includes each member's reachability, match and revision. |

For example, set the failure threshold to three seconds and give the east cell 80 slots:

```sh
curl -si -X PUT -H "Authorization: Bearer $admin" -H 'Content-Type: application/json' \
  -d '{"quorum":2,"down_after_ms":3000,"capacity":100,"cell_capacity":{"east":80}}' \
  "$api/v1/config"
curl -fsS -H "Authorization: Bearer $admin" "$api/v1/config/status"
```

A `200` update response means every configured Guardian acknowledged those settings. A `202`
means the change is durable and lists the members still pending. Reachable peers relay updates,
and a restarted Guardian catches up through gossip. Status reports are point-in-time observations.
Omitted settings on replacement take the defaults of quorum 2, 5,000 ms, 100 group slots, and
an empty override map. Use GET before replacing settings to preserve existing overrides.

## Cell failover and client discovery

Each Guardian independently times transport failures of its assigned primaries. The owner cell
requires both the configured quorum and a strict majority of its fixed voting roster. Guardians
persist election promises and accepted candidates before acknowledging them. A later proposer
adopts the highest previously accepted candidate returned by its prepare quorum. Eligible replicas
must follow the expected primary, have positive priority, be sufficiently current, and have
finished their initial synchronization. Lower replica priority wins, followed by higher
replication offset and then address.

Once authorized, Guardian promotes the chosen replica, verifies its role, records the new generation,
and reconfigures the other replicas and a returning old primary. Guardians exchange policy revisions
and per-group topology between cells. Concurrent policy updates preserve newer failover generations.
The configured catalog coordinator serializes registrations, admission of newly discovered replica addresses, and settings writes. Those operations
require it to be reachable. An existing group can fail over with its own cell majority while the
coordinator is offline.

Clients can look up the current primary through any Guardian's optional Sentinel RESP2 listener.
Use the read-only password in `tmp/guardian-local/discovery.token` at the prompt:

```sh
valkey-cli -2 -p 26379 --askpass SENTINEL GET-MASTER-ADDR-BY-NAME cache
```

The listener supports AUTH, PING, primary lookup, MASTER(S)/PRIMARY/PRIMARIES, and REPLICAS/SLAVES.
HTTP provides the management commands. As with Sentinel, Redis/Valkey replication is asynchronous,
and a partitioned old primary can still accept writes. Data-server role commands have no Guardian
epoch fencing. If an elected replica disappears before promotion completes, recovery of that
generation waits for the chosen replica to return. Applications need to rediscover the primary and reconnect after failover.

## Run on separate hosts

Start each process with `guardian --config /path/to/guardian.toml`. Use the script-generated TOMLs
as examples. Give every node a unique `id`, `listen`, and writable file. Configure the same
`peers` voting roster, `coordinator` ID, and `cluster_token` on every node. Each advertised
`peers.<id>.addr` must be reachable by the other Guardians. For client discovery, set
`resp_listen` and a separate `discovery_token`. Place cell voters on independent hosts.
Roster and identity are bootstrap configuration. Changing voters requires coordinated offline
reconfiguration. Runtime policy, topology, and votes are atomically written to the local TOML.

The listeners use plain TCP. Use a trusted private network or an encrypted tunnel between hosts.
Use literal IP addresses for monitored endpoints and replica announcements. For password-protected
data servers, set `GUARDIAN_VALKEY_PASSWORD` and optionally `GUARDIAN_VALKEY_USERNAME` on each
Guardian. Configure replication credentials on the data servers themselves. The monitoring account
needs INFO, REPLICAOF, and, on servers launched from a config file, CONFIG REWRITE to persist role
changes across data-server restarts.

## Build and test

Use Rust 1.94.1 or later and the native build prerequisites for Valkey GLIDE (including a C
toolchain, CMake and protoc). Run `cargo build --locked --release` for the daemon. Run
`cargo test --locked` with a local `valkey-server` on PATH, or set `VALKEY_SERVER` to a Redis server executable. Integration tests use
temporary configurations and loopback ports to exercise separate Guardians and real data servers.

The design references the [original Rust Guardian](https://github.com/dmitrypol/guardian) and
[Valkey Sentinel](https://valkey.io/topics/sentinel/). Data-server communication uses the
[Valkey GLIDE Rust client](https://github.com/valkey-io/valkey-glide/tree/main/rust).
