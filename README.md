# distributed-cache

An in-memory cache spread over several nodes, in Go.

Keys are split across the nodes with a consistent hash ring, each key is kept on
3 of them, and the client pings the nodes so it knows which ones are down. You
can kill a node and reads and writes keep working.

## Running it

```
go run .
```

That starts 4 nodes in one process, each on its own port, and gives you a
prompt. Commands: `put k v`, `get k`, `del k`, `kill N`, `revive N`, `status`,
`exit`.

Worth trying:

```
put name shubham
status
kill 1
get name
```

The value still comes back with a node down.

Tests:

```
go test ./dc/
go test ./dc/ -race
go test ./dc/ -run Throughput -v
```

## How it works

Nodes are deliberately dumb. Each one is a map behind a small HTTP API and knows
nothing about the ring, the replicas, or the other nodes. Everything interesting
is in the client.

### Placing keys

Node addresses and keys are hashed onto the same circle of numbers. A key
belongs to the first node clockwise from where it lands.

The obvious alternative is `hash(key) % numberOfNodes`, but that falls apart as
soon as the node count changes, because `% 4` and `% 5` disagree for almost
every key. Going from 4 nodes to 5:

| | keys that move |
|---|---|
| `hash % N` | 79.8% |
| consistent hashing | 17.3% |

Both numbers come from tests in `ring_test.go`. Moving 80% of the keys at once
means almost everything turns into a cache miss in the same second, and all of
that lands on whatever database sits behind the cache.

Each node is placed at 150 points on the circle instead of one. That keeps the
split reasonably even, and it means a dead node's keys get shared out among all
the others instead of dumped on its single neighbour.

### Copies and quorum

A key goes to the next 3 distinct nodes clockwise. A write is sent to all 3 at
once and counts as done when 2 of them reply. Waiting for a majority rather than
all 3 means one slow or dead node cannot hold up the write. A read takes the
first replica that answers.

### Noticing a dead node

The client hits `/health` on every node every 300ms. Three failures in a row and
the node is treated as dead, one success and it is back. Three rather than one,
because networks drop packets and you do not want to evict a healthy node over a
hiccup.

Dead nodes are skipped when picking replicas, so the walk around the ring just
carries on to the next live node.

## Speed

| | ops/sec | p50 | p99 |
|---|---|---|---|
| writes (3 copies, quorum 2) | 37,000 | 1.4ms | 8.3ms |
| reads | 124,000 | 350µs | 2.5ms |

There was a bug here worth writing down. The benchmark ran at 11k writes/sec and
the tests failed at random with `connect: can't assign requested address`.

That error means the machine ran out of ephemeral ports. Go's default HTTP
transport keeps only 2 idle connections per host, so with 64 goroutines running
at once nearly every request opened a fresh socket and then dropped it, and each
dropped socket holds its port in TIME_WAIT for about a minute. Eventually there
were none left.

Raising `MaxIdleConnsPerHost` so connections get reused fixed the failures, and
also made it about 3x faster, because it stopped paying for a TCP handshake on
every request.

## Files

| File | What is in it |
|---|---|
| `dc/ring.go` | the hash ring and replica lookup |
| `dc/client.go` | replication, quorum, heartbeats, connection pooling |
| `dc/node.go` | one node: a map and an HTTP API |
| `main.go` | starts 4 nodes and the prompt |

## What is missing

- No consensus and no conflict resolution. Two writes to the same key at the
  same time can leave replicas disagreeing. Fine for a cache, not for a
  database.
- A node that comes back after being down still holds its old data, and there is
  no read repair or hinted handoff to correct it.
- A new node owns its slice of the ring but starts empty, so those keys miss
  until something writes them again.
- Every client keeps its own idea of who is alive, so two clients can disagree.
  Real systems gossip that between nodes instead.
