---
type: fix
---

- `lore-transport`: Fixed a gRPC client keeping a storage stream open on its connection after the
  session it served stopped, so a long-lived client held one more open stream for every session it
  had ever read or written through. Behind a proxy or server that limits concurrent streams, such
  a client's new requests then waited without reaching the server until they timed out.
