smoothie daemon
===

This crate is the core backend of Smoothie. It contains the entrypoint for the `smoothied` daemon and is made up of these internal components: `store` (SQLite WAL/FTS5), `builder` (pure queue and playlist transforms), `net` (OAuth PKCE, HTTP/2 pool, scheduler), `playback` (pluggable playback backend with Soloist as default), `sync` (Connect FSM), `ipc` (multi-client server, command router, delta library sync).

The `extras` module holds the vanilla services that the official Spotify client ships with. It comes with this crate by default, you can either exclude it, or import only some certain individual extra features you want. See [`Cargo.toml`](./Cargo.toml).
