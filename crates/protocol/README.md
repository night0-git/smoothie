protocol
===

This crate defines shared IPC, domain data models, binary framing, and local transport contract. Clients (`ctl` and future GUIs) depend only on this crate, and all backend components stay isolated in the `daemon` crate.

