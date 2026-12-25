smoothie protocol
===

This crate (`smoothie-protocol`) defines shared IPC, domain data models, binary framing, and local transport contract. Clients (`smoothie-ctl` and future GUIs) depend only on this crate, and all backend components stay isolated in the `smoothie-daemon` crate.

Anyone who wants their own Spotify client could wire up a unique frontend to this protocol crate for a ready and reliable backend.

