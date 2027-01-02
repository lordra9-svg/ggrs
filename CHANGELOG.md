# Changelog

In this document, all notable changes are listed, including bug fixes, breaking changes, and improvements to behaviour or documentation.

## Unreleased

### Breaking changes
- breaking: input packets now carry the frame their inputs are encoded against. Peers and spectators must run the same GGRS version to connect
- breaking: delta-compression length prefixes are now u32 instead of u16, so serialized inputs larger than 64 KiB are represented correctly; peers must run matching versions

### Bug fixes
- fix: input packets are no longer thrown away when a peer resends from its first input before hearing an ack (with input delay above 0), or when it encodes against an input more than `2 * max_prediction` frames old (on slow connections)
- fix: padded input packets with trailing bytes are dropped instead of retaining oversized decode references for later delta-encoded packets
- fix: input batches are encoded as the largest leading prefix that fits the receiver's decoded-size limit, and a single oversized input reports one disconnect instead of queueing an undecodable packet
- fix: input batches are also limited so the serialized input message fits the bundled socket's receive buffer, leaving excess inputs pending and always sending at least one input for custom sockets with larger datagrams
- fix: when an input batch exceeds the socket receive buffer, the largest fitting prefix is found by binary search instead of re-encoding every shorter candidate
- fix: a remote input rejected by the session queue rewinds the protocol acknowledgement so the sender keeps it pending and retransmits it, instead of losing the acknowledged frame and stalling the player
- fix: rewinding a rejected remote input also lowers acknowledgements carried by queued retry packets, so a retry cannot make the sender drop the rejected frame
- fix: a peer-reported disconnect lowers the local last-received input frame to the agreed disconnect frame, so resimulation treats that player as disconnected from the same frame as peers
- fix: a peer-reported disconnect that cannot be reconciled because the required rollback state is gone now returns an explicit `InvalidRequest` error instead of being silently dropped and letting peers diverge
- fix: rollback eligibility accounts for the retained `last_confirmed_frame - 1` input boundary, so a peer-reported disconnect at that boundary replays from the retained state instead of failing
- fix: local input queues are preflighted before committing or advancing, and input delay plus prediction/check window combinations that do not fit the queue are rejected at build time and in `set_input_delay`
- fix: lockstep sessions reserve the extra queue slot used by their delayed confirmation bookkeeping, rejecting input delay 126 while allowing 125
- fix: sync-test and P2P sessions no longer advance while clearing a local input that the queue rejected
- fix: sync-test sessions at the frame limit return `InvalidRequest` before input preflight or checksum processing
- fix: rollback on caught-up player disconnect when the spectator has caught up (fixes issue with desync detection)
- fix: malformed input packets are now discarded with warnings instead of panicking when connection status lengths, start frames, compressed payloads, or decoded player input shapes are invalid
- fix: malformed input packets with an invalid trailing input are discarded as a whole instead of applying their valid prefix and leaving received inputs unretained
- fix: the blank decode reference for a peer's first input is retained, so resends encoded against it keep decoding after more than the pending-output window of frames has been received
- fix: malformed or undecodable input packets are validated before their acknowledgement and connection-status updates are applied, so a discarded packet leaves the protocol state unchanged
- fix: the sender stops queueing inputs at the pending-output window and reports one disconnect, so a single packet can no longer encode more inputs than the receiver accepts
- fix: handshake retry nonces are kept in a bounded window, so a peer that never answers cannot grow the outstanding request set without limit
- fix: a sync-test `advance_frame()` call with missing local input returns `InvalidRequest` before pruning checksum history or scheduling rollback requests, so a rejected call leaves the session unchanged
- fix: input delays larger than the circular input queue are rejected at session start and by `set_input_delay` instead of panicking while filling the queue
- fix: input delays larger than the signed frame type are rejected even on an empty input queue and drop new inputs instead of truncating to a small positive delay
- fix: negative or `NULL_FRAME` time-sync samples are ignored, so a missing frame cannot overwrite an unrelated slot in the rolling window
- fix: UDP send and RTT timestamping no longer panic on serialization failure or a system clock set before the Unix epoch
- fix: input packets whose decoded frame numbers would overflow `i32` are discarded instead of panicking the network loop
- fix: checksum reports received while desync detection is off are ignored instead of tripping a debug assertion, and old-checksum pruning saturates instead of overflowing on peer-controlled frames
- fix: frame-advantage estimation saturates on absurd peer RTT values or FPS settings instead of overflowing the multiplication
- fix: network stats tolerate a system clock that moved backwards between samples
- fix: peer-claimed connection frames no longer overflow input-sequence, disconnect, or outgoing-frame arithmetic; mismatched inputs are ignored with a warning
- fix: input packets that jump more than the bounded pending-output window ahead of the last received frame are discarded instead of pushing frame counters into the future
- fix: time-sync averaging uses i64 sums so extreme peer RTT samples cannot overflow the frame-advantage average
- fix: `confirmed_frame()` returns `NULL_FRAME` instead of panicking when no players remain connected, such as in an all-remote session whose players have all disconnected
- fix: spectator `frames_behind_host()` saturates and out-of-order spectator inputs are ignored instead of asserting
- fix: input packets that expand to more than the bounded pending-output window are discarded before processing
- fix: RLE input streams are validated against a decoded-size limit before `bitfield_rle::decode`, preventing truncated-varint panics and attacker-chosen allocations
- fix: a remote input rejected by the input queue no longer advances the peer connection status past data that was never stored
- fix: an input rejected by the input queue for lack of space keeps its frame retryable instead of advancing the sequential marker and dropping the retried frame
- fix: `confirmed_frame()` is capped at the session's current frame, so a peer-claimed future frame cannot skip un-simulated game state
- fix: padded per-player input slices are rejected instead of being retained as decode references; custom `Input` deserializers must enforce their own allocation bounds because bincode ignores byte limits when decoding from a slice
- fix: input compression uses a u32 length prefix, preventing silent truncation of large serialized inputs
- fix: desync-detection interval and checksum-history arithmetic saturate instead of overflowing on extreme intervals or frame counters
- fix: `confirmed_frame()` only confirms input frames that are actually stored in each player queue, so peer-claimed status cannot trigger missing-input panics
- fix: spectator frame advancement checks for the frame limit instead of overflowing at `i32::MAX`
- fix: P2P frame advancement returns `InvalidRequest` at the frame limit before registering inputs instead of repeatedly reporting an unchanged frame
- fix: sparse-saving frame-gap calculation saturates when the last saved frame is `NULL_FRAME`, avoiding an overflow at the frame limit
- fix: rollback skips loading a `NULL_FRAME` or a not-yet-simulated future frame instead of underflowing or tripping `load_frame` bounds assertions
- fix: discarding confirmed frames on an empty input queue no longer marks a phantom input as present
- fix: input-queue frame arithmetic checks for i32 overflow at the frame limit instead of panicking
- fix: input lookup on an empty queue saturates its offset calculation instead of overflowing when the requested frame is the frame limit
- fix: lockstep `advance_frame_with_wait_timeout` skips the wait instead of panicking when the timeout cannot be represented as an instant
- fix: confirmed-input streaming stops at the frame limit instead of overflowing the spectator frame counter
- fix: protocol disconnect timeouts that cannot be represented as an instant are compared by elapsed time instead of panicking on overflow
- fix: spectator catch-up returns the frames already advanced when a later input is missing instead of discarding them and losing state
- fix: input packets from a spectator address are ignored instead of indexing player state out of bounds
- fix: checksum-report tracking is capped so a peer sending reports for many distinct frames cannot grow it without bound
- fix: adding a spectator when the highest registered handle is the maximum handle is rejected instead of overflowing into an existing handle
- fix: input-queue delay-gap fill and queue-head arithmetic guard against overflowing at the frame limit
- fix: increasing input delay mid-session when existing queued inputs leave no room for the delay gap drops the input instead of overflowing the circular input queue
- fix: set_input_delay now rejects a delay increase that does not fit alongside queued inputs, instead of sending fill inputs and leaving the player unable to submit further inputs
- fix: set_input_delay also rejects a mid-session delay increase whose gap fills would overflow a running peer's unacknowledged-input window and disconnect it
- fix: changing the input delay more than once before the next input no longer sends gap-fill inputs to peers that the local queue never commits, which desynchronized the peers
- fix: startup blank delay-fill prefixes synthesized by remote input queues are not sent to peers, preserving fills that share a frame with another local player's real input, so high input delay does not exhaust the pending-output window
- fix: disconnect-driven rollbacks that change already-published spectator inputs repair retained late-spectator history, disconnect stale live spectators while emitting `Disconnected` events, and keep match progression, while rollbacks at the next unpublished frame still proceed
- fix: connection-status merges adopt a lower disconnect cutoff for disconnected players and ignore stale connected statuses, so spectators report blank inputs after the cutoff as Disconnected
- fix: `set_input_delay` rejects a delay increase whose next real input frame would overflow the frame limit, not only when the last fill frame fits
- fix: repaired late-spectator history entries keep their frame number, so all-blank frames stream with continuous frame numbering instead of panicking
- fix: multiple player disconnects before one advance now roll back to the earliest disconnect frame, so all affected frames are resimulated with the corrected disconnect statuses
- fix: input packets that do not request a disconnect and report a connection-status frame below `NULL_FRAME` are discarded before any acknowledgement or status update, so an invalid cutoff cannot collide with the session's no-rollback marker
- fix: while a disconnect rollback is pending, checksum reports and comparisons for states after the rollback frame are suppressed without advancing the send cursor, so stale pre-rollback checksums are not sent with the new disconnect digest
- fix: rollbacks discard local checksum history and queued outgoing checksum reports for states after the loaded frame, then send replacement checksums once corrected saves complete while retaining received reports for validation
- fix: lockstep sessions reject a peer-reported historical disconnect that would require rollback with `InvalidRequest` instead of advancing with a divergent simulation
- fix: checksum reports carry a sender sequence and disconnect-status digest so local-only rollbacks keep valid peer reports, delayed or pre-rollback reports are ignored, and reports from incompatible disconnect histories are not compared
- fix: spectator input ingestion rejects negative frames
- fix: rollback skips negative or too-old frames instead of hitting load_frame assertions
- fix: sparse-saving rollback skips when the only saved state is newer than the first incorrect frame instead of panicking
- fix: sparse-saving save bookkeeping no longer asserts after an unavailable rollback target skips the corrected save, avoiding a panic in that fallback path
- fix: disconnect rollbacks older than already-confirmed frames report `InvalidRequest` instead of indexing discarded inputs or silently diverging
- fix: input decoding checks the 4-byte length prefix against the remaining buffer without usize overflow on 32-bit targets
- fix: spectator input ingestion rejects invalid player indices and stale frames before creating an input row
- fix: checksum reports for negative frames are ignored, keeping peer-provided checksum state free of invalid frames
- fix: sync-layer frame advancement and wait-recommendation deadlines saturate at the frame limit instead of overflowing in long-running sessions
- fix: maximum prediction and sync-test check windows are rejected when they exceed the signed frame range, preventing usize-to-i32 wraparound

### Improvements
- feat: late spectators - spectators can now follow the game state even when significantly behind the host, catching up within the buffer limits

### Documentation
- docs: the `Config` quick-start example now derives `Clone` for `GameState`, so the crate-level doctest compiles

### Tests

## 0.13.0

### Breaking changes
- breaking: `NetworkStats::kbps_sent` has been removed; `network_stats()` now reports queue length, RTT, and frame-advantage data only

### Bug fixes
- fix: lockstep mode (`max_prediction = 0`) now keeps `current_frame()` aligned with emitted game frames and no longer advances an internal input queue on stalls; `advance_frame` remains conservative and may require enough input delay to cover polling/scheduling jitter, while the new `P2PSession::advance_frame_with_wait` helper can poll briefly before returning an empty request list (follow-up for [#116](https://github.com/gschup/ggrs/issues/116))
- fix: desync detection no longer panics with sparse saving when the configured checksum interval frame was not saved exactly (fixes [#107](https://github.com/gschup/ggrs/issues/107))
- fix: malformed input packets are now discarded with warnings instead of panicking when connection status lengths, start frames, compressed payloads, or decoded player input shapes are invalid
- fix: increasing input delay mid-session now sends generated gap-fill inputs to remote peers, and the first outgoing packet from a peer using input delay is no longer incorrectly rejected; both issues would freeze the session
- fix: input delay changes now work when multiple local players share one endpoint; outgoing local inputs are queued by effective frame until every local player has input for that frame, and the queue correctly finds the first complete frame rather than assuming the earliest buffered frame is complete
- fix: `SessionBuilder::with_num_players()` now revalidates already-registered handles, so changing the player count after adding players cannot leave invalid local, remote, or spectator handles in the builder
- fix: `SessionBuilder::start_p2p_session()` now rejects `DesyncDetection::On { interval: 0 }`, which cannot produce a valid checksum reporting cadence
- fix: spectator catch-up no longer attempts to read past `SPECTATOR_BUFFER_SIZE` frames when the spectator is very far behind, and now caps the number of frames advanced to the number of confirmed frames available from the host so `catchup_speed` can safely exceed `max_frames_behind`
- fix: `P2PSession` no longer leaks memory in all-local-player sessions; outgoing inputs were queued into an unbounded buffer that was never drained when there were no remote peers

### Improvements
- feat: `P2PSession::set_input_delay()` allows changing the input delay for a local player mid-session (closes [#106](https://github.com/gschup/ggrs/issues/106))
- feat: `P2PSession::advance_frame_with_wait()` and `advance_frame_with_wait_timeout()` provide an explicit bounded wait for lockstep stalls, reducing the need for users to hand-roll a busy polling loop

### Documentation
- docs: refreshed session setup and runtime guidance for builder validation, runtime input-delay changes, spectator catch-up settings, network stats warmup errors, and checksum-based desync detection
- docs: corrected the setup guide to use `ggrs = "0.12"` and removed stale wording that implied GGRS computes an automatic Fletcher checksum when no checksum is provided

### Tests
- tests: stabilized P2P and spectator session tests on macOS by replacing fixed busy-wait loops with deadline-based polling
- tests: desync integration tests now wait until both P2P sessions are running before advancing frames, avoiding intermittent `NotSynchronized` failures

## 0.12.0

### Bug fixes
- fix: `spectator_handles()` now returns only spectator handles; previously it incorrectly returned local + spectator handles due to a copy-paste bug (fixes [#105](https://github.com/gschup/ggrs/issues/105))
- fix: `network_stats()` for spectator handles no longer panics — it was looking up the address in `player_reg.remotes` instead of `player_reg.spectators`
- fix: confirmed inputs are now flushed to spectators immediately within `advance_frame()`, reducing spectator latency by one frame; previously the packets were queued and only sent on the next `poll_remote_clients()` call
- fix: spectator session no longer stalls at frame 0 when started before the host; sync request retries now use a dedicated timer instead of the shared last-send timer, which was being reset by ACKs and keepalives
- fix: delta compression no longer panics when inputs serialize to variable sizes (e.g. enums with variants of different sizes); each encoded input is now length-prefixed

### Breaking changes
- breaking: the network wire format for input packets has changed; clients on different versions of ggrs will not be able to communicate
- breaking: `GgrsError::NotEnoughData` is a new error variant returned by `network_stats()` when less than one second has elapsed since the connection was established; previously `GgrsError::NotSynchronized` was returned in both this case and the "not yet connected" case
- breaking: `SessionBuilder::start_synctest_session()` now returns `GgrsError::InvalidRequest` if sparse saving is enabled, rather than silently ignoring the setting — `SyncTestSession` must save every frame to compare checksums across the check window
- breaking: `SessionBuilder::with_num_players()` now returns `Result<Self, GgrsError>` and immediately rejects a value of `0`; previously the error was deferred to session start
- breaking: `Config` trait now requires a `type InputPredictor: InputPredictor<Self::Input>` associated type; migrate existing impls by adding `type InputPredictor = ggrs::PredictRepeatLast;`, which preserves the previous behaviour of repeating the last known input

### Improvements
- feat: custom input prediction via the new `InputPredictor` trait; set `type InputPredictor` on your `Config` to control how missing remote inputs are predicted. GGRS ships with `PredictRepeatLast` (repeat last input, good for held-button state) and `PredictDefault` (always use `Input::default()`, good for one-shot events); implement the trait yourself for custom strategies (closes [#69](https://github.com/gschup/ggrs/issues/69))
- feat: `Display` implementations added for `SessionState`, `InputStatus`, `PlayerType`, and `DesyncDetection`
- refactor: `poll_remote_clients()` collects endpoint events before processing, removing unnecessary pre-emptive clones of handles and addresses
- docs: `SessionBuilder` methods now document valid value ranges and constraint relationships
- docs: `NetworkStats` now explains the one-second warmup window and the idiomatic `NotEnoughData` handling pattern
- docs: `SyncTestSession` struct now fully documents the save/advance/rollback/compare lifecycle, the panic-on-mismatch behaviour, and the all-players-local requirement
- docs: `NonBlockingSocket` now includes a WASM/WebRTC implementation example using matchbox
- docs: `P2PSession::advance_frame()` and `poll_remote_clients()` now document the spectator packet delivery timing
- docs: `SpectatorSession::advance_frame()` now documents its dependency on the host having called `poll_remote_clients` for inputs to have arrived
- docs: `SpectatorSession::frames_behind_host()` now documents that both `current_frame` and `last_recv_frame` start at `NULL_FRAME`
- examples: `handle_requests` no longer takes an `in_lockstep` flag or uses `unreachable!()` — all request variants are handled unconditionally, relying on the library's guarantee that Save/Load are never sent in lockstep mode

### Crate hygiene
- chore: `rust-version = "1.87"` added to `Cargo.toml`, establishing the declared MSRV
- chore: added comment to the `getrandom` optional dependency clarifying it exists to forward the `js` feature to `rand` on WASM targets

### Code quality
- clippy: resolved warnings across the codebase; added `#[must_use]` to `SessionBuilder` and its builder methods
- refactor: internal constants consolidated and de-duplicated; `GgrsError` now derives `Eq`; minor readability improvements throughout
- tests: expanded unit and integration test coverage across all session types and internal modules

## 0.11.1

- fix: input packet size is now computed via `bincode::serialized_size` instead of `std::mem::size_of`, allowing enum inputs whose serialized size differs from their in-memory layout to work correctly

## 0.11.0

- add `tracing` crate for logging support
- breaking change: `Config::Input` must now satisfy `Default` + serde's `Serialize` & `DeserializeOwned` traits, rather than bytemuck's `Pod` and `Zeroable`.
  - This allows enums with fields as well as variable-sized types (such as `Vec`) to be directly used as the GGRS input type, and should generally be more flexible than the old bounds.
  - To migrate old code, it's recommended to simply derive `Default` and `Serialize` & `Deserialize` on your `Input` type.
  - Or, to migrate old code strictly without changing behavior, implement `Default` in terms of `bytemuck::Zeroable::zeroed()` and implement `Serialize` and `DeserializedOwned` in terms of `bytemuck::bytes_of()` and (probably) `bytemuck::pod_read_unaligned()`.
  - Fixes [#40](https://github.com/gschup/ggrs/issues/40) and [#74](https://github.com/gschup/ggrs/issues/74).
- lockstep determinism is now possible by setting max predictions to 0
- allow non-`Clone` types to be stored in `GameStateCell`.
- added `SyncTestSession::current_frame()` and `SpectatorSession::current_frame()` to match the existing `P2PSession::current_frame()`.
- added `P2PSession::desync_detection()` to read the session's desync detection mode.
- fix: ggrs no longer panics when a client's local frame advantage exceeds the range of an i8 ([#35](https://github.com/gschup/ggrs/issues/35))
- fix: ggrs no longer panics when trying to send an overly large UDP packet, unless debug assertions are on.
- fix: ggrs no longer panics when trying to send a message over a custom socket implementation if that message exceeded the maximum safe UDP packet size, even though the underlying socket might have totally different applicable thresholds for what messages can be safely delivered.
- fix a false positive in `P2PSession`'s desync detection; it was possible for a desync to incorrectly be detected when `P2PSession::advance_frame()` would 1. enqueue a checksum-changing rollback, 2. mark a to-be-rolled-back frame as confirmed, and 3. send that newly-confirmed frame's still-incorrect checksum to peers.

## 0.10.2

- fix dependency versions

## 0.10.1

- SyncTest now checks frames in chronological order

## 0.10.0

- Rename types with GGRS prefix to match rust naming conventions
- Removed deprecated `GgrsError` variants
- `GameStateCell` now implements debug.
- fixed a bug where checksums of unconfirmed frames were compared during desync detection.
- You can now trigger a desync manually in the example game by pressing SPACE.

## 0.9.4

- `SessionBuilder` now implements debug. This requires `Config::Address` to have Debug
- Optional desync detection for p2p sessions. This feature can be used by using `with_desync_detection_mode` in the `SessionBuilder`.

## 0.9.3

- added support for fieldless enums in `PlayerInput`

## 0.9.2

- fixed a bug where sync would not work with RTT higher than SYNC_RETRY_INTERVAL

## 0.9.1

- fixed multiple local players, added example documentation for it
- fixed save and advance request ordering during a rollback in P2PSessions

## 0.9.0

- removed `GameState` from the public API.
- removed `PlayerInput` from the public API. `AdvanceFrame` requests will now hand over a tuple with the `InputStatus` and status of that input
- added `InputStatus` enum to distinguish the status of given inputs
- users now have to call `add_local_input(..)` for every local player before calling `advance_frame()`
- enabled multiple players per endpoint
- sessions are now constructed through a unified `SessionBuilder`
- overhauled all generics
- provided inputs are now generic. The user has to only supply a POD struct instead of serialized input
- added a `Config` trait with types to bundle all generic options
- renamed `GameInput` to `PlayerInput`
- the user now has to explicitly create a socket themselves before creating a session

## 0.8.0

- `GameState` now is a generic `GameState<T: Clone = Vec<u8>>`, so serialization of game state to save and load is no longer required
- `trait NonBlockingSocket` now is a generic `NonBlockingSocket<A>`, where `A` generalizes the address that the socket uses to send a packet.

## 0.7.2

- massively improved performance by improving input packet handling

## 0.7.1

- added getter for the max prediction frames parameter in `P2PSession` and `SyncTestSession`

## 0.7.0

- removed the const `MAX_PREDICTION_FRAMES` and made it a parameter for the user to choose

## 0.6.0

- added `P2PSession::current_frame()`
- made `P2PSession::confirmed_frame()` public to let users access it
- removed the need for a player cap and a maximum input size
- adjusted session creation API to reflect the above change
- fixed a bug where a p2p session without remote players would not start
- migrated to rust 2021

## 0.5.1

- ggrs no longer panics when packets have been tampered with
- added `P2PSession::frames_ahead()` that shows how many frames the session believes to be ahead of other sessions.

## 0.5.0

- renamed session constructors to make them more idiomatic. Sessions are now created through `P2PSession::new(...)` and `P2PSession::new_with_socket(...)`.
- added functions to create sessions with own sockets provided
- turned NonBlockingSocket into a trait to allow alternate socket types in the future.
- fixed a bug where calling network_stats without any time passed would lead to a division by 0.
- fixed a bug where packet transmission time would be accounted for with RTT instead of RTT / 2

## 0.4.4

- fixed a bug where p2p sessions would falsely skip frames even when there able to run the frame
- implemented some first steps towards WASM compatibility

## 0.4.3

- changed license from MIT to MIT or Apache 2.0 at the users option
- added `local_player_handle()` to `P2PSession`, which returns the handle of the local player
- added `set_fps(desired_fps)` to `P2PSpectatorSession`

## 0.4.2

- users are now allowed to save `None` buffers for a `GgrsRequest::SaveRequest`. This allows users to keep their own state history and load/save more efficiently
- added `num_players()`, `input_size()` getters to all sessions

## 0.4.1

- added sparse saving feature `P2PSession`, minimizing the SaveState requests to a bare minimum at the cost of potentially longer rollbacks
- added `set_sparse_saving()` to `P2PSession` to enable sparse saving
- added `set_fps(desired_fps)` to `P2PSession` for the user to set expected update frequency. This is helpful for frame synchronization between sessions
- fixed a bug where a spectator would not handle disconnected players correctly with more than two players
- fixed a bug where changes to `disconnect_timeout` and `disconnect_notify_start` would change existings endpoints, but would not influence endpoints created afterwards
- expanded the BoxGame example for up to four players and as many spectators as wanted
- minor code optimizations

## 0.4.0

- spectators catch up by advancing the frame twice per `advance_frame(...)` call, if too far behind
- added `frames_behind_host()` to `P2PSpectatorSession`, allowing to query how many frames the spectator client is behind the last received input
- added `set_max_frames_behind(desired_value)`to `P2PSpectatorSession`, allowing to set after how many frames behind the spectator fast-forwards to catch up
- added `set_catchup_speed(desired_value)` to `P2PSpectatorSession`, allowing to set how many frames the spectator catches up per `advance_frame()` call, if too far behind
- in `SyncTestSession`, the user now can (and has to) provide input for all players in order to advance the frame

## 0.3.0

- `GgrsError::InvalidRequest` now has an added `info` field to explain the problem in more detail
- removed unused `GgrsError::GeneralFailure`
- removed multiple methods in `SyncTestSession`, as they didn't fulfill any meaningful purpose
- removed unused sequence number from message header, fixing related issues
- fixed an issue where out-of-order packets would cause a crash
- other minor improvements

## 0.2.5

- when a player disconnects, the other players now rollback to that frame. This is done in order to eliminate wrong predictions and resimulate the game with correct disconnection indicators
- spectators now also handle those disconnections correctly

## 0.2.4

- fixed an issue where the spectator would assign wrong frames to the input
- players disconnecting now leads to a rollback to the disconnect frame, so wrongly made predictions can be removed
- in the box game example, disconnected players now spin
- minor code and documentation cleanups

## 0.2.3

- fixed an issue where encoding/decoding reference would not match, leading to client desyncs

## 0.2.2

- SyncTestSession now actually compares checksums again
- if the user doesn't provide checksums, GGRS computes a fletcher16 checksum
- internal refactoring/renaming

## 0.2.1

- fixed an issue where the spectator would only handle one UDP packet and drop the rest

## 0.2.0

- Reworked API: Instead of the user passing a GGRSInterface trait object, GGRS now returns a list of GgrsRequests for the user to fulfill
