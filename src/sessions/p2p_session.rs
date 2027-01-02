use crate::error::GgrsError;
use crate::frame_info::PlayerInput;
use crate::input_queue::MAX_INPUT_DELAY;
use crate::network::messages::ConnectionStatus;
use crate::network::network_stats::NetworkStats;
use crate::network::protocol::{
    InputBytes, UdpProtocol, MAX_CHECKSUM_HISTORY_SIZE, PENDING_OUTPUT_SIZE,
};
use crate::sessions::builder::MAX_EVENT_QUEUE_SIZE;
use crate::sync_layer::SyncLayer;
use crate::DesyncDetection;
use crate::{
    network::protocol::Event, Config, Frame, GgrsEvent, GgrsRequest, InputStatus,
    NonBlockingSocket, PlayerHandle, PlayerType, SessionState, NULL_FRAME,
};
use tracing::{debug, trace, warn};

use instant::{Duration, Instant};
use std::collections::vec_deque::Drain;
use std::collections::VecDeque;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::convert::TryInto;

const RECOMMENDATION_INTERVAL: Frame = 60;
const MIN_RECOMMENDATION: u32 = 3;

const SPECTATOR_SEND_WINDOW: usize = 64;

pub(crate) struct PlayerRegistry<T>
where
    T: Config,
{
    pub(crate) handles: HashMap<PlayerHandle, PlayerType<T::Address>>,
    pub(crate) remotes: HashMap<T::Address, UdpProtocol<T>>,
    pub(crate) spectators: HashMap<T::Address, UdpProtocol<T>>,
}

impl<T> std::fmt::Debug for PlayerRegistry<T>
where
    T: Config,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlayerRegistry")
            .field("handles", &self.handles)
            .field("remotes", &self.remotes.keys())
            .field("spectators", &self.spectators.keys())
            .finish()
    }
}

impl<T: Config> PlayerRegistry<T> {
    pub(crate) fn new() -> Self {
        Self {
            handles: HashMap::new(),
            remotes: HashMap::new(),
            spectators: HashMap::new(),
        }
    }

    pub(crate) fn local_player_handles(&self) -> Vec<PlayerHandle> {
        self.handles
            .iter()
            .filter_map(|(k, v)| match v {
                PlayerType::Local => Some(*k),
                PlayerType::Remote(_) | PlayerType::Spectator(_) => None,
            })
            .collect()
    }

    pub(crate) fn remote_player_handles(&self) -> Vec<PlayerHandle> {
        self.handles
            .iter()
            .filter_map(|(k, v)| match v {
                PlayerType::Remote(_) => Some(*k),
                PlayerType::Local | PlayerType::Spectator(_) => None,
            })
            .collect()
    }

    pub(crate) fn spectator_handles(&self) -> Vec<PlayerHandle> {
        self.handles
            .iter()
            .filter_map(|(k, v)| match v {
                PlayerType::Spectator(_) => Some(*k),
                PlayerType::Local | PlayerType::Remote(_) => None,
            })
            .collect()
    }

    pub(crate) fn num_players(&self) -> usize {
        self.handles
            .iter()
            .filter(|(_, v)| matches!(v, PlayerType::Local | PlayerType::Remote(_)))
            .count()
    }

    pub(crate) fn num_spectators(&self) -> usize {
        self.handles
            .iter()
            .filter(|(_, v)| matches!(v, PlayerType::Spectator(_)))
            .count()
    }

    pub fn handles_by_address(&self, addr: T::Address) -> Vec<PlayerHandle> {
        self.handles
            .iter()
            .filter_map(|(h, player_type)| match player_type {
                PlayerType::Remote(a) | PlayerType::Spectator(a) => Some((h, a)),
                PlayerType::Local => None,
            })
            .filter_map(|(h, a)| if addr == *a { Some(*h) } else { None })
            .collect()
    }
}

/// A [`P2PSession`] provides all functionality to connect to remote clients in a peer-to-peer fashion, exchange inputs and handle the gamestate by saving, loading and advancing.
pub struct P2PSession<T>
where
    T: Config,
{
    /// The number of players of the session.
    num_players: usize,
    /// The maximum number of frames GGRS will roll back. Every gamestate older than this is guaranteed to be correct.
    max_prediction: usize,
    /// The sync layer handles player input queues and provides predictions.
    sync_layer: SyncLayer<T>,
    /// With sparse saving, the session will only request to save the minimum confirmed frame.
    sparse_saving: bool,

    /// If we receive a disconnect from another client, we have to rollback from that frame on in order to prevent wrong predictions
    disconnect_frame: Frame,

    /// Internal State of the Session.
    state: SessionState,
    /// Expected update frequency. Used to bound the optional lockstep wait helper.
    fps: usize,
    /// The time until a remote player gets disconnected (endpoints created mid-session).
    disconnect_timeout: Duration,
    /// The time until the client is notified about a pending disconnect (endpoints created mid-session).
    disconnect_notify_start: Duration,

    /// The [`P2PSession`] uses this socket to send and receive all messages for remote players.
    socket: Box<dyn NonBlockingSocket<T::Address>>,
    /// Handles players and their endpoints
    player_reg: PlayerRegistry<T>,
    /// This struct contains information about remote players, like connection status and the frame of last received input.
    local_connect_status: Vec<ConnectionStatus>,

    /// notes which inputs have already been sent to the spectators
    next_spectator_frame: Frame,
    /// If enabled, all confirmed inputs since frame 0 are retained so spectators can be added mid-session and catch up by replaying the whole input history.
    late_spectators: bool,
    /// Encoded confirmed inputs for every frame since session start, indexed by frame (only filled when `late_spectators` is enabled).
    input_history: Vec<InputBytes>,
    /// The next history frame to send to each spectator(only used when `late_spectators` is enabled).
    spectator_cursors: HashMap<T::Address, Frame>,
    /// The soonest frame on which the session can send a [`GgrsEvent::WaitRecommendation`] again.
    next_recommended_sleep: Frame,
    /// How many frames we estimate we are ahead of every remote client
    frames_ahead: i32,

    /// Contains all events to be forwarded to the user.
    event_queue: VecDeque<GgrsEvent<T>>,
    /// User-submitted inputs for the current session frame. This should have inputs for every local player before calling advance_frame.
    pending_local_inputs: HashMap<PlayerHandle, PlayerInput<T::Input>>,
    /// Delayed/effective local inputs accepted by the sync layer but not yet handed to the UDP endpoints.
    outgoing_local_inputs: BTreeMap<Frame, HashMap<PlayerHandle, PlayerInput<T::Input>>>,
    /// The newest complete outgoing local-input frame handed to the UDP endpoints.
    last_sent_outgoing_input_frame: Frame,

    /// With desync detection, the session will compare checksums for all peers to detect discrepancies / desyncs between peers
    desync_detection: DesyncDetection,
    /// Desync detection over the network
    local_checksum_history: HashMap<Frame, u128>,
    /// The last frame we sent a checksum for
    last_sent_checksum_frame: Frame,
}

impl<T: Config> P2PSession<T> {
    /// Creates a new [`P2PSession`] for players who participate on the game input. After creating the session, add local and remote players,
    /// set input delay for local players and then start the session. The session will use the provided socket.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        num_players: usize,
        max_prediction: usize,
        socket: Box<dyn NonBlockingSocket<T::Address>>,
        players: PlayerRegistry<T>,
        sparse_saving: bool,
        desync_detection: DesyncDetection,
        input_delay: usize,
        fps: usize,
        late_spectators: bool,
        disconnect_timeout: Duration,
        disconnect_notify_start: Duration,
    ) -> Self {
        // local connection status
        let mut local_connect_status = Vec::new();
        for _ in 0..num_players {
            local_connect_status.push(ConnectionStatus::default());
        }

        // sync layer & set input delay
        let mut sync_layer = SyncLayer::new(num_players, max_prediction);
        for (player_handle, player_type) in &players.handles {
            if matches!(player_type, PlayerType::Local) {
                sync_layer.set_frame_delay(*player_handle, input_delay);
            }
        }

        // initial session state - if there are no endpoints, we don't need a synchronization phase
        let state = if players.remotes.len() + players.spectators.len() == 0 {
            SessionState::Running
        } else {
            SessionState::Synchronizing
        };

        let sparse_saving = if max_prediction == 0 && sparse_saving {
            // in lockstep mode, saving will never happen, but we use the last saved frame to mark
            // control marking frames confirmed, so we need to turn off sparse saving to ensure that
            // frames are marked as confirmed - otherwise we will never advance the game state.
            warn!(
                "Sparse saving setting is ignored because lockstep mode is on \
                (max_prediction set to 0), so no saving will take place"
            );
            false
        } else {
            sparse_saving
        };

        Self {
            state,
            num_players,
            max_prediction,
            fps,
            sparse_saving,
            socket,
            local_connect_status,
            next_recommended_sleep: 0,
            next_spectator_frame: 0,
            late_spectators,
            input_history: Vec::new(),
            spectator_cursors: HashMap::new(),
            disconnect_timeout,
            disconnect_notify_start,
            frames_ahead: 0,
            sync_layer,
            disconnect_frame: NULL_FRAME,
            player_reg: players,
            event_queue: VecDeque::new(),
            pending_local_inputs: HashMap::new(),
            outgoing_local_inputs: BTreeMap::new(),
            last_sent_outgoing_input_frame: NULL_FRAME,
            desync_detection,
            local_checksum_history: HashMap::new(),
            last_sent_checksum_frame: NULL_FRAME,
        }
    }

    /// Registers local input for a player for the current frame. This should be successfully called for every local player before calling [`advance_frame()`].
    /// If this is called multiple times for the same player before advancing the frame, older given inputs will be overwritten.
    ///
    /// # Errors
    /// - Returns [`InvalidRequest`] when the given handle does not refer to a local player.
    ///
    /// [`advance_frame()`]: Self#method.advance_frame
    /// [`InvalidRequest`]: GgrsError::InvalidRequest
    pub fn add_local_input(
        &mut self,
        player_handle: PlayerHandle,
        input: T::Input,
    ) -> Result<(), GgrsError> {
        // make sure the input is for a registered local player
        if !self
            .player_reg
            .local_player_handles()
            .contains(&player_handle)
        {
            return Err(GgrsError::InvalidRequest {
                info: "The player handle you provided is not referring to a local player."
                    .to_owned(),
            });
        }
        let player_input = PlayerInput::<T::Input>::new(self.sync_layer.current_frame(), input);
        self.pending_local_inputs
            .insert(player_handle, player_input);
        Ok(())
    }

    /// Advance the session by one frame. Returns an order-sensitive [`Vec<GgrsRequest>`] that
    /// must be fulfilled in exact order.
    ///
    /// Internally calls [`poll_remote_clients`] before doing anything else, so you do not need to
    /// call it separately on the same tick.
    ///
    /// In **lockstep mode** (`max_prediction = 0`), the returned vec may contain no
    /// `AdvanceFrame` request if remote inputs have not yet arrived — the session stalls without
    /// consuming a game frame. Call [`poll_remote_clients`] and retry on the next tick, or use
    /// [`advance_frame_with_wait`] to poll for a bounded amount of time before returning. Unlike
    /// rollback mode this is not an error; it is the normal wait behaviour.
    ///
    /// # Errors
    /// - Returns [`InvalidRequest`] if a local input is missing for any registered local player,
    ///   if the session has reached the maximum frame number, or if a peer-reported disconnect
    ///   cannot be reconciled (because the required rollback state is no longer available or the
    ///   session is in lockstep mode). A successful advance may repair retained late-spectator
    ///   history and disconnect spectators whose already-published inputs changed.
    /// - Returns [`NotSynchronized`] if the session is not yet synchronized with remote peers.
    /// - Returns [`PredictionThreshold`] (rollback mode only) if the remote peer is too far behind.
    ///
    /// [`poll_remote_clients`]: Self::poll_remote_clients
    /// [`advance_frame_with_wait`]: Self::advance_frame_with_wait
    /// [`Vec<GgrsRequest>`]: GgrsRequest
    /// [`InvalidRequest`]: GgrsError::InvalidRequest
    /// [`NotSynchronized`]: GgrsError::NotSynchronized
    /// [`PredictionThreshold`]: GgrsError::PredictionThreshold
    pub fn advance_frame(&mut self) -> Result<Vec<GgrsRequest<T>>, GgrsError> {
        // receive info from remote players, trigger events and send messages
        self.poll_remote_clients();
        self.advance_frame_after_poll()
    }

    /// Advance the session by one frame, waiting briefly for lockstep confirmation before
    /// returning an empty request list.
    ///
    /// This is only different from [`advance_frame`] in lockstep mode (`max_prediction = 0`).
    /// If the first advance attempt stalls because the current game frame is not confirmed yet,
    /// GGRS keeps polling the non-blocking socket until either the frame becomes confirmed or one
    /// frame duration (derived from the session's configured FPS) has elapsed.
    ///
    /// In rollback mode this behaves exactly like [`advance_frame`].
    ///
    /// [`advance_frame`]: Self::advance_frame
    pub fn advance_frame_with_wait(&mut self) -> Result<Vec<GgrsRequest<T>>, GgrsError> {
        let micros = (1_000_000_u64 / self.fps as u64).max(1);
        self.advance_frame_with_wait_timeout(Duration::from_micros(micros))
    }

    /// Advance the session by one frame, waiting up to `timeout` for lockstep confirmation.
    ///
    /// This helper makes the lockstep wait explicit. It may spin-poll for up to `timeout`, so use
    /// it only when a short bounded wait is appropriate for your platform and game loop. Passing a
    /// zero timeout is equivalent to [`advance_frame`].
    ///
    /// [`advance_frame`]: Self::advance_frame
    pub fn advance_frame_with_wait_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<GgrsRequest<T>>, GgrsError> {
        self.poll_remote_clients();
        let requests = self.advance_frame_after_poll()?;

        if !self.in_lockstep_mode() || !requests.is_empty() || timeout == Duration::from_micros(0) {
            return Ok(requests);
        }

        let Some(deadline) = Instant::now().checked_add(timeout) else {
            // An unreasonably large timeout cannot be represented; do not
            // panic in the public API, just skip the bounded wait.
            return Ok(requests);
        };
        while Instant::now() < deadline {
            self.poll_remote_clients();
            if self.lockstep_current_frame_confirmed() {
                return self.advance_frame_after_poll();
            }
            Self::yield_lockstep_wait();
        }

        Ok(requests)
    }

    fn advance_frame_after_poll(&mut self) -> Result<Vec<GgrsRequest<T>>, GgrsError> {
        // session is not running and synchronized
        if self.state != SessionState::Running {
            trace!("Session not synchronized; returning error");
            return Err(GgrsError::NotSynchronized);
        }

        if self.sync_layer.current_frame() == Frame::MAX {
            return Err(GgrsError::InvalidRequest {
                info: "Session reached the maximum frame number.".to_owned(),
            });
        }

        // check if input for all local players is queued
        for handle in self.player_reg.local_player_handles() {
            if !self.pending_local_inputs.contains_key(&handle) {
                return Err(GgrsError::InvalidRequest {
                    info: format!(
                        "Missing local input for handle {handle} while calling advance_frame()."
                    ),
                });
            }
        }
        // Preflight every local queue before committing any input or changing
        // any session state, so a tick never partially applies local inputs or
        // advances with an input that was not stored.
        for handle in self.player_reg.local_player_handles() {
            let input = *self
                .pending_local_inputs
                .get(&handle)
                .expect("local input presence was checked above");
            if !self.sync_layer.can_commit_local_input(handle, input) {
                return Err(GgrsError::InvalidRequest {
                    info: format!(
                        "Local input for handle {handle} does not fit in the input queue."
                    ),
                });
            }
        }

        /*
         *  DESYNC DETECTION
         */
        // Collect, send, compare and check the last checksums against the other peers. The timing
        // of this is important: since the checksum comparison looks at the current confirmed frame,
        // (and the sync layer will happily mark a frame as confirmed after requesting rollback and
        // resimulation of it, at which point that frame's new checksum will not be stored yet), we
        // must examine our checksum state *before* the sync layer is able to mark any frames as
        // confirmed.
        if self.desync_detection != DesyncDetection::Off {
            self.check_checksum_send_interval();
            self.compare_local_checksums_against_peers();
        }

        // This list of requests will be returned to the user
        let mut requests = Vec::new();

        /*
         * ROLLBACKS AND GAME STATE MANAGEMENT
         */

        // if in lockstep mode, we will only ever request to advance the frame when all inputs for
        // the current frame have been confirmed; therefore there's no need to roll back, and hence
        // no need to ever save the game state either.
        let lockstep = self.in_lockstep_mode();

        // if we are in the first frame, we have to save the state
        if self.sync_layer.current_frame() == 0 && !lockstep {
            trace!("Saving state of first frame");
            requests.push(self.sync_layer.save_current_state());
        }

        // propagate disconnects to multiple players
        self.update_player_disconnects();

        if lockstep {
            if self.disconnect_frame != NULL_FRAME {
                // Lockstep sessions never save game state, so a disconnect
                // that changes already-simulated frames cannot be reconciled
                // by resimulation. Reject it before registering inputs instead
                // of silently continuing with a different simulation than peers.
                return Err(GgrsError::InvalidRequest {
                    info: format!(
                        "Cannot reconcile peer-reported disconnect at frame {} in lockstep mode.",
                        self.disconnect_frame
                    ),
                });
            }
            self.advance_lockstep_frame(&mut requests);
        } else {
            self.advance_rollback_frame(&mut requests)?;
        }

        /*
         *  WAIT RECOMMENDATION
         */

        // check time sync between clients and send wait recommendation, if appropriate
        self.check_wait_recommendation();

        Ok(requests)
    }

    /// Should be called periodically by your application to give GGRS a chance to do internal work.
    /// GGRS will receive packets, distribute them to corresponding endpoints, handle all occurring events and send all outgoing packets.
    pub fn poll_remote_clients(&mut self) {
        // Get all packets and distribute them to associated endpoints.
        // The endpoints will handle their packets, which will trigger both events and UPD replies.
        for (from_addr, msg) in &self.socket.receive_all_messages() {
            if let Some(endpoint) = self.player_reg.remotes.get_mut(from_addr) {
                endpoint.handle_message(msg);
            }
            if let Some(endpoint) = self.player_reg.spectators.get_mut(from_addr) {
                endpoint.handle_message(msg);
            }
        }

        // update frame information between remote players
        for remote_endpoint in self.player_reg.remotes.values_mut() {
            if remote_endpoint.is_running() {
                remote_endpoint.update_local_frame_advantage(self.sync_layer.current_frame());
            }
        }

        // run endpoint poll and get events from players and spectators. This will trigger additional packets to be sent.
        let mut events = VecDeque::new();
        for endpoint in self.player_reg.remotes.values_mut() {
            let polled: Vec<_> = endpoint.poll(&self.local_connect_status).collect();
            for event in polled {
                events.push_back((event, endpoint.handles().clone(), endpoint.peer_addr()));
            }
        }
        for endpoint in self.player_reg.spectators.values_mut() {
            let polled: Vec<_> = endpoint.poll(&self.local_connect_status).collect();
            for event in polled {
                events.push_back((event, endpoint.handles().clone(), endpoint.peer_addr()));
            }
        }

        // handle all events locally
        for (event, handles, addr) in events {
            self.handle_event(event, handles, addr);
        }

        // send all queued packets
        for endpoint in self.player_reg.remotes.values_mut() {
            endpoint.send_all_messages(&mut self.socket);
        }
        for endpoint in self.player_reg.spectators.values_mut() {
            endpoint.send_all_messages(&mut self.socket);
        }

        if self.late_spectators {
            self.stream_history_to_spectators();
        }
    }

    /// Adds a spectator to the session after it has been started.
    /// This requires [`SessionBuilder::with_late_spectators`] enabled.
    /// The new spectator receives the entire retained input history starting at frame 0 once its endpoint has synchronized,
    /// and catches up to the running session from there.
    /// Returns the handle assigned to the new spectator.
    ///
    /// The spectator side needs a regular session created with
    /// [`SessionBuilder::start_spectator_session`].
    /// Connecting to this session's address will synchronize and replay the session from the beginning.
    ///
    /// # Errors
    /// - Returns [`InvalidRequest`] if the session was built without late spectators.
    /// - Returns [`InvalidRequest`] if the address is already registered in this session.
    ///
    /// [`InvalidRequest`]: GgrsError::InvalidRequest
    /// [`SessionBuilder::with_late_spectators`]: crate::SessionBuilder::with_late_spectators
    /// [`SessionBuilder::start_spectator_session`]: crate::SessionBuilder::start_spectator_session
    pub fn add_spectator(&mut self, addr: T::Address) -> Result<PlayerHandle, GgrsError> {
        if !self.late_spectators {
            return Err(GgrsError::InvalidRequest {
                info: "Adding spectators to a running session requires with_late_spectators on the session builder.".to_owned(),
            });
        }

        if self.player_reg.remotes.contains_key(&addr)
            || self.player_reg.spectators.contains_key(&addr)
        {
            return Err(GgrsError::InvalidRequest {
                info: "The given address is already registered.".to_owned(),
            });
        }

        let handle = match self.player_reg.handles.keys().max() {
            Some(&max) => {
                let next = max
                    .checked_add(1)
                    .ok_or_else(|| GgrsError::InvalidRequest {
                        info: "No player handle available for another spectator.".to_owned(),
                    })?;
                next.max(self.num_players)
            }
            None => self.num_players,
        };

        let mut endpoint = UdpProtocol::new(
            vec![handle],
            addr.clone(),
            self.num_players,
            self.num_players,
            self.disconnect_timeout,
            self.disconnect_notify_start,
            self.fps,
            self.desync_detection,
        );

        endpoint.synchronize();

        self.player_reg
            .handles
            .insert(handle, PlayerType::Spectator(addr.clone()));

        self.player_reg.spectators.insert(addr.clone(), endpoint);
        self.spectator_cursors.insert(addr, 0);

        Ok(handle)
    }

    /// Disconnects a remote player and all other remote players with the same address from the session.
    /// # Errors
    /// - Returns [`InvalidRequest`] if you try to disconnect a local player or the provided handle is invalid.
    ///
    /// [`InvalidRequest`]: GgrsError::InvalidRequest
    pub fn disconnect_player(&mut self, player_handle: PlayerHandle) -> Result<(), GgrsError> {
        match self.player_reg.handles.get(&player_handle) {
            // the local player cannot be disconnected
            None => Err(GgrsError::InvalidRequest {
                info: "Invalid Player Handle.".to_owned(),
            }),
            Some(PlayerType::Local) => Err(GgrsError::InvalidRequest {
                info: "Local Player cannot be disconnected.".to_owned(),
            }),
            // a remote player can only be disconnected if not already disconnected, since there is some additional logic attached
            Some(PlayerType::Remote(_)) => {
                if !self.local_connect_status[player_handle].disconnected {
                    let last_frame = self.local_connect_status[player_handle].last_frame;
                    self.disconnect_player_at_frame(player_handle, last_frame);
                    return Ok(());
                }
                Err(GgrsError::InvalidRequest {
                    info: "Player already disconnected.".to_owned(),
                })
            }
            // disconnecting spectators is simpler
            Some(PlayerType::Spectator(_)) => {
                self.disconnect_player_at_frame(player_handle, NULL_FRAME);
                Ok(())
            }
        }
    }

    /// Changes the input delay for a local player. This can be called at any point during a session.
    ///
    /// When decreasing delay, inputs that fall inside the now-removed frames are dropped.
    /// When increasing delay, the last known input is replicated to fill the created gap when the
    /// next input is added, so changing the delay again before then replaces the pending gap.
    /// Delays larger than the internal input queue are rejected, as is a delay increase whose
    /// gap-fill inputs plus next input cannot fit alongside the already queued inputs or would
    /// overflow a running peer's unacknowledged-input window.
    ///
    /// # Errors
    /// - Returns [`InvalidRequest`] if the handle does not refer to a local player.
    /// - Returns [`InvalidRequest`] if the delay exceeds the internal input queue, cannot fit
    ///   alongside already queued inputs, or would overflow a running peer's pending-output
    ///   window with the gap fills it would send.
    ///
    /// [`InvalidRequest`]: GgrsError::InvalidRequest
    pub fn set_input_delay(
        &mut self,
        player_handle: PlayerHandle,
        delay: usize,
    ) -> Result<(), GgrsError> {
        match self.player_reg.handles.get(&player_handle) {
            Some(PlayerType::Local) => {
                if delay > MAX_INPUT_DELAY {
                    return Err(GgrsError::InvalidRequest {
                        info: format!(
                            "Input delay {delay} exceeds the maximum of {MAX_INPUT_DELAY} frames."
                        ),
                    });
                }
                // Lockstep confirmation lags the game frame by one extra tick,
                // so it needs one more slot than the rollback formula reserves.
                let queue_limit = if self.max_prediction == 0 {
                    MAX_INPUT_DELAY - 1
                } else {
                    MAX_INPUT_DELAY
                };
                if delay.saturating_add(self.max_prediction) >= queue_limit {
                    return Err(GgrsError::InvalidRequest {
                        info: format!(
                            "Input delay {delay} plus maximum prediction window {} exceeds the input queue capacity.",
                            self.max_prediction
                        ),
                    });
                }
                if !self.sync_layer.can_set_frame_delay(player_handle, delay) {
                    return Err(GgrsError::InvalidRequest {
                        info: format!(
                            "Input delay {delay} does not fit in the input queue after the already queued inputs."
                        ),
                    });
                }
                let fill_count = self
                    .sync_layer
                    .frame_delay_increase(player_handle, delay)
                    .ok_or_else(|| GgrsError::InvalidRequest {
                        info: format!("Input delay {delay} cannot be represented for this player."),
                    })?;
                // Once a player has stored inputs, an accepted delay increase
                // sends every gap fill to each running remote. The endpoint
                // reports `Disconnected` when an input is sent while
                // `PENDING_OUTPUT_SIZE` inputs are already unacknowledged, so
                // reject increases that would overflow that window. Keep room
                // for the fills, the next input, the current tick's sends
                // (about one second at low FPS), and inputs sent before an
                // acknowledgement returns.
                if fill_count > 0 {
                    const MIN_ACK_HEADROOM: usize = 8;
                    const LAG_HEADROOM: usize = 2;
                    let min_headroom = fill_count
                        .saturating_add(1)
                        .saturating_add(LAG_HEADROOM)
                        .saturating_add(MIN_ACK_HEADROOM);
                    let headroom = if self.player_reg.remotes.is_empty() {
                        min_headroom
                    } else {
                        min_headroom.max(self.fps.max(1).div_ceil(16))
                    };
                    let pending_max = self
                        .player_reg
                        .remotes
                        .values()
                        .filter(|remote| remote.is_running())
                        .map(|remote| remote.pending_output_len())
                        .max();
                    if let Some(pending_max) = pending_max {
                        if pending_max.saturating_add(headroom) > PENDING_OUTPUT_SIZE {
                            return Err(GgrsError::InvalidRequest {
                                info: format!(
                                    "Input delay {delay} would add {fill_count} pending inputs to the peer's {PENDING_OUTPUT_SIZE}-frame window."
                                ),
                            });
                        }
                    }
                }
                self.sync_layer.set_frame_delay(player_handle, delay);

                Ok(())
            }
            Some(PlayerType::Remote(_) | PlayerType::Spectator(_)) => {
                Err(GgrsError::InvalidRequest {
                    info: "Cannot set input delay for a remote player or spectator.".to_owned(),
                })
            }
            None => Err(GgrsError::InvalidRequest {
                info: "Invalid player handle.".to_owned(),
            }),
        }
    }

    /// Returns a [`NetworkStats`] struct that gives information about the quality of the network connection.
    /// # Errors
    /// - Returns [`InvalidRequest`] if the handle is not referring to a remote player or spectator.
    /// - Returns [`NotSynchronized`] if the endpoint has not yet started connecting.
    /// - Returns [`NotEnoughData`] if less than one second has elapsed since the connection was
    ///   established. The session may already be [`Running`]; retry after a short delay.
    ///
    /// [`InvalidRequest`]: GgrsError::InvalidRequest
    /// [`NotSynchronized`]: GgrsError::NotSynchronized
    /// [`NotEnoughData`]: GgrsError::NotEnoughData
    /// [`Running`]: crate::SessionState::Running
    pub fn network_stats(&self, player_handle: PlayerHandle) -> Result<NetworkStats, GgrsError> {
        match self.player_reg.handles.get(&player_handle) {
            Some(PlayerType::Remote(addr)) => self
                .player_reg
                .remotes
                .get(addr)
                .expect("Endpoint should exist for any registered player")
                .network_stats(),
            Some(PlayerType::Spectator(addr)) => self
                .player_reg
                .spectators
                .get(addr)
                .expect("Endpoint should exist for any registered player")
                .network_stats(),
            _ => Err(GgrsError::InvalidRequest {
                info: "Given player handle not referring to a remote player or spectator"
                    .to_owned(),
            }),
        }
    }

    /// Returns the highest confirmed frame. We have received all input for this frame and it is thus correct.
    pub fn confirmed_frame(&self) -> Frame {
        let mut confirmed_frame = i32::MAX;
        let mut any_connected = false;

        for (handle, con_stat) in self.local_connect_status.iter().enumerate() {
            if !con_stat.disconnected {
                any_connected = true;
                // Peer status can claim frames we have not received. Only
                // confirm frames whose inputs are actually stored in the queue.
                let accepted = self.sync_layer.last_added_frame(handle);
                confirmed_frame = std::cmp::min(confirmed_frame, con_stat.last_frame.min(accepted));
            }
        }

        // A session can be built entirely from remote players, and all of them
        // may disconnect. There is no confirmed frame in that state.
        if !any_connected {
            return NULL_FRAME;
        }
        // A peer can claim an arbitrary last frame in its connection status.
        // We cannot have confirmed a frame we have not simulated yet.
        std::cmp::min(confirmed_frame, self.sync_layer.current_frame())
    }

    fn lockstep_current_frame_confirmed(&self) -> bool {
        self.confirmed_frame() >= self.sync_layer.current_frame()
    }

    fn yield_lockstep_wait() {
        #[cfg(not(target_arch = "wasm32"))]
        std::thread::yield_now();
    }

    /// Returns the current frame of a session.
    pub fn current_frame(&self) -> Frame {
        self.sync_layer.current_frame()
    }

    /// Returns the maximum prediction window of a session.
    pub fn max_prediction(&self) -> usize {
        self.max_prediction
    }

    /// Returns true if the session is running in lockstep mode.
    ///
    /// In lockstep mode, a session will only advance if the current frame has inputs confirmed from
    /// all other players.
    pub fn in_lockstep_mode(&self) -> bool {
        self.max_prediction == 0
    }

    /// Returns the current [`SessionState`] of a session.
    pub fn current_state(&self) -> SessionState {
        self.state
    }

    /// Returns all events that happened since last queried for events. If the number of stored events exceeds `MAX_EVENT_QUEUE_SIZE`, the oldest events will be discarded.
    pub fn events(&mut self) -> Drain<'_, GgrsEvent<T>> {
        self.event_queue.drain(..)
    }

    /// Returns the number of players added to this session
    pub fn num_players(&self) -> usize {
        self.player_reg.num_players()
    }

    /// Return the number of spectators currently registered
    pub fn num_spectators(&self) -> usize {
        self.player_reg.num_spectators()
    }

    fn register_local_inputs(&mut self) {
        struct RegisteredInput<T: Config> {
            handle: PlayerHandle,
            actual_frame: Frame,
            input: T::Input,
            fills: Vec<PlayerInput<T::Input>>,
            startup_fill_frames: BTreeSet<Frame>,
        }

        let mut registered: Vec<RegisteredInput<T>> = Vec::new();
        for handle in self.player_reg.local_player_handles() {
            let player_input = *self
                .pending_local_inputs
                .get(&handle)
                .expect("Missing local input while calling advance_frame().");
            let startup = self.sync_layer.last_added_frame(handle) == NULL_FRAME;
            let (actual_frame, fills) = self
                .sync_layer
                .add_local_input_with_fills(handle, player_input);
            let startup_fill_frames = if startup {
                fills
                    .iter()
                    .filter(|fill| fill.frame != NULL_FRAME)
                    .map(|fill| fill.frame)
                    .collect()
            } else {
                BTreeSet::new()
            };
            registered.push(RegisteredInput {
                handle,
                actual_frame,
                input: player_input.input,
                fills,
                startup_fill_frames,
            });
        }

        // A remote input queue with no received inputs yet synthesizes the same
        // blank prefix when its first input arrives at the delayed frame. Omit
        // frames that are startup blank fills for every local player so a large
        // input delay does not fill the endpoint's pending-output window; keep
        // any frame that also carries another local player's real input.
        let mut common_startup_fills: Option<BTreeSet<Frame>> = None;
        for entry in &registered {
            common_startup_fills = Some(match common_startup_fills {
                None => entry.startup_fill_frames.clone(),
                Some(common) => common
                    .intersection(&entry.startup_fill_frames)
                    .copied()
                    .collect(),
            });
        }
        let common_startup_fills = common_startup_fills.unwrap_or_default();

        for entry in registered {
            for fill_input in entry.fills {
                if fill_input.frame != NULL_FRAME {
                    self.local_connect_status[entry.handle].last_frame = fill_input.frame;
                    if !common_startup_fills.contains(&fill_input.frame) {
                        self.queue_outgoing_local_input(entry.handle, fill_input);
                    }
                }
            }
            if entry.actual_frame != NULL_FRAME {
                let queued_input = PlayerInput::new(entry.actual_frame, entry.input);
                self.local_connect_status[entry.handle].last_frame = queued_input.frame;
                self.queue_outgoing_local_input(entry.handle, queued_input);
            }
        }
        self.send_ready_outgoing_inputs_to_remotes();
    }

    fn queue_outgoing_local_input(
        &mut self,
        player_handle: PlayerHandle,
        input: PlayerInput<T::Input>,
    ) {
        assert_ne!(input.frame, NULL_FRAME);
        // No remote peers means no one to send to; skip queuing to prevent unbounded growth.
        if self.player_reg.remotes.is_empty() {
            return;
        }
        self.outgoing_local_inputs
            .entry(input.frame)
            .or_default()
            .insert(player_handle, input);
    }

    fn send_ready_outgoing_inputs_to_remotes(&mut self) {
        if self.player_reg.remotes.is_empty() {
            return;
        }

        let local_handles = self.player_reg.local_player_handles();
        if local_handles.is_empty() {
            return;
        }

        while let Some(frame_to_send) = self.next_complete_outgoing_input_frame(&local_handles) {
            let inputs = self
                .outgoing_local_inputs
                .remove(&frame_to_send)
                .expect("complete outgoing input frame should still be queued");

            for endpoint in self.player_reg.remotes.values_mut() {
                endpoint.send_input(&inputs, &self.local_connect_status);
                endpoint.send_all_messages(&mut self.socket);
            }

            self.last_sent_outgoing_input_frame = frame_to_send;
        }
    }

    fn next_complete_outgoing_input_frame(&self, local_handles: &[PlayerHandle]) -> Option<Frame> {
        if self.last_sent_outgoing_input_frame == NULL_FRAME {
            // Nothing sent yet: find the first frame that has inputs from all local players.
            // We scan rather than assuming the first key is complete, because players with
            // different input delays may leave earlier frame slots incomplete.
            return self
                .outgoing_local_inputs
                .iter()
                .find(|(_, inputs)| {
                    local_handles
                        .iter()
                        .all(|handle| inputs.contains_key(handle))
                })
                .map(|(&frame, _)| frame);
        }

        let next_frame = self.last_sent_outgoing_input_frame.checked_add(1)?;
        let inputs = self.outgoing_local_inputs.get(&next_frame)?;
        if local_handles
            .iter()
            .all(|handle| inputs.contains_key(handle))
        {
            Some(next_frame)
        } else {
            None
        }
    }

    /// Returns the handles of local players that have been added
    pub fn local_player_handles(&self) -> Vec<PlayerHandle> {
        self.player_reg.local_player_handles()
    }

    /// Returns the handles of remote players that have been added
    pub fn remote_player_handles(&self) -> Vec<PlayerHandle> {
        self.player_reg.remote_player_handles()
    }

    /// Returns the handles of spectators that have been added
    pub fn spectator_handles(&self) -> Vec<PlayerHandle> {
        self.player_reg.spectator_handles()
    }

    /// Returns all handles associated to a certain address
    pub fn handles_by_address(&self, addr: T::Address) -> Vec<PlayerHandle> {
        self.player_reg.handles_by_address(addr)
    }

    /// Returns the number of frames this session is estimated to be ahead of other sessions
    pub fn frames_ahead(&self) -> i32 {
        self.frames_ahead
    }

    /// Returns the [`DesyncDetection`] mode set for this session at creation time.
    pub fn desync_detection(&self) -> DesyncDetection {
        self.desync_detection
    }

    fn disconnect_player_at_frame(&mut self, player_handle: PlayerHandle, last_frame: Frame) {
        // disconnect the remote player
        match self
            .player_reg
            .handles
            .get(&player_handle)
            .expect("Invalid player handle")
        {
            PlayerType::Remote(addr) => {
                let endpoint = self
                    .player_reg
                    .remotes
                    .get_mut(addr)
                    .expect("There should be no address without registered endpoint");

                // mark the affected players as disconnected at the agreed
                // frame. A peer reporting an earlier disconnect may have
                // received fewer inputs from this player than we did, so lower
                // our last received frame too; otherwise resimulation would
                // keep using the extra queued inputs while peers simulate the
                // player as disconnected.
                for &handle in endpoint.handles() {
                    self.local_connect_status[handle].disconnected = true;
                    self.local_connect_status[handle].last_frame =
                        std::cmp::min(self.local_connect_status[handle].last_frame, last_frame);
                }
                endpoint.disconnect();

                let candidate = last_frame.saturating_add(1);
                if self.sync_layer.current_frame() > candidate {
                    // remember to adjust simulation to account for the fact that the player disconnected a few frames ago,
                    // resimulating with correct disconnect flags (to account for user having some AI kick in).
                    // If another player already disconnected earlier in this tick, keep the
                    // earliest frame so all affected frames are resimulated with the
                    // corrected disconnect statuses instead of silently diverging from peers.
                    self.disconnect_frame = if self.disconnect_frame == NULL_FRAME {
                        candidate
                    } else {
                        std::cmp::min(self.disconnect_frame, candidate)
                    };
                }
            }
            PlayerType::Spectator(addr) => {
                let endpoint = self
                    .player_reg
                    .spectators
                    .get_mut(addr)
                    .expect("There should be no address without registered endpoint");
                endpoint.disconnect();
            }
            PlayerType::Local => (),
        }

        // check if all remotes are synchronized now
        self.check_initial_sync();
    }

    /// Change the session state to [`SessionState::Running`] if all UDP endpoints are synchronized.
    fn check_initial_sync(&mut self) {
        // if we are not synchronizing, we don't need to do anything
        if self.state != SessionState::Synchronizing {
            return;
        }

        // if any endpoint is not synchronized, we continue synchronizing
        for endpoint in self.player_reg.remotes.values_mut() {
            if !endpoint.is_synchronized() {
                return;
            }
        }
        for endpoint in self.player_reg.spectators.values_mut() {
            if !endpoint.is_synchronized() {
                return;
            }
        }

        // everyone is synchronized, so we can change state and accept input
        self.state = SessionState::Running;
    }

    /// Lockstep advance: local delayed input is sent, but the game frame only steps when all
    /// players have confirmed the current game frame. No prediction occurs, and the sync frame
    /// remains the public game frame.
    fn advance_lockstep_frame(&mut self, requests: &mut Vec<GgrsRequest<T>>) {
        self.register_local_inputs();

        let game_frame = self.sync_layer.current_frame();
        if self.lockstep_current_frame_confirmed() {
            let inputs = self
                .sync_layer
                .confirmed_inputs(game_frame, &self.local_connect_status)
                .into_iter()
                .enumerate()
                .map(|(handle, pi)| {
                    debug_assert_eq!(
                        pi.frame == NULL_FRAME,
                        self.local_connect_status[handle].disconnected
                            && self.local_connect_status[handle].last_frame < game_frame,
                        "confirmed_inputs returned NULL_FRAME for a connected player or \
                         a real frame for a disconnected player (handle {handle})"
                    );
                    if pi.frame == NULL_FRAME {
                        (pi.input, InputStatus::Disconnected)
                    } else {
                        (pi.input, InputStatus::Confirmed)
                    }
                })
                .collect();
            self.sync_layer.advance_frame();
            self.pending_local_inputs.clear();
            requests.push(GgrsRequest::AdvanceFrame { inputs });
        } else {
            debug!(
                "Lockstep stall: waiting for confirmation of frame {} (confirmed up to {})",
                game_frame,
                self.confirmed_frame(),
            );
        }

        let consumed_frame = self.sync_layer.current_frame().saturating_sub(1);
        let bookkeeping_frame = std::cmp::min(self.confirmed_frame(), consumed_frame);
        self.send_confirmed_inputs_to_spectators(bookkeeping_frame);
        self.sync_layer
            .set_last_confirmed_frame(bookkeeping_frame, self.sparse_saving);
    }

    /// Rollback advance: inputs are predicted and corrected on mismatch. The session may run
    /// up to `max_prediction` frames ahead of the last confirmed frame.
    /// NULL_FRAME for `last_confirmed_frame` is treated as 0 frames ahead so prediction can
    /// start immediately from frame 0 without any prior confirmation.
    fn advance_rollback_frame(
        &mut self,
        requests: &mut Vec<GgrsRequest<T>>,
    ) -> Result<(), GgrsError> {
        // find the confirmed frame for which we received all inputs
        let confirmed_frame = self.confirmed_frame();

        // check game consistency and roll back, if necessary
        self.handle_rollback_and_save(confirmed_frame, requests)?;

        // send confirmed inputs to spectators before throwing them away
        self.send_confirmed_inputs_to_spectators(confirmed_frame);

        // set the last confirmed frame and discard all saved inputs before that frame
        self.sync_layer
            .set_last_confirmed_frame(confirmed_frame, self.sparse_saving);

        self.register_local_inputs();

        let frames_ahead = if self.sync_layer.last_confirmed_frame() == NULL_FRAME {
            self.sync_layer.current_frame()
        } else {
            self.sync_layer.current_frame() - self.sync_layer.last_confirmed_frame()
        };
        if frames_ahead < self.max_prediction as i32 {
            let inputs = self
                .sync_layer
                .synchronized_inputs(&self.local_connect_status);
            self.sync_layer.advance_frame();
            self.pending_local_inputs.clear();
            requests.push(GgrsRequest::AdvanceFrame { inputs });
        } else {
            debug!(
                "Prediction Threshold reached. Skipping on frame {}",
                self.sync_layer.current_frame()
            );
        }
        Ok(())
    }

    /// Roll back to `min_confirmed` frame and resimulate the game with most up-to-date input data.
    fn handle_rollback_and_save(
        &mut self,
        confirmed_frame: Frame,
        requests: &mut Vec<GgrsRequest<T>>,
    ) -> Result<(), GgrsError> {
        let real_incorrect = self.sync_layer.check_simulation_consistency(NULL_FRAME);
        let first_incorrect = match (self.disconnect_frame, real_incorrect) {
            (NULL_FRAME, other) | (other, NULL_FRAME) => other,
            (disconnect, real) => std::cmp::min(disconnect, real),
        };
        if first_incorrect != NULL_FRAME {
            let rollback_target = self.rollback_target(first_incorrect);
            if self.disconnect_frame != NULL_FRAME && rollback_target.is_none() {
                // A peer-reported disconnect cannot be reconciled when the
                // inputs or saved state needed to roll back to it are gone
                // (for example when the reported disconnect frame is older
                // than the last confirmed frame). Continuing would silently
                // simulate the disconnected player differently from peers.
                return Err(GgrsError::InvalidRequest {
                    info: format!(
                        "Cannot reconcile peer-reported disconnect at frame {}: required rollback state is no longer available.",
                        self.disconnect_frame
                    ),
                });
            }
            let rolled_back = self.adjust_gamestate(first_incorrect, confirmed_frame, requests);
            if rolled_back {
                self.reconcile_spectators_after_rollback(first_incorrect);
            }
            self.disconnect_frame = NULL_FRAME;
        }

        let last_saved = self.sync_layer.last_saved_frame();
        if self.sparse_saving {
            self.check_last_saved_state(last_saved, confirmed_frame, requests);
        } else {
            requests.push(self.sync_layer.save_current_state());
        }
        Ok(())
    }

    /// Returns the frame a rollback for `first_incorrect` would load, or `None` when no
    /// loadable state exists for it.
    fn rollback_target(&self, first_incorrect: Frame) -> Option<Frame> {
        let current_frame = self.sync_layer.current_frame();
        // determine the frame to load
        let frame_to_load = if self.sparse_saving {
            // if sparse saving is turned on, we will rollback to the last saved state
            self.sync_layer.last_saved_frame()
        } else {
            // otherwise, we will rollback to first_incorrect
            first_incorrect
        };

        // A prediction for a frame that has not been simulated yet, a missing
        // saved frame, a negative frame, or a frame older than the prediction
        // window has no loadable state. A peer can request an arbitrary
        // disconnect frame, so ignore those instead of hitting the load_frame
        // assertions.
        let oldest_loadable = current_frame
            .saturating_sub(Frame::try_from(self.max_prediction).unwrap_or(Frame::MAX));
        // With sparse saving the loadable frame is the last saved frame, which
        // can be newer than a first-incorrect frame reported for an earlier
        // disconnect. There is no saved state we could correct from, so skip
        // instead of tripping the assertion below. Likewise, confirming frame
        // C discards inputs through C - 1 but retains C - 1 itself, so a
        // rollback target at that retained boundary is still replayable.
        let oldest_with_inputs = self.sync_layer.last_confirmed_frame().saturating_sub(1);
        if frame_to_load <= NULL_FRAME
            || frame_to_load >= current_frame
            || frame_to_load < oldest_loadable
            || frame_to_load < oldest_with_inputs
            || frame_to_load > first_incorrect
        {
            return None;
        }
        Some(frame_to_load)
    }

    /// Loads the saved state before `first_incorrect`, replays to `min_confirmed`,
    /// and requests the corrected save. Returns `false` when no loadable rollback
    /// state exists and the rollback was skipped.
    fn adjust_gamestate(
        &mut self,
        first_incorrect: Frame,
        min_confirmed: Frame,
        requests: &mut Vec<GgrsRequest<T>>,
    ) -> bool {
        let current_frame = self.sync_layer.current_frame();
        let Some(frame_to_load) = self.rollback_target(first_incorrect) else {
            let attempted = if self.sparse_saving {
                self.sync_layer.last_saved_frame()
            } else {
                first_incorrect
            };
            debug!(
                "Skipping rollback to frame {attempted} (current frame {current_frame}, first incorrect {first_incorrect})"
            );
            // The incorrect prediction can no longer be corrected; clear the
            // stale prediction state so later input() and confirmed-frame
            // bookkeeping do not panic on a frame outside the rollback window.
            self.sync_layer.reset_prediction();
            return false;
        };

        // we should always load a frame that is before or exactly the first incorrect frame
        assert!(frame_to_load <= first_incorrect);
        let count = current_frame - frame_to_load;

        // request to load that frame
        debug!(
            "Pushing request to load frame {} (current frame {})",
            frame_to_load, current_frame
        );
        requests.push(self.sync_layer.load_frame(frame_to_load));

        // we are now at the desired frame
        assert_eq!(self.sync_layer.current_frame(), frame_to_load);
        self.sync_layer.reset_prediction();
        self.invalidate_checksums_after(frame_to_load);

        // step forward to the previous current state, but with updated inputs
        for i in 0..count {
            let inputs = self
                .sync_layer
                .synchronized_inputs(&self.local_connect_status);

            // decide whether to request a state save
            if self.sparse_saving {
                // with sparse saving, we only save exactly the min_confirmed frame
                if self.sync_layer.current_frame() == min_confirmed {
                    requests.push(self.sync_layer.save_current_state());
                }
            } else {
                // without sparse saving, we save every state except the very first (just loaded that))
                if i > 0 {
                    requests.push(self.sync_layer.save_current_state());
                }
            }

            // advance the frame
            self.sync_layer.advance_frame();
            requests.push(GgrsRequest::AdvanceFrame { inputs });
        }
        // after all this, we should have arrived at the same frame where we started
        assert_eq!(self.sync_layer.current_frame(), current_frame);
        true
    }

    /// Keeps spectators and retained late-spectator history consistent after a
    /// rollback changed inputs for frames at or after `first_incorrect`.
    fn reconcile_spectators_after_rollback(&mut self, first_incorrect: Frame) {
        if first_incorrect >= self.next_spectator_frame {
            return;
        }

        if self.late_spectators {
            // Rewrite retained history for every published frame whose inputs
            // may have changed, so future spectators and spectators that have
            // not reached those frames replay the corrected inputs.
            for frame in first_incorrect..self.next_spectator_frame {
                let inputs = self
                    .sync_layer
                    .confirmed_inputs(frame, &self.local_connect_status);
                assert_eq!(inputs.len(), self.num_players);
                let mut input_map = HashMap::new();
                for (handle, input) in inputs.iter().enumerate() {
                    assert!(input.frame == NULL_FRAME || input.frame == frame);
                    input_map.insert(handle, *input);
                }
                debug_assert_eq!(self.input_history.len(), self.next_spectator_frame as usize);
                let mut entry = InputBytes::from_inputs::<T>(self.num_players, &input_map);
                // All-blank frames (for example when every player is
                // disconnected after a cutoff) have no input frame, but the
                // history entry still needs its frame for stream continuity.
                entry.frame = frame;
                self.input_history[frame as usize] = entry;
            }

            // A spectator that already received a changed frame cannot roll
            // back, so disconnect it. Spectators whose cursor has not passed
            // `first_incorrect` will stream the repaired history instead.
            let stale_spectators: Vec<T::Address> = self
                .player_reg
                .spectators
                .iter()
                .filter_map(|(addr, endpoint)| {
                    let cursor = self.spectator_cursors.get(addr).copied().unwrap_or(0);
                    (endpoint.is_running() && cursor > first_incorrect).then(|| addr.clone())
                })
                .collect();
            for addr in stale_spectators {
                self.disconnect_spectator_and_notify(addr);
            }
        } else {
            // Without retained history every running spectator has consumed
            // the changed frames and cannot be resynchronized in place.
            let running_spectators: Vec<T::Address> = self
                .player_reg
                .spectators
                .iter()
                .filter(|(_, endpoint)| endpoint.is_running())
                .map(|(addr, _)| addr.clone())
                .collect();
            for addr in running_spectators {
                self.disconnect_spectator_and_notify(addr);
            }
        }
    }

    fn disconnect_spectator_and_notify(&mut self, addr: T::Address) {
        let was_running = match self.player_reg.spectators.get_mut(&addr) {
            Some(endpoint) if endpoint.is_running() => {
                endpoint.disconnect();
                true
            }
            _ => false,
        };
        if was_running {
            self.event_queue.push_back(GgrsEvent::Disconnected { addr });
            while self.event_queue.len() > MAX_EVENT_QUEUE_SIZE {
                self.event_queue.pop_front();
            }
        }
    }

    /// For each spectator, send all confirmed input up until the minimum confirmed frame.
    fn send_confirmed_inputs_to_spectators(&mut self, confirmed_frame: Frame) {
        if self.num_spectators() == 0 && !self.late_spectators {
            return;
        }

        while self.next_spectator_frame <= confirmed_frame {
            if self.next_spectator_frame == Frame::MAX {
                // Frame::MAX cannot be advanced past, and the late-spectator
                // history is indexed by frame; stop instead of overflowing or
                // growing the history without bound.
                break;
            }
            let mut inputs = self
                .sync_layer
                .confirmed_inputs(self.next_spectator_frame, &self.local_connect_status);
            assert_eq!(inputs.len(), self.num_players);

            let mut input_map = HashMap::new();
            for (handle, input) in inputs.iter_mut().enumerate() {
                assert!(input.frame == NULL_FRAME || input.frame == self.next_spectator_frame);
                input_map.insert(handle, *input);
            }

            if self.late_spectators {
                debug_assert_eq!(self.input_history.len(), self.next_spectator_frame as usize);
                let mut entry = InputBytes::from_inputs::<T>(self.num_players, &input_map);
                entry.frame = self.next_spectator_frame;
                self.input_history.push(entry);
            } else {
                // send it to all spectators
                for endpoint in self.player_reg.spectators.values_mut() {
                    if endpoint.is_running() {
                        endpoint.send_input(&input_map, &self.local_connect_status);
                        endpoint.send_all_messages(&mut self.socket);
                    }
                }
            }

            // onto the next frame
            self.next_spectator_frame += 1;
        }

        if self.late_spectators {
            self.stream_history_to_spectators();
        }
    }

    /// Sends retained input history to each spectator, keeping at most [`SPECTATOR_SEND_WINDOW`] unacknowledged frames in flight per endpoint.
    /// Up to date Spectators receive newly confirmed inputs.
    /// Spectators added mid-session start at frame 0 and catch up (acknowledgements free up their window).
    fn stream_history_to_spectators(&mut self) {
        for (addr, endpoint) in self.player_reg.spectators.iter_mut() {
            if !endpoint.is_running() {
                continue;
            }

            let cursor = self.spectator_cursors.entry(addr.clone()).or_insert(0);
            let head = SPECTATOR_SEND_WINDOW.saturating_sub(endpoint.pending_output_len());
            let goal = std::cmp::min(
                self.next_spectator_frame,
                cursor.saturating_add(head as Frame),
            );

            if *cursor >= goal {
                continue;
            }

            while *cursor < goal {
                endpoint.send_input_bytes(
                    self.input_history[*cursor as usize].clone(),
                    &self.local_connect_status,
                );
                *cursor = cursor.saturating_add(1);
            }

            endpoint.send_all_messages(&mut self.socket);
        }
    }

    /// Check if players are registered as disconnected for earlier frames on other remote players in comparison to our local assumption.
    /// Disconnect players that are disconnected for other players and update the frame they disconnected
    fn update_player_disconnects(&mut self) {
        for handle in 0..self.num_players {
            let mut queue_connected = true;
            let mut queue_min_confirmed = i32::MAX;

            // check all player connection status for every remote player
            for endpoint in self.player_reg.remotes.values() {
                if !endpoint.is_running() {
                    continue;
                }
                let con_status = endpoint.peer_connect_status(handle);
                let connected = !con_status.disconnected;
                let min_confirmed = con_status.last_frame;

                queue_connected = queue_connected && connected;
                queue_min_confirmed = std::cmp::min(queue_min_confirmed, min_confirmed);
            }

            // check our local info for that player
            let local_connected = !self.local_connect_status[handle].disconnected;
            let local_min_confirmed = self.local_connect_status[handle].last_frame;

            if local_connected {
                queue_min_confirmed = std::cmp::min(queue_min_confirmed, local_min_confirmed);
            }

            if !queue_connected {
                // check to see if the remote disconnect is further back than we have disconnected that player.
                // If so, we need to re-adjust. This can happen when we e.g. detect our own disconnect at frame n
                // and later receive a disconnect notification for frame n-1.
                if local_connected || local_min_confirmed > queue_min_confirmed {
                    self.disconnect_player_at_frame(handle as PlayerHandle, queue_min_confirmed);
                }
            }
        }
    }

    /// Gather average frame advantage from each remote player endpoint and return the maximum.
    fn max_frame_advantage(&self) -> i32 {
        let mut interval = i32::MIN;
        for endpoint in self.player_reg.remotes.values() {
            for &handle in endpoint.handles() {
                if !self.local_connect_status[handle].disconnected {
                    interval = std::cmp::max(interval, endpoint.average_frame_advantage());
                }
            }
        }

        // if no remote player is connected
        if interval == i32::MIN {
            interval = 0;
        }

        interval
    }

    fn check_wait_recommendation(&mut self) {
        self.frames_ahead = self.max_frame_advantage();
        if self.sync_layer.current_frame() > self.next_recommended_sleep
            && self.frames_ahead >= MIN_RECOMMENDATION as i32
        {
            self.next_recommended_sleep =
                Self::recommendation_deadline(self.sync_layer.current_frame());
            self.event_queue.push_back(GgrsEvent::WaitRecommendation {
                skip_frames: self
                    .frames_ahead
                    .try_into()
                    .expect("frames ahead is negative despite being positive."),
            });
        }
    }

    fn check_last_saved_state(
        &mut self,
        last_saved: Frame,
        confirmed_frame: Frame,
        requests: &mut Vec<GgrsRequest<T>>,
    ) {
        // in sparse saving mode, we need to make sure not to lose the last saved frame
        if Self::frames_since_saved(self.sync_layer.current_frame(), last_saved)
            >= self.max_prediction as i32
        {
            // check if the current frame is confirmed, otherwise we need to roll back
            let rolled_back = if confirmed_frame >= self.sync_layer.current_frame() {
                // the current frame is confirmed, save it
                requests.push(self.sync_layer.save_current_state());
                true
            } else {
                // roll back to the last saved state, resimulate and save on the way
                self.adjust_gamestate(last_saved, confirmed_frame, requests)
            };

            // after all this, we should have saved the confirmed state. If the
            // rollback target was unavailable, the rollback was skipped and no
            // save can be asserted; report the condition instead of panicking.
            if rolled_back {
                assert!(
                    confirmed_frame == NULL_FRAME
                        || self.sync_layer.last_saved_frame()
                            == std::cmp::min(confirmed_frame, self.sync_layer.current_frame())
                );
            } else {
                warn!(
                    "Skipping sparse save at confirmed frame {} because rollback from saved frame {} was unavailable",
                    confirmed_frame, last_saved
                );
            }
        }
    }

    /// Handle events received from the UDP endpoints. Most events are being forwarded to the user for notification, but some require action.
    fn handle_event(
        &mut self,
        event: Event<T>,
        player_handles: Vec<PlayerHandle>,
        addr: T::Address,
    ) {
        match event {
            // forward to user
            Event::Synchronizing { total, count } => {
                self.event_queue
                    .push_back(GgrsEvent::Synchronizing { addr, total, count });
            }
            // forward to user
            Event::NetworkInterrupted { disconnect_timeout } => {
                self.event_queue.push_back(GgrsEvent::NetworkInterrupted {
                    addr,
                    disconnect_timeout,
                });
            }
            // forward to user
            Event::NetworkResumed => {
                self.event_queue
                    .push_back(GgrsEvent::NetworkResumed { addr });
            }
            // check if all remotes are synced, then forward to user
            Event::Synchronized => {
                self.check_initial_sync();
                self.event_queue.push_back(GgrsEvent::Synchronized { addr });
            }
            // disconnect the player, then forward to user
            Event::Disconnected => {
                for handle in player_handles {
                    let last_frame = if handle < self.num_players as PlayerHandle {
                        self.local_connect_status[handle].last_frame
                    } else {
                        NULL_FRAME // spectator
                    };

                    self.disconnect_player_at_frame(handle, last_frame);
                }

                self.event_queue.push_back(GgrsEvent::Disconnected { addr });
            }
            // add the input and all associated information
            Event::Input { input, player } => {
                // Input events only come from remote players. A spectator
                // endpoint has handles at or above num_players, and a peer at
                // such an address could otherwise trigger an out-of-bounds
                // index here, so ignore those inputs.
                if player >= self.num_players {
                    warn!(
                        "Ignoring input for invalid player handle {player} (num_players {})",
                        self.num_players
                    );
                    return;
                }
                if !self.local_connect_status[player].disconnected {
                    // check if the input comes in the correct sequence
                    let current_remote_frame = self.local_connect_status[player].last_frame;
                    if current_remote_frame != NULL_FRAME
                        && current_remote_frame.checked_add(1) != Some(input.frame)
                    {
                        // A peer can claim an arbitrary last frame in its
                        // connection status. Discard a mismatched input rather
                        // than overflowing or panicking.
                        warn!(
                            "Ignoring input for frame {} after peer-claimed frame {current_remote_frame}",
                            input.frame
                        );
                        return;
                    }
                    // Add the input first. If the queue rejects it (for
                    // example, a frame too far ahead to fit), do not advance
                    // the peer's connection status past data we never stored.
                    // Tell the protocol to rewind its acknowledgement so the
                    // sender keeps the rejected input pending and resends it.
                    let last_accepted = self.local_connect_status[player].last_frame;
                    if self.sync_layer.add_remote_input(player, input) == NULL_FRAME {
                        if let Some(endpoint) = self.player_reg.remotes.get_mut(&addr) {
                            endpoint.rewind_input_recv(last_accepted);
                        }
                        warn!(
                            "Ignoring remote input for frame {} that was rejected by the queue",
                            input.frame
                        );
                        return;
                    }
                    self.local_connect_status[player].last_frame = input.frame;
                }
            }
        }

        // check event queue size and discard oldest events if too big
        while self.event_queue.len() > MAX_EVENT_QUEUE_SIZE {
            self.event_queue.pop_front();
        }
    }

    fn frames_since_saved(current: Frame, last_saved: Frame) -> Frame {
        current.saturating_sub(last_saved)
    }

    fn recommendation_deadline(current: Frame) -> Frame {
        current.saturating_add(RECOMMENDATION_INTERVAL)
    }

    fn checksum_interval(interval: u32) -> Frame {
        Frame::try_from(interval).unwrap_or(Frame::MAX)
    }

    fn next_checksum_frame(last_sent: Frame, interval: Frame) -> Frame {
        if last_sent == NULL_FRAME {
            interval
        } else {
            last_sent.saturating_add(interval)
        }
    }

    fn checksum_history_floor(frame: Frame, interval: Frame) -> Frame {
        let window = (MAX_CHECKSUM_HISTORY_SIZE as i64 - 1).saturating_mul(i64::from(interval));
        (i64::from(frame).saturating_sub(window)).clamp(i64::from(i32::MIN), i64::from(i32::MAX))
            as Frame
    }

    /// Discards local checksum history and queued outgoing reports for states
    /// that a rollback is about to resimulate. The checksum of `frame_to_load`
    /// itself stays valid because loading that state does not change it;
    /// corrected states after it are reported again once their saves complete.
    /// Received peer reports are kept because the reporting peer's history may
    /// still be valid; comparisons validate their status digest and sequence.
    fn invalidate_checksums_after(&mut self, frame_to_load: Frame) {
        self.local_checksum_history
            .retain(|&frame, _| frame <= frame_to_load);
        if self.last_sent_checksum_frame > frame_to_load {
            self.last_sent_checksum_frame = self
                .local_checksum_history
                .keys()
                .copied()
                .max()
                .unwrap_or(NULL_FRAME);
        }
        for remote in self.player_reg.remotes.values_mut() {
            remote.invalidate_queued_checksum_reports_after(frame_to_load);
        }
    }

    /// Deterministic digest of the simulation-relevant disconnect state for a
    /// checksum at `frame`. A player disconnected after `last_frame` only
    /// changes states after `last_frame + 1`, so earlier frames keep a digest
    /// compatible with their pre-disconnect reports.
    fn disconnect_status_digest_for(statuses: &[ConnectionStatus], frame: Frame) -> u64 {
        let affected_cutoff = frame.saturating_sub(1);
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        for status in statuses {
            let changes_frame = status.disconnected && status.last_frame < affected_cutoff;
            hash ^= u64::from(changes_frame);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            if changes_frame {
                for byte in status.last_frame.to_le_bytes() {
                    hash ^= u64::from(byte);
                    hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
                }
            }
        }
        hash
    }

    fn disconnect_status_digest(&self, frame: Frame) -> u64 {
        Self::disconnect_status_digest_for(&self.local_connect_status, frame)
    }

    fn compare_local_checksums_against_peers(&mut self) {
        match self.desync_detection {
            DesyncDetection::On { .. } => {
                let checksum_cap = self.checksum_send_cap();
                let pending_disconnect = self.disconnect_frame != NULL_FRAME;
                for remote in self.player_reg.remotes.values_mut() {
                    let mut checked_frames = Vec::new();

                    for (&remote_frame, report) in &remote.pending_checksums {
                        if remote_frame >= self.sync_layer.last_confirmed_frame() {
                            // we're still waiting for inputs for this frame
                            continue;
                        }
                        if pending_disconnect && remote_frame > checksum_cap {
                            // A pending disconnect will resimulate states after
                            // the rollback frame; do not compare their stale
                            // checksums under the new disconnect history.
                            continue;
                        }
                        let status_digest = Self::disconnect_status_digest_for(
                            &self.local_connect_status,
                            remote_frame,
                        );
                        if report.status_digest != status_digest {
                            // The peer computed this checksum under a different
                            // disconnect history version. Keep the report (it
                            // may be replaced by a corrected report) but do not
                            // compare incompatible versions.
                            continue;
                        }
                        if let Some(&local_checksum) =
                            self.local_checksum_history.get(&remote_frame)
                        {
                            if local_checksum != report.checksum {
                                self.event_queue.push_back(GgrsEvent::DesyncDetected {
                                    frame: remote_frame,
                                    local_checksum,
                                    remote_checksum: report.checksum,
                                    addr: remote.peer_addr(),
                                });
                            }
                            checked_frames.push(remote_frame);
                        }
                    }

                    for frame in checked_frames {
                        remote.pending_checksums.remove_entry(&frame);
                    }
                }
            }
            DesyncDetection::Off => (),
        }
    }

    /// Highest frame whose checksum may be sent or compared right now. While a
    /// disconnect rollback is pending, states after the rollback frame will
    /// change, so their checksums are suppressed until the rollback
    /// invalidates and re-saves them.
    fn checksum_send_cap(&self) -> Frame {
        if self.disconnect_frame == NULL_FRAME {
            Frame::MAX
        } else {
            let last_confirmed = self.sync_layer.last_confirmed_frame();
            last_confirmed
                .min(self.disconnect_frame.saturating_sub(1))
                .max(NULL_FRAME)
        }
    }

    fn check_checksum_send_interval(&mut self) {
        match self.desync_detection {
            DesyncDetection::On { interval } => {
                let interval = Self::checksum_interval(interval);
                let frame_to_send =
                    Self::next_checksum_frame(self.last_sent_checksum_frame, interval);
                let send_limit = self
                    .sync_layer
                    .last_confirmed_frame()
                    .min(self.checksum_send_cap());

                if frame_to_send <= send_limit {
                    let Some(cell) =
                        self.sync_layer
                            .saved_state_by_frame(frame_to_send)
                            .or_else(|| {
                                self.sync_layer
                                    .latest_saved_state_in_range(frame_to_send, send_limit)
                            })
                    else {
                        return;
                    };

                    if let Some(checksum) = cell.checksum() {
                        let checksum_frame = cell.frame();
                        let status_digest = self.disconnect_status_digest(checksum_frame);
                        for remote in self.player_reg.remotes.values_mut() {
                            remote.send_checksum_report(checksum_frame, checksum, status_digest);
                        }
                        self.last_sent_checksum_frame = checksum_frame;
                        // collect locally for later comparison
                        self.local_checksum_history.insert(checksum_frame, checksum);

                        if self.local_checksum_history.len() > MAX_CHECKSUM_HISTORY_SIZE {
                            let oldest_frame_to_keep =
                                Self::checksum_history_floor(checksum_frame, interval);
                            self.local_checksum_history
                                .retain(|&frame, _| frame >= oldest_frame_to_keep);
                        }
                    }
                }
            }
            DesyncDetection::Off => (),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::network::messages::{Message, MessageBody};
    use crate::network::protocol::PendingChecksum;
    use crate::PredictRepeatLast;
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};

    struct NoopSocket;

    impl NonBlockingSocket<SocketAddr> for NoopSocket {
        fn send_to(&mut self, _msg: &Message, _addr: &SocketAddr) {}
        fn receive_all_messages(&mut self) -> Vec<(SocketAddr, Message)> {
            Vec::new()
        }
    }

    struct TestConfig;

    impl Config for TestConfig {
        type Input = u8;
        type InputPredictor = PredictRepeatLast;
        type State = ();
        type Address = SocketAddr;
    }

    fn session() -> P2PSession<TestConfig> {
        P2PSession::new(
            1,
            8,
            Box::new(NoopSocket),
            PlayerRegistry::new(),
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        )
    }

    #[test]
    fn adjust_gamestate_ignores_future_or_null_load_frames() {
        let mut session = session();
        let mut requests = Vec::new();

        // current frame is 0, so this frame has not been simulated yet
        session.adjust_gamestate(1, 0, &mut requests);
        assert!(requests.is_empty());

        // no saved frame exists yet
        session.adjust_gamestate(NULL_FRAME, 0, &mut requests);
        assert!(requests.is_empty());

        // negative frames from a peer-claimed disconnect frame cannot be loaded
        session.adjust_gamestate(Frame::MIN + 1, 0, &mut requests);
        assert!(requests.is_empty());
    }

    #[test]
    fn disconnect_claim_older_than_confirmed_frames_reports_error() {
        let addr: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Local);
        players.handles.insert(1, PlayerType::Remote(addr));
        let endpoint = crate::network::protocol::UdpProtocol::new(
            vec![1],
            addr,
            2,
            1,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::Off,
        );
        players.remotes.insert(addr, endpoint);
        let mut session = P2PSession::<TestConfig>::new(
            2,
            8,
            Box::new(NoopSocket),
            players,
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        for frame in 0..10 {
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(0, PlayerInput::new(frame, frame as u8)),
                frame
            );
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(1, PlayerInput::new(frame, frame as u8)),
                frame
            );
            session.local_connect_status[0].last_frame = frame;
            session.local_connect_status[1].last_frame = frame;
            let req = session.sync_layer.save_current_state();
            if let GgrsRequest::SaveGameState { cell, frame } = req {
                cell.save(frame, Some(()), None);
            }
            session.sync_layer.advance_frame();
        }
        session.sync_layer.set_last_confirmed_frame(10, false);

        // A peer-claimed disconnect at frame 2 asks for a rollback to frame 3,
        // whose inputs were already discarded when frame 10 was confirmed.
        session.disconnect_player_at_frame(1, 2);
        assert_eq!(session.local_connect_status[1].last_frame, 2);
        assert_eq!(session.disconnect_frame, 3);
        let mut requests = Vec::new();
        let result = session.handle_rollback_and_save(10, &mut requests);
        assert!(matches!(result, Err(GgrsError::InvalidRequest { .. })));
        assert!(requests.is_empty());
        assert_eq!(session.sync_layer.current_frame(), 10);
        // The error stays pending instead of being dropped silently.
        assert_eq!(session.disconnect_frame, 3);
    }

    #[test]
    fn adjust_gamestate_skips_sparse_rollback_older_than_last_saved() {
        let mut session = P2PSession::<TestConfig>::new(
            1,
            8,
            Box::new(NoopSocket),
            PlayerRegistry::new(),
            true,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        for _ in 0..9 {
            session.sync_layer.advance_frame();
        }
        let req = session.sync_layer.save_current_state();
        if let GgrsRequest::SaveGameState { cell, frame } = req {
            cell.save(frame, Some(()), None);
        }
        session.sync_layer.advance_frame();
        assert_eq!(session.sync_layer.last_saved_frame(), 9);

        let mut requests = Vec::new();
        // An earlier disconnect frame asks for a rollback before the only
        // saved state; there is nothing to load, so it is skipped.
        session.adjust_gamestate(3, 9, &mut requests);
        assert!(requests.is_empty());
        assert_eq!(session.sync_layer.current_frame(), 10);
    }

    #[test]
    fn adjust_gamestate_skips_frames_older_than_prediction_window() {
        let mut session = P2PSession::<TestConfig>::new(
            1,
            2,
            Box::new(NoopSocket),
            PlayerRegistry::new(),
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        // Start predicting frame 0, then receive a mismatching input for it.
        session
            .sync_layer
            .synchronized_inputs(&session.local_connect_status);
        assert_eq!(
            session
                .sync_layer
                .add_remote_input(0, PlayerInput::new(0, 9u8)),
            0
        );
        for _ in 0..10 {
            session.sync_layer.advance_frame();
        }
        let mut requests = Vec::new();
        // The mispredicted frame 0 is older than the 2-frame prediction
        // window; skipping the rollback must clear the stale prediction state.
        assert_ne!(
            session.sync_layer.check_simulation_consistency(NULL_FRAME),
            NULL_FRAME
        );
        session.adjust_gamestate(0, 4, &mut requests);
        assert!(requests.is_empty());
        assert_eq!(session.sync_layer.current_frame(), 10);
        assert_eq!(
            session.sync_layer.check_simulation_consistency(NULL_FRAME),
            NULL_FRAME
        );
        // The session can continue taking sequential inputs after skipping
        // the stale rollback.
        for frame in 1..=10 {
            assert_ne!(
                session
                    .sync_layer
                    .add_remote_input(0, PlayerInput::new(frame, frame as u8)),
                NULL_FRAME
            );
        }
        // Querying inputs must not trip the first-incorrect-frame assertion.
        let _ = session
            .sync_layer
            .synchronized_inputs(&session.local_connect_status);
    }

    #[test]
    fn wait_timeout_with_max_duration_does_not_panic() {
        let mut session: P2PSession<TestConfig> = P2PSession::new(
            1,
            0,
            Box::new(NoopSocket),
            PlayerRegistry::new(),
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        assert!(session
            .advance_frame_with_wait_timeout(Duration::MAX)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn frames_since_saved_saturates_at_null_sentinel() {
        assert_eq!(
            P2PSession::<TestConfig>::frames_since_saved(Frame::MAX, NULL_FRAME),
            Frame::MAX
        );
    }

    #[test]
    fn recommendation_deadline_saturates() {
        assert_eq!(
            P2PSession::<TestConfig>::recommendation_deadline(Frame::MAX),
            Frame::MAX
        );
    }

    #[test]
    fn checksum_arithmetic_saturates() {
        assert_eq!(
            P2PSession::<TestConfig>::checksum_interval(u32::MAX),
            Frame::MAX,
            "oversized interval clamps to the frame limit"
        );
        assert_eq!(
            P2PSession::<TestConfig>::next_checksum_frame(NULL_FRAME, Frame::MAX),
            Frame::MAX
        );
        assert_eq!(
            P2PSession::<TestConfig>::next_checksum_frame(Frame::MAX - 5, 60),
            Frame::MAX,
            "next checksum frame saturates"
        );
        assert_eq!(
            P2PSession::<TestConfig>::checksum_history_floor(Frame::MIN, Frame::MAX),
            Frame::MIN,
            "history floor saturates"
        );
    }

    #[test]
    fn add_spectator_rejects_exhausted_handle_space() {
        let mut session = session();
        session.late_spectators = true;
        let existing: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        let new_addr: SocketAddr = "127.0.0.1:12346".parse().unwrap();
        session
            .player_reg
            .handles
            .insert(PlayerHandle::MAX, PlayerType::Spectator(existing));

        assert!(matches!(
            session.add_spectator(new_addr),
            Err(GgrsError::InvalidRequest { .. })
        ));
        assert_eq!(session.player_reg.spectators.len(), 0);
    }

    #[test]
    fn input_event_for_non_player_handle_is_ignored() {
        let mut session = session();
        let addr: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        // A spectator endpoint owns handles >= num_players. An input packet
        // from that address must not index the player queues.
        session.handle_event(
            Event::Input {
                input: PlayerInput::new(0, 0u8),
                player: 1,
            },
            vec![1],
            addr,
        );
        assert_eq!(session.local_connect_status[0].last_frame, NULL_FRAME);
        assert_eq!(session.sync_layer.last_added_frame(0), NULL_FRAME);
    }

    #[test]
    fn confirmed_frame_cannot_exceed_current_frame() {
        let mut session = session();
        session
            .sync_layer
            .add_remote_input(0, PlayerInput::new(0, 0u8));
        session.local_connect_status[0] = ConnectionStatus {
            disconnected: false,
            last_frame: i32::MAX,
        };
        assert_eq!(
            session.confirmed_frame(),
            session.sync_layer.current_frame()
        );
    }

    #[test]
    fn peer_checksum_frames_are_compared_without_panicking() {
        let mut session = session();
        let addr: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        let host = crate::network::protocol::UdpProtocol::new(
            vec![0],
            addr,
            1,
            0,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::On { interval: 1 },
        );
        session.player_reg.remotes.insert(addr, host);
        session.desync_detection = DesyncDetection::On { interval: 1 };

        for _ in 0..10 {
            session.sync_layer.advance_frame();
        }
        session.sync_layer.set_last_confirmed_frame(5, false);
        session.local_checksum_history.insert(4, 10);

        let status_digest = session.disconnect_status_digest(4);
        {
            let remote = session.player_reg.remotes.get_mut(&addr).unwrap();
            for (frame, checksum) in [(4, 11), (5, 12), (i32::MAX, 13)] {
                remote.pending_checksums.insert(
                    frame,
                    PendingChecksum {
                        checksum,
                        sequence: 1,
                        status_digest,
                    },
                );
            }
        }

        session.compare_local_checksums_against_peers();

        assert!(session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::DesyncDetected { frame: 4, .. })));
        let remote = session.player_reg.remotes.get(&addr).unwrap();
        assert!(!remote.pending_checksums.contains_key(&4));
        assert!(remote.pending_checksums.contains_key(&5));
        assert!(remote.pending_checksums.contains_key(&i32::MAX));
    }

    #[test]
    fn peer_status_cannot_confirm_unstored_inputs() {
        let mut session = session();
        session.local_connect_status[0] = ConnectionStatus {
            disconnected: false,
            last_frame: i32::MAX,
        };
        assert_eq!(session.confirmed_frame(), NULL_FRAME);
    }

    #[test]
    fn rejected_local_input_does_not_advance_or_clear_pending_input() {
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Local);
        let mut session = P2PSession::<TestConfig>::new(
            1,
            8,
            Box::new(NoopSocket),
            players,
            false,
            DesyncDetection::Off,
            127,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        session.state = SessionState::Running;
        session.add_local_input(0, 0).unwrap();
        let requests = session.advance_frame().unwrap();
        assert!(matches!(
            requests.last(),
            Some(GgrsRequest::AdvanceFrame { .. })
        ));
        assert_eq!(session.current_frame(), 1);

        session.add_local_input(0, 1).unwrap();
        let result = session.advance_frame();
        let Err(error) = result else {
            panic!("an unstored local input must not advance the session");
        };
        assert!(matches!(error, GgrsError::InvalidRequest { .. }));
        assert_eq!(session.current_frame(), 1);
        assert_eq!(session.pending_local_inputs.len(), 1);
        assert_eq!(session.pending_local_inputs.get(&0).unwrap().frame, 1);
        assert_eq!(session.sync_layer.last_added_frame(0), 127);
    }

    #[test]
    fn rejected_remote_input_rewinds_protocol_acknowledgement() {
        use crate::network::compression::encode;
        use crate::network::messages::{ConnectionStatus, Input, MessageBody, MessageHeader};
        use crate::network::protocol::UdpProtocol;

        let addr: SocketAddr = "127.0.0.1:12346".parse().unwrap();
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Local);
        players.handles.insert(1, PlayerType::Remote(addr));
        let mut endpoint = UdpProtocol::<TestConfig>::new(
            vec![1],
            addr,
            2,
            1,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::Off,
        );
        let blank = bincode::serialize(&0u8).unwrap();
        let encoded_input = bincode::serialize(&99u8).unwrap();
        let msg = Message {
            header: MessageHeader { magic: 0 },
            body: MessageBody::Input(Input {
                peer_connect_status: vec![ConnectionStatus::default(); 2],
                disconnect_requested: false,
                start_frame: 128,
                ack_frame: NULL_FRAME,
                base_frame: NULL_FRAME,
                bytes: encode(&blank, [encoded_input].iter()),
            }),
        };
        endpoint.handle_message(&msg);
        assert_eq!(endpoint.last_received_frame(), 128);
        assert_eq!(endpoint.queued_input_acks(), vec![128]);
        players.remotes.insert(addr, endpoint);

        let mut session = P2PSession::<TestConfig>::new(
            2,
            8,
            Box::new(NoopSocket),
            players,
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        for frame in 0..128 {
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(1, PlayerInput::new(frame, frame as u8)),
                frame
            );
        }
        session.local_connect_status[1].last_frame = 127;

        // The queue is full, so the session rejects frame 128. The protocol
        // must lower its acknowledgement instead of acking the rejected frame.
        session.handle_event(
            Event::Input {
                input: PlayerInput::new(128, 99),
                player: 1,
            },
            vec![1],
            addr,
        );
        assert_eq!(session.local_connect_status[1].last_frame, 127);
        let endpoint = session.player_reg.remotes.get(&addr).unwrap();
        assert_eq!(endpoint.last_received_frame(), 127);
        assert_eq!(endpoint.queued_input_acks(), vec![127]);
    }

    #[test]
    fn stale_disconnect_does_not_hide_connected_peer_misprediction() {
        for sparse_saving in [false, true] {
            let mut session = P2PSession::<TestConfig>::new(
                3,
                8,
                Box::new(NoopSocket),
                PlayerRegistry::new(),
                sparse_saving,
                DesyncDetection::Off,
                0,
                60,
                false,
                Duration::from_millis(2000),
                Duration::from_millis(500),
            );
            for frame in 0..12 {
                // Players 0 and 1 have inputs for every frame. Player 2 is
                // predicted for frames 10 and 11, then receives mismatching
                // inputs.
                assert_eq!(
                    session
                        .sync_layer
                        .add_remote_input(0, PlayerInput::new(frame, frame as u8)),
                    frame
                );
                assert_eq!(
                    session
                        .sync_layer
                        .add_remote_input(1, PlayerInput::new(frame, frame as u8)),
                    frame
                );
                if frame < 10 {
                    assert_eq!(
                        session
                            .sync_layer
                            .add_remote_input(2, PlayerInput::new(frame, frame as u8)),
                        frame
                    );
                }
                if frame < 10 {
                    let _ = session
                        .sync_layer
                        .synchronized_inputs(&session.local_connect_status);
                } else if frame == 10 {
                    // Predict frame 10 for player 2, then record a mismatch.
                    let _ = session
                        .sync_layer
                        .synchronized_inputs(&session.local_connect_status);
                    assert_eq!(
                        session
                            .sync_layer
                            .add_remote_input(2, PlayerInput::new(frame, 99u8)),
                        frame
                    );
                } else {
                    assert_eq!(
                        session
                            .sync_layer
                            .add_remote_input(2, PlayerInput::new(frame, frame as u8)),
                        frame
                    );
                }
                if !sparse_saving || frame == 9 {
                    let req = session.sync_layer.save_current_state();
                    if let GgrsRequest::SaveGameState { cell, frame } = req {
                        cell.save(frame, Some(()), None);
                    }
                }
                session.sync_layer.advance_frame();
            }
            assert_eq!(session.sync_layer.current_frame(), 12);
            assert_eq!(
                session.sync_layer.last_saved_frame(),
                if sparse_saving { 9 } else { 11 }
            );
            session
                .sync_layer
                .set_last_confirmed_frame(8, sparse_saving);
            assert_ne!(
                session.sync_layer.check_simulation_consistency(NULL_FRAME),
                NULL_FRAME
            );

            // A stale disconnect at frame 2 cannot be rolled back to. The
            // session must report an explicit error instead of silently
            // discarding it, even when a real mismatch is also pending.
            session.disconnect_frame = 3;
            let mut requests = Vec::new();
            let result = session.handle_rollback_and_save(8, &mut requests);
            assert!(matches!(result, Err(GgrsError::InvalidRequest { .. })));
            assert!(requests.is_empty());
            assert_eq!(session.disconnect_frame, 3);
            assert_eq!(session.sync_layer.current_frame(), 12);
            assert_ne!(
                session.sync_layer.check_simulation_consistency(NULL_FRAME),
                NULL_FRAME
            );
        }
    }

    #[test]
    fn stale_disconnect_preserves_live_predictions_for_later_mismatch() {
        for sparse_saving in [false, true] {
            let mut session = P2PSession::<TestConfig>::new(
                2,
                8,
                Box::new(NoopSocket),
                PlayerRegistry::new(),
                sparse_saving,
                DesyncDetection::Off,
                0,
                60,
                false,
                Duration::from_millis(2000),
                Duration::from_millis(500),
            );
            for frame in 0..18 {
                assert_eq!(
                    session
                        .sync_layer
                        .add_remote_input(0, PlayerInput::new(frame, frame as u8)),
                    frame
                );
                if frame <= 10 {
                    assert_eq!(
                        session
                            .sync_layer
                            .add_remote_input(1, PlayerInput::new(frame, frame as u8)),
                        frame
                    );
                }
                if !sparse_saving || frame == 10 {
                    let req = session.sync_layer.save_current_state();
                    if let GgrsRequest::SaveGameState { cell, frame } = req {
                        cell.save(frame, Some(()), None);
                    }
                }
                // Requests for frames 11..17 predict player 1's inputs.
                let _ = session
                    .sync_layer
                    .synchronized_inputs(&session.local_connect_status);
                session.sync_layer.advance_frame();
            }
            assert_eq!(session.sync_layer.current_frame(), 18);
            session
                .sync_layer
                .set_last_confirmed_frame(10, sparse_saving);
            assert_eq!(
                session.sync_layer.check_simulation_consistency(NULL_FRAME),
                NULL_FRAME
            );

            // A stalled tick sees only a stale, unloadable disconnect frame. It
            // reports an error without touching the live prediction waiting on
            // frame 11.
            session.disconnect_frame = 3;
            let mut requests = Vec::new();
            let result = session.handle_rollback_and_save(10, &mut requests);
            assert!(matches!(result, Err(GgrsError::InvalidRequest { .. })));
            assert!(requests.is_empty());
            assert_eq!(session.disconnect_frame, 3);
            assert_eq!(session.sync_layer.current_frame(), 18);
            assert_eq!(
                session.sync_layer.check_simulation_consistency(NULL_FRAME),
                NULL_FRAME
            );

            // A differing input for predicted frame 11 arrives afterwards and
            // is still detected and rolled back once the stale disconnect has
            // been cleared by the application handling the error.
            session.disconnect_frame = NULL_FRAME;
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(1, PlayerInput::new(11, 99u8)),
                11
            );
            assert_ne!(
                session.sync_layer.check_simulation_consistency(NULL_FRAME),
                NULL_FRAME
            );
            let mut requests = Vec::new();
            session
                .handle_rollback_and_save(10, &mut requests)
                .expect("real mismatch should still roll back");
            let loaded = requests.iter().find_map(|request| match request {
                GgrsRequest::LoadGameState { frame, .. } => Some(*frame),
                _ => None,
            });
            assert_eq!(
                loaded,
                Some(if sparse_saving { 10 } else { 11 }),
                "sparse_saving={sparse_saving}"
            );
            assert_eq!(
                session.sync_layer.check_simulation_consistency(NULL_FRAME),
                NULL_FRAME
            );
        }
    }

    #[test]
    fn sparse_save_skips_assertion_when_rollback_target_unavailable() {
        let mut session = P2PSession::<TestConfig>::new(
            1,
            8,
            Box::new(NoopSocket),
            PlayerRegistry::new(),
            true,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        session.sync_layer.set_current_frame_for_test(4);
        let save = session.sync_layer.save_current_state();
        if let GgrsRequest::SaveGameState { cell, frame } = save {
            cell.save(frame, Some(()), None);
        }
        session.sync_layer.set_current_frame_for_test(12);
        // Sparse mode normally caps last_confirmed at the last saved frame, so
        // this combination only occurs if that invariant is broken.
        session.sync_layer.set_last_confirmed_frame(7, false);
        assert_eq!(session.sync_layer.last_saved_frame(), 4);

        let mut requests = Vec::new();
        session.check_last_saved_state(4, 8, &mut requests);
        assert!(requests.is_empty());
        assert_eq!(session.sync_layer.current_frame(), 12);
    }

    #[test]
    fn disconnect_claim_at_retained_confirmed_boundary_is_reconciled() {
        let addr: SocketAddr = "127.0.0.1:12347".parse().unwrap();
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Local);
        players.handles.insert(1, PlayerType::Remote(addr));
        let endpoint = crate::network::protocol::UdpProtocol::new(
            vec![1],
            addr,
            2,
            1,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::Off,
        );
        players.remotes.insert(addr, endpoint);
        let mut session = P2PSession::<TestConfig>::new(
            2,
            8,
            Box::new(NoopSocket),
            players,
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        for frame in 0..=10 {
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(0, PlayerInput::new(frame, frame as u8)),
                frame
            );
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(1, PlayerInput::new(frame, frame as u8)),
                frame
            );
            session.local_connect_status[0].last_frame = frame;
            session.local_connect_status[1].last_frame = frame;
            let req = session.sync_layer.save_current_state();
            if let GgrsRequest::SaveGameState { cell, frame } = req {
                cell.save(frame, Some(()), None);
            }
            session.sync_layer.advance_frame();
        }
        // Confirming frame 10 discards inputs through frame 9, but frame 9
        // itself remains retained and loadable.
        session.sync_layer.set_last_confirmed_frame(10, false);

        session.disconnect_player_at_frame(1, 8);
        assert_eq!(session.disconnect_frame, 9);
        let mut requests = Vec::new();
        session
            .handle_rollback_and_save(10, &mut requests)
            .expect("retained confirmed-boundary rollback should replay");
        assert_eq!(session.disconnect_frame, NULL_FRAME);
        assert_eq!(session.sync_layer.current_frame(), 11);
        let loaded = requests.iter().find_map(|request| match request {
            GgrsRequest::LoadGameState { frame, .. } => Some(*frame),
            _ => None,
        });
        assert_eq!(loaded, Some(9));
        let replayed: Vec<_> = requests
            .iter()
            .filter_map(|request| match request {
                GgrsRequest::AdvanceFrame { inputs } => Some(inputs.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(replayed.len(), 2);
        for inputs in replayed {
            assert_eq!(inputs[0].1, InputStatus::Confirmed);
            assert_eq!(inputs[1].1, InputStatus::Disconnected);
        }
    }

    fn populated_session(
        late_spectators: bool,
        desync_detection: DesyncDetection,
    ) -> (P2PSession<TestConfig>, SocketAddr) {
        let addr: SocketAddr = "127.0.0.1:12349".parse().unwrap();
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Local);
        players.handles.insert(1, PlayerType::Remote(addr));
        let endpoint = crate::network::protocol::UdpProtocol::new(
            vec![1],
            addr,
            2,
            1,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            desync_detection,
        );
        players.remotes.insert(addr, endpoint);
        let mut session = P2PSession::<TestConfig>::new(
            2,
            8,
            Box::new(NoopSocket),
            players,
            false,
            desync_detection,
            0,
            60,
            late_spectators,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        for frame in 0..=10 {
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(0, PlayerInput::new(frame, frame as u8)),
                frame
            );
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(1, PlayerInput::new(frame, frame as u8)),
                frame
            );
            session.local_connect_status[0].last_frame = frame;
            session.local_connect_status[1].last_frame = frame;
            let req = session.sync_layer.save_current_state();
            if let GgrsRequest::SaveGameState { cell, frame: saved } = req {
                cell.save(saved, Some(()), Some(saved as u128));
            }
            session.sync_layer.advance_frame();
        }
        (session, addr)
    }

    #[test]
    fn disconnect_rollback_repairs_published_late_spectator_history() {
        let (mut session, _addr) = populated_session(true, DesyncDetection::Off);
        session.send_confirmed_inputs_to_spectators(10);
        assert_eq!(session.next_spectator_frame, 11);
        assert_eq!(session.input_history.len(), 11);
        let published_frame_8 = session.input_history[8].clone();
        let published_frame_9 = session.input_history[9].clone();
        let published_frame_10 = session.input_history[10].clone();
        session.sync_layer.set_last_confirmed_frame(10, false);

        session.disconnect_player_at_frame(1, 8);
        assert_eq!(session.disconnect_frame, 9);
        let mut requests = Vec::new();
        session
            .handle_rollback_and_save(10, &mut requests)
            .expect("no connected spectator should block the rollback");
        assert_eq!(session.disconnect_frame, NULL_FRAME);
        assert_eq!(session.sync_layer.current_frame(), 11);
        assert_eq!(session.next_spectator_frame, 11);
        assert_eq!(
            session.input_history[8].bytes, published_frame_8.bytes,
            "frames before the disconnect cutoff stay unchanged"
        );
        assert_ne!(
            session.input_history[9].bytes, published_frame_9.bytes,
            "published history after the cutoff must be repaired"
        );
        assert_ne!(
            session.input_history[10].bytes, published_frame_10.bytes,
            "all affected published frames must be repaired"
        );
        let loaded = requests.iter().find_map(|request| match request {
            GgrsRequest::LoadGameState { frame, .. } => Some(*frame),
            _ => None,
        });
        assert_eq!(loaded, Some(9));
    }

    #[test]
    fn disconnect_rollback_disconnects_stale_late_spectators_and_keeps_lagging() {
        let (mut session, _addr) = populated_session(true, DesyncDetection::Off);
        session.send_confirmed_inputs_to_spectators(10);
        let stale_addr: SocketAddr = "127.0.0.1:12351".parse().unwrap();
        let fresh_addr: SocketAddr = "127.0.0.1:12352".parse().unwrap();
        session.add_spectator(stale_addr).unwrap();
        session.add_spectator(fresh_addr).unwrap();
        session
            .player_reg
            .spectators
            .get_mut(&stale_addr)
            .unwrap()
            .mark_running_for_test();
        session
            .player_reg
            .spectators
            .get_mut(&fresh_addr)
            .unwrap()
            .mark_running_for_test();
        // The stale spectator already received frame 9; the lagging one is
        // still waiting to receive frame 9 and will stream repaired history.
        session.spectator_cursors.insert(stale_addr, 10);
        session.spectator_cursors.insert(fresh_addr, 9);
        session.sync_layer.set_last_confirmed_frame(10, false);

        session.disconnect_player_at_frame(1, 8);
        let mut requests = Vec::new();
        session
            .handle_rollback_and_save(10, &mut requests)
            .expect("rollback should repair history and disconnect only stale spectators");
        assert_eq!(session.disconnect_frame, NULL_FRAME);
        assert!(!session.player_reg.spectators[&stale_addr].is_running());
        assert!(session.player_reg.spectators[&fresh_addr].is_running());
        assert!(session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::Disconnected { addr } if *addr == stale_addr)));
        assert!(!session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::Disconnected { addr } if *addr == fresh_addr)));
    }

    #[test]
    fn disconnect_rollback_disconnects_running_spectators_without_late_history() {
        let (mut session, _addr) = populated_session(false, DesyncDetection::Off);
        let spec_addr: SocketAddr = "127.0.0.1:12353".parse().unwrap();
        let mut endpoint = crate::network::protocol::UdpProtocol::new(
            vec![2],
            spec_addr,
            2,
            2,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::Off,
        );
        endpoint.mark_running_for_test();
        session
            .player_reg
            .handles
            .insert(2, PlayerType::Spectator(spec_addr));
        session.player_reg.spectators.insert(spec_addr, endpoint);
        session.send_confirmed_inputs_to_spectators(10);
        assert_eq!(session.next_spectator_frame, 11);
        session.sync_layer.set_last_confirmed_frame(10, false);

        session.disconnect_player_at_frame(1, 8);
        let mut requests = Vec::new();
        session
            .handle_rollback_and_save(10, &mut requests)
            .expect("rollback should proceed after disconnecting live spectators");
        assert_eq!(session.disconnect_frame, NULL_FRAME);
        assert!(!session.player_reg.spectators[&spec_addr].is_running());
        assert!(session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::Disconnected { addr } if *addr == spec_addr)));
    }

    #[test]
    fn multiple_disconnects_before_advance_rollback_to_earliest_frame() {
        let addrs: [SocketAddr; 3] = [
            "127.0.0.1:12360".parse().unwrap(),
            "127.0.0.1:12361".parse().unwrap(),
            "127.0.0.1:12362".parse().unwrap(),
        ];
        let mut players = PlayerRegistry::new();
        for (handle, addr) in addrs.iter().enumerate() {
            players
                .handles
                .insert(handle as PlayerHandle, PlayerType::Remote(*addr));
            let endpoint = UdpProtocol::new(
                vec![handle as PlayerHandle],
                *addr,
                3,
                0,
                Duration::from_millis(2000),
                Duration::from_millis(500),
                60,
                DesyncDetection::Off,
            );
            players.remotes.insert(*addr, endpoint);
        }
        let mut session = P2PSession::<TestConfig>::new(
            3,
            8,
            Box::new(NoopSocket),
            players,
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        for frame in 0..=11 {
            for handle in 0..3 {
                assert_eq!(
                    session.sync_layer.add_remote_input(
                        handle,
                        PlayerInput::new(frame, (frame as u8).wrapping_add(handle as u8)),
                    ),
                    frame
                );
                session.local_connect_status[handle].last_frame = frame;
            }
            let req = session.sync_layer.save_current_state();
            if let GgrsRequest::SaveGameState { cell, frame: saved } = req {
                cell.save(saved, Some(()), Some(saved as u128));
            }
            session.sync_layer.advance_frame();
        }
        assert_eq!(session.sync_layer.current_frame(), 12);

        session.disconnect_player_at_frame(0, 8);
        assert_eq!(session.disconnect_frame, 9);
        session.disconnect_player_at_frame(1, 10);
        assert_eq!(
            session.disconnect_frame, 9,
            "a later disconnect must not overwrite the earliest rollback frame"
        );

        let mut requests = Vec::new();
        session
            .handle_rollback_and_save(11, &mut requests)
            .expect("rollback should reconcile both disconnects from the earliest frame");
        assert_eq!(session.disconnect_frame, NULL_FRAME);
        assert_eq!(session.sync_layer.current_frame(), 12);
        let loaded = requests.iter().find_map(|request| match request {
            GgrsRequest::LoadGameState { frame, .. } => Some(*frame),
            _ => None,
        });
        assert_eq!(loaded, Some(9));
        let replayed: Vec<_> = requests
            .iter()
            .filter_map(|request| match request {
                GgrsRequest::AdvanceFrame { inputs } => Some(inputs.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(replayed.len(), 3, "frames 9, 10 and 11 must be replayed");
        for (offset, inputs) in replayed.iter().enumerate() {
            let frame = 9 + offset as Frame;
            assert_eq!(inputs[0].1, InputStatus::Disconnected);
            assert_eq!(
                inputs[1].1,
                if frame <= 10 {
                    InputStatus::Confirmed
                } else {
                    InputStatus::Disconnected
                }
            );
            assert_eq!(inputs[2].1, InputStatus::Confirmed);
        }
    }

    #[test]
    fn disconnect_rollback_streams_repaired_all_blank_history() {
        let addr0: SocketAddr = "127.0.0.1:12355".parse().unwrap();
        let addr1: SocketAddr = "127.0.0.1:12356".parse().unwrap();
        let spec_addr: SocketAddr = "127.0.0.1:12357".parse().unwrap();
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Remote(addr0));
        players.handles.insert(1, PlayerType::Remote(addr1));
        for (handle, addr) in [(0, addr0), (1, addr1)] {
            let endpoint = UdpProtocol::new(
                vec![handle],
                addr,
                2,
                0,
                Duration::from_millis(2000),
                Duration::from_millis(500),
                60,
                DesyncDetection::Off,
            );
            players.remotes.insert(addr, endpoint);
        }
        let sent = Arc::new(Mutex::new(Vec::new()));
        let mut session = P2PSession::<TestConfig>::new(
            2,
            8,
            Box::new(RecordingSocket { sent: sent.clone() }),
            players,
            false,
            DesyncDetection::Off,
            0,
            60,
            true,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        session.state = SessionState::Running;
        for frame in 0..=10 {
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(0, PlayerInput::new(frame, frame as u8)),
                frame
            );
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(1, PlayerInput::new(frame, frame as u8)),
                frame
            );
            session.local_connect_status[0].last_frame = frame;
            session.local_connect_status[1].last_frame = frame;
            let req = session.sync_layer.save_current_state();
            if let GgrsRequest::SaveGameState { cell, frame: saved } = req {
                cell.save(saved, Some(()), Some(saved as u128));
            }
            session.sync_layer.advance_frame();
        }
        session.send_confirmed_inputs_to_spectators(10);
        assert_eq!(session.next_spectator_frame, 11);

        session.add_spectator(spec_addr).unwrap();
        let status = session.local_connect_status.clone();
        let spec = session.player_reg.spectators.get_mut(&spec_addr).unwrap();
        spec.mark_running_for_test();
        // The lagging spectator already acknowledged frame 8, so the next
        // streamed frame must continue at frame 9.
        spec.send_input_bytes(
            InputBytes {
                frame: 8,
                bytes: vec![0, 0],
            },
            &status,
        );
        spec.handle_message(&Message {
            header: crate::network::messages::MessageHeader { magic: 0 },
            body: MessageBody::InputAck(crate::network::messages::InputAck { ack_frame: 8 }),
        });
        session.spectator_cursors.insert(spec_addr, 9);
        session.sync_layer.set_last_confirmed_frame(10, false);

        session.disconnect_player_at_frame(0, 8);
        session.disconnect_player_at_frame(1, 8);
        assert_eq!(session.disconnect_frame, 9);
        let mut requests = Vec::new();
        session
            .handle_rollback_and_save(10, &mut requests)
            .expect("all-remote rollback should repair all-blank history");
        for frame in 9..=10 {
            assert_eq!(
                session.input_history[frame as usize].frame, frame,
                "repaired all-blank history entry must keep its frame number"
            );
            assert!(session.input_history[frame as usize]
                .bytes
                .iter()
                .all(|&byte| byte == 0));
        }
        assert!(session.player_reg.spectators[&spec_addr].is_running());

        sent.lock().unwrap().clear();
        session.stream_history_to_spectators();
        let sent = sent.lock().unwrap();
        let input_packets: Vec<(Frame, Vec<Vec<u8>>)> = sent
            .iter()
            .filter_map(|msg| match &msg.body {
                MessageBody::Input(body) => {
                    let blank = [0u8, 0u8];
                    let decoded = crate::network::compression::decode(&blank, &body.bytes).unwrap();
                    Some((body.start_frame, decoded))
                }
                _ => None,
            })
            .collect();
        let frames: Vec<Frame> = input_packets.iter().map(|(f, _)| *f).collect();
        assert!(
            frames.contains(&9),
            "repaired frame 9 must stream, got {frames:?}"
        );
        assert!(
            !frames.contains(&NULL_FRAME),
            "repaired all-blank history must not stream at NULL_FRAME"
        );
        assert!(
            input_packets
                .iter()
                .any(|(start, decoded)| *start == 9 && decoded.len() == 2),
            "one packet must stream repaired frames 9 and 10: {input_packets:?}"
        );
    }

    #[test]
    fn disconnect_rollback_at_next_unpublished_spectator_frame_is_allowed() {
        let (mut session, _addr) = populated_session(true, DesyncDetection::Off);
        session.send_confirmed_inputs_to_spectators(8);
        assert_eq!(session.next_spectator_frame, 9);
        assert_eq!(session.input_history.len(), 9);
        session.sync_layer.set_last_confirmed_frame(10, false);

        session.disconnect_player_at_frame(1, 8);
        assert_eq!(session.disconnect_frame, 9);
        let mut requests = Vec::new();
        session
            .handle_rollback_and_save(10, &mut requests)
            .expect("rollback at the first unpublished spectator frame should replay");
        assert_eq!(session.disconnect_frame, NULL_FRAME);
        assert_eq!(session.sync_layer.current_frame(), 11);
        let loaded = requests.iter().find_map(|request| match request {
            GgrsRequest::LoadGameState { frame, .. } => Some(*frame),
            _ => None,
        });
        assert_eq!(loaded, Some(9));
    }

    #[test]
    fn rollback_invalidates_stale_checksum_reports_and_resends_corrected_checksums() {
        let (mut session, addr) = populated_session(true, DesyncDetection::On { interval: 1 });
        session.sync_layer.set_last_confirmed_frame(10, false);
        session.local_checksum_history.insert(9, 9);
        session.local_checksum_history.insert(10, 10);
        session.last_sent_checksum_frame = 10;
        let old_digest_9 = session.disconnect_status_digest(9);
        let old_digest_10 = session.disconnect_status_digest(10);
        {
            let remote = session.player_reg.remotes.get_mut(&addr).unwrap();
            remote.pending_checksums.insert(
                9,
                PendingChecksum {
                    checksum: 9,
                    sequence: 1,
                    status_digest: old_digest_9,
                },
            );
            remote.pending_checksums.insert(
                10,
                PendingChecksum {
                    checksum: 999,
                    sequence: 1,
                    status_digest: old_digest_10,
                },
            );
            remote.send_checksum_report(10, 10, old_digest_10);
            remote.send_checksum_report(9, 9, old_digest_9);
        }

        session.disconnect_player_at_frame(1, 8);
        let new_digest_9 = session.disconnect_status_digest(9);
        let new_digest_10 = session.disconnect_status_digest(10);
        assert_eq!(old_digest_9, new_digest_9);
        assert_ne!(old_digest_10, new_digest_10);
        let mut requests = Vec::new();
        session
            .handle_rollback_and_save(10, &mut requests)
            .expect("retained-boundary rollback should replay");

        assert_eq!(session.local_checksum_history.get(&9), Some(&9));
        assert!(!session.local_checksum_history.contains_key(&10));
        assert_eq!(session.last_sent_checksum_frame, 9);
        assert!(!session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::DesyncDetected { .. })));
        {
            let remote = session.player_reg.remotes.get_mut(&addr).unwrap();
            // Received reports are retained; queued outgoing reports after the
            // loaded frame are dropped because our own state will change.
            assert!(remote.pending_checksums.contains_key(&9));
            assert!(remote.pending_checksums.contains_key(&10));
            assert_eq!(remote.queued_checksum_reports(), vec![(9, 9)]);
        }

        // Reports computed under the pre-disconnect version must not be
        // compared against corrected local checksums even after confirmation.
        session.sync_layer.set_last_confirmed_frame(11, false);
        session.compare_local_checksums_against_peers();
        assert!(!session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::DesyncDetected { .. })));
        {
            let remote = session.player_reg.remotes.get(&addr).unwrap();
            assert!(
                !remote.pending_checksums.contains_key(&9),
                "frame 9 is unaffected by the disconnect cutoff and still compares"
            );
            assert!(remote.pending_checksums.contains_key(&10));
        }

        // Once the application saves the resimulated state, the corrected
        // checksum for frame 10 is reported again instead of comparing the
        // pre-rollback value.
        for request in &requests {
            if let GgrsRequest::SaveGameState { cell, frame } = request {
                if *frame == 10 {
                    cell.save(*frame, Some(()), Some(333));
                }
            }
        }
        session.check_checksum_send_interval();
        assert_eq!(session.last_sent_checksum_frame, 10);
        assert_eq!(session.local_checksum_history.get(&10), Some(&333));
        {
            let remote = session.player_reg.remotes.get_mut(&addr).unwrap();
            assert_eq!(remote.queued_checksum_reports(), vec![(9, 9), (10, 333)]);
            // Accept a corrected peer report with the new disconnect digest,
            // then verify a delayed older report cannot overwrite it.
            remote.handle_message(&Message {
                header: crate::network::messages::MessageHeader { magic: 0 },
                body: MessageBody::ChecksumReport(crate::network::messages::ChecksumReport {
                    frame: 10,
                    checksum: 333,
                    sequence: 2,
                    status_digest: new_digest_10,
                }),
            });
            remote.handle_message(&Message {
                header: crate::network::messages::MessageHeader { magic: 0 },
                body: MessageBody::ChecksumReport(crate::network::messages::ChecksumReport {
                    frame: 10,
                    checksum: 999,
                    sequence: 1,
                    status_digest: old_digest_10,
                }),
            });
            assert_eq!(
                remote.pending_checksums.get(&10).map(|p| p.checksum),
                Some(333)
            );
        }
        session.sync_layer.set_last_confirmed_frame(11, false);
        session.compare_local_checksums_against_peers();
        assert!(!session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::DesyncDetected { .. })));
        let remote = session.player_reg.remotes.get(&addr).unwrap();
        assert!(!remote.pending_checksums.contains_key(&10));
    }

    #[test]
    fn failed_disconnect_reconciliation_suppresses_stale_checksum_reports() {
        let (mut session, addr) = populated_session(false, DesyncDetection::On { interval: 1 });
        let old_digest_9 = session.disconnect_status_digest(9);
        let old_digest_10 = session.disconnect_status_digest(10);
        session.local_checksum_history.insert(9, 9);
        session.local_checksum_history.insert(10, 10);
        session.last_sent_checksum_frame = 8;
        {
            let remote = session.player_reg.remotes.get_mut(&addr).unwrap();
            remote.pending_checksums.insert(
                9,
                PendingChecksum {
                    checksum: 9,
                    sequence: 1,
                    status_digest: old_digest_9,
                },
            );
            remote.pending_checksums.insert(
                10,
                PendingChecksum {
                    checksum: 999,
                    sequence: 1,
                    status_digest: old_digest_10,
                },
            );
        }
        // Discard inputs through frame 9, retaining only frame 9, so a
        // disconnect at frame 7 cannot roll back to frame 8.
        session.sync_layer.set_last_confirmed_frame(10, false);
        session.last_sent_checksum_frame = 8;

        session.disconnect_player_at_frame(1, 7);
        assert_eq!(session.disconnect_frame, 8);
        session.state = SessionState::Running;
        session
            .pending_local_inputs
            .insert(0, PlayerInput::new(11, 11u8));
        let mut requests = Vec::new();
        let result = session.handle_rollback_and_save(10, &mut requests);
        assert!(matches!(result, Err(GgrsError::InvalidRequest { .. })));
        assert_eq!(session.disconnect_frame, 8);

        // A failed reconciliation keeps the disconnect pending. The saved
        // checksum for the affected frame 9 must not be queued with the new
        // disconnect digest, and the send cursor must not advance past the cap.
        assert_eq!(session.checksum_send_cap(), 7);
        session.check_checksum_send_interval();
        assert_eq!(session.last_sent_checksum_frame, 8);
        {
            let remote = session.player_reg.remotes.get(&addr).unwrap();
            assert!(
                remote.queued_checksum_reports().is_empty(),
                "suppressed reports must not be sent"
            );
        }
        session.compare_local_checksums_against_peers();
        {
            let remote = session.player_reg.remotes.get(&addr).unwrap();
            assert!(remote.pending_checksums.contains_key(&9));
            assert!(remote.pending_checksums.contains_key(&10));
        }
        assert!(!session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::DesyncDetected { .. })));
    }

    #[test]
    fn local_rollback_preserves_valid_remote_checksum_report() {
        let (mut session, addr) = populated_session(false, DesyncDetection::On { interval: 1 });
        let status_digest = session.disconnect_status_digest(6);
        {
            let remote = session.player_reg.remotes.get_mut(&addr).unwrap();
            remote.pending_checksums.insert(
                6,
                PendingChecksum {
                    checksum: 66,
                    sequence: 1,
                    status_digest,
                },
            );
        }
        session.sync_layer.set_last_confirmed_frame(4, false);

        let mut requests = Vec::new();
        session.adjust_gamestate(5, 4, &mut requests);
        assert_eq!(session.sync_layer.current_frame(), 11);
        {
            let remote = session.player_reg.remotes.get(&addr).unwrap();
            assert_eq!(
                remote.pending_checksums.get(&6).map(|p| p.checksum),
                Some(66),
                "a local-only rollback must keep the peer's valid report"
            );
        }

        // After resimulation, the corrected local checksum matches the
        // preserved peer report and clears it without a false desync.
        session.local_checksum_history.insert(6, 66);
        session.sync_layer.set_last_confirmed_frame(7, false);
        session.compare_local_checksums_against_peers();
        assert!(!session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::DesyncDetected { .. })));
        let remote = session.player_reg.remotes.get(&addr).unwrap();
        assert!(!remote.pending_checksums.contains_key(&6));
    }

    #[test]
    fn lockstep_rejects_historical_disconnect_that_requires_rollback() {
        let addr: SocketAddr = "127.0.0.1:12350".parse().unwrap();
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Local);
        players.handles.insert(1, PlayerType::Remote(addr));
        let endpoint = crate::network::protocol::UdpProtocol::new(
            vec![1],
            addr,
            2,
            1,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::Off,
        );
        players.remotes.insert(addr, endpoint);
        let mut session = P2PSession::<TestConfig>::new(
            2,
            0,
            Box::new(NoopSocket),
            players,
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        session.state = SessionState::Running;
        for frame in 0..=10 {
            assert_eq!(
                session
                    .sync_layer
                    .add_local_input(0, PlayerInput::new(frame, frame as u8)),
                frame
            );
            assert_eq!(
                session
                    .sync_layer
                    .add_remote_input(1, PlayerInput::new(frame, frame as u8)),
                frame
            );
            session.sync_layer.advance_frame();
        }
        assert_eq!(session.sync_layer.current_frame(), 11);
        session.local_connect_status[0].last_frame = 10;
        session.local_connect_status[1].last_frame = 10;
        session.add_local_input(0, 0).unwrap();

        session.disconnect_player_at_frame(1, 9);
        assert_eq!(session.disconnect_frame, 10);
        let result = session.advance_frame_after_poll();
        assert!(
            matches!(result, Err(GgrsError::InvalidRequest { .. })),
            "lockstep mode cannot replay a historical disconnect"
        );
        assert_eq!(session.sync_layer.current_frame(), 11);
        assert_eq!(session.sync_layer.last_added_frame(0), 10);
        assert_eq!(session.disconnect_frame, 10);
        assert!(session.pending_local_inputs.contains_key(&0));
    }

    struct RecordingSocket {
        sent: Arc<Mutex<Vec<Message>>>,
    }

    impl NonBlockingSocket<SocketAddr> for RecordingSocket {
        fn send_to(&mut self, msg: &Message, _addr: &SocketAddr) {
            self.sent.lock().unwrap().push(msg.clone());
        }

        fn receive_all_messages(&mut self) -> Vec<(SocketAddr, Message)> {
            Vec::new()
        }
    }

    fn recording_session(
        num_players: usize,
        input_delay: usize,
        local_handles: &[PlayerHandle],
    ) -> (P2PSession<TestConfig>, Arc<Mutex<Vec<Message>>>, SocketAddr) {
        let addr: SocketAddr = "127.0.0.1:12348".parse().unwrap();
        let mut players = PlayerRegistry::new();
        for &handle in local_handles {
            players.handles.insert(handle, PlayerType::Local);
        }
        players
            .handles
            .insert(num_players - 1, PlayerType::Remote(addr));
        let mut endpoint = crate::network::protocol::UdpProtocol::new(
            vec![num_players - 1],
            addr,
            num_players,
            local_handles.len(),
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::Off,
        );
        endpoint.mark_running_for_test();
        players.remotes.insert(addr, endpoint);
        let sent = Arc::new(Mutex::new(Vec::new()));
        let mut session = P2PSession::<TestConfig>::new(
            num_players,
            8,
            Box::new(RecordingSocket { sent: sent.clone() }),
            players,
            false,
            DesyncDetection::Off,
            input_delay,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        session.state = SessionState::Running;
        (session, sent, addr)
    }

    #[test]
    fn startup_delay_blank_prefix_is_synthesized_by_peer() {
        let (mut session, sent, addr) = recording_session(2, 118, &[0]);
        session
            .pending_local_inputs
            .insert(0, PlayerInput::new(0, 7u8));
        session
            .advance_frame_after_poll()
            .expect("first frame should advance");

        let endpoint = session.player_reg.remotes.get(&addr).unwrap();
        assert_eq!(endpoint.pending_output_len(), 1);
        let sent = sent.lock().unwrap();
        let input = sent
            .iter()
            .find_map(|msg| match &msg.body {
                MessageBody::Input(body) => Some(body),
                _ => None,
            })
            .expect("an input message should be sent");
        assert_eq!(input.start_frame, 118);
    }

    #[test]
    fn set_input_delay_rejects_increase_that_overflows_pending_output() {
        let (mut session, sent, addr) = recording_session(2, 0, &[0]);
        // Advance ten frames with no acknowledgements, leaving ten inputs
        // unacknowledged on the running peer endpoint.
        // Advance eight frames; the remote's inputs are not provided, so the
        // session predicts them and the endpoint keeps every sent input
        // unacknowledged.
        for frame in 0..8 {
            session
                .pending_local_inputs
                .insert(0, PlayerInput::new(frame, frame as u8));
            let requests = session
                .advance_frame_after_poll()
                .expect("frame should advance");
            for request in requests {
                if let GgrsRequest::SaveGameState { cell, frame } = request {
                    cell.save(frame, Some(()), None);
                }
            }
        }
        assert_eq!(session.sync_layer.current_frame(), 8);
        assert_eq!(
            session
                .player_reg
                .remotes
                .get(&addr)
                .unwrap()
                .pending_output_len(),
            8
        );

        // 118 fills plus the next input and headroom would push the peer past
        // the pending-output window and disconnect it.
        let error = session
            .set_input_delay(0, 118)
            .expect_err("delay increase that overflows the pending window must be rejected");
        assert!(matches!(error, GgrsError::InvalidRequest { .. }));

        // A small increase still fits; the next frame reaches the peer and the
        // session stays connected.
        assert!(session.set_input_delay(0, 2).is_ok());
        session
            .pending_local_inputs
            .insert(0, PlayerInput::new(8, 2u8));
        session
            .advance_frame_after_poll()
            .expect("next frame should advance");
        let endpoint = session.player_reg.remotes.get(&addr).unwrap();
        assert!(endpoint.is_running());
        assert!(endpoint.pending_output_len() <= PENDING_OUTPUT_SIZE);
        assert!(!session
            .event_queue
            .iter()
            .any(|event| matches!(event, GgrsEvent::Disconnected { .. })));
        assert!(sent
            .lock()
            .unwrap()
            .iter()
            .any(|msg| matches!(msg.body, MessageBody::Input(_))));
    }

    #[test]
    fn startup_delay_fills_shared_with_real_input_are_preserved() {
        let (mut session, sent, addr) = recording_session(3, 0, &[0, 1]);
        session.set_input_delay(0, 3).unwrap();
        session
            .pending_local_inputs
            .insert(0, PlayerInput::new(0, 1u8));
        session
            .pending_local_inputs
            .insert(1, PlayerInput::new(0, 9u8));
        session
            .advance_frame_after_poll()
            .expect("first frame should advance");

        let endpoint = session.player_reg.remotes.get(&addr).unwrap();
        assert_eq!(endpoint.pending_output_len(), 1);
        let sent = sent.lock().unwrap();
        let input = sent
            .iter()
            .find_map(|msg| match &msg.body {
                MessageBody::Input(body) => Some(body),
                _ => None,
            })
            .expect("an input message should be sent");
        assert_eq!(input.start_frame, 0);
        let decoded =
            crate::network::compression::decode(&[0u8], &input.bytes).expect("input decodes");
        assert_eq!(decoded, vec![vec![0u8, 9u8]]);
    }

    #[test]
    fn advance_at_frame_limit_errors_before_registering_input() {
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Local);
        let mut session = P2PSession::<TestConfig>::new(
            1,
            8,
            Box::new(NoopSocket),
            players,
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        session.state = SessionState::Running;
        session.sync_layer.set_current_frame_for_test(Frame::MAX);
        session.add_local_input(0, 0).unwrap();
        assert!(matches!(
            session.advance_frame(),
            Err(GgrsError::InvalidRequest { .. })
        ));
        assert_eq!(session.current_frame(), Frame::MAX);
        assert_eq!(session.sync_layer.last_added_frame(0), NULL_FRAME);
        assert_eq!(session.pending_local_inputs.len(), 1);
    }

    #[test]
    fn spectator_streaming_stops_at_frame_limit() {
        let mut session = session();
        session.late_spectators = true;
        session.next_spectator_frame = Frame::MAX;
        session.send_confirmed_inputs_to_spectators(Frame::MAX);
        assert_eq!(session.next_spectator_frame, Frame::MAX);
    }

    #[test]
    fn confirmed_frame_is_null_when_every_player_is_disconnected() {
        let mut session = session();
        session.local_connect_status[0] = ConnectionStatus {
            disconnected: true,
            last_frame: i32::MAX,
        };
        assert_eq!(session.confirmed_frame(), NULL_FRAME);
    }

    #[test]
    fn set_input_delay_rejects_delay_that_cannot_fit() {
        let mut players = PlayerRegistry::new();
        players.handles.insert(0, PlayerType::Local);
        let mut session = P2PSession::<TestConfig>::new(
            1,
            8,
            Box::new(NoopSocket),
            players,
            false,
            DesyncDetection::Off,
            0,
            60,
            false,
            Duration::from_millis(2000),
            Duration::from_millis(500),
        );
        for frame in 0..10 {
            session.add_local_input(0, frame as u8).unwrap();
            for request in session.advance_frame().unwrap() {
                if let GgrsRequest::SaveGameState { cell, frame } = request {
                    cell.save(frame, Some(()), None);
                }
            }
        }

        // Increasing the delay without adding an input in between must still
        // account for the whole pending gap, not only the latest increment.
        session.set_input_delay(0, 100).unwrap();
        let error = session
            .set_input_delay(0, 127)
            .expect_err("delay that cannot fit in the queue must be rejected");
        assert!(matches!(error, GgrsError::InvalidRequest { .. }));

        // The session keeps accepting the next frame normally.
        session.add_local_input(0, 10).unwrap();
        assert!(session
            .advance_frame()
            .unwrap()
            .iter()
            .any(|request| matches!(request, GgrsRequest::AdvanceFrame { .. })));

        // A delay that still fits is accepted.
        assert!(session.set_input_delay(0, 2).is_ok());
    }
}
